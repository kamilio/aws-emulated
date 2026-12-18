use super::*;
use axum::body::Body;
use hyper::body::{Body as HttpBody, Frame, SizeHint};
use std::{
    collections::HashMap,
    pin::Pin,
    sync::{Arc, Mutex, Weak},
    task::{Context as Task, Poll},
    time::Instant,
};
use tokio::sync::{Mutex as Gate, OwnedMutexGuard, OwnedSemaphorePermit, Semaphore};

const MAX_OBJECT: usize = 4 * 1024 * 1024;
const MAX_BYTES: usize = 32 * 1024 * 1024;

#[derive(Clone, Hash, Eq, PartialEq)]
struct Key {
    distribution: String,
    tenant: String,
    path: String,
    options: bool,
    variant: [u8; 32],
    range: Option<String>,
}

struct Entry {
    headers: HeaderMap,
    body: Bytes,
    inserted: Instant,
    age: u64,
    ttl: u64,
    used: Instant,
}

pub(crate) struct Cache {
    pending: Arc<Semaphore>,
    entries: HashMap<Key, Entry>,
    gates: HashMap<Key, Weak<Gate<()>>>,
    bytes: usize,
    generation: u64,
}

impl Default for Cache {
    fn default() -> Self {
        Self {
            pending: Arc::new(Semaphore::new(MAX_BYTES)),
            entries: HashMap::new(),
            gates: HashMap::new(),
            bytes: 0,
            generation: 0,
        }
    }
}

fn not_modified(viewer: &HeaderMap, cached: &HeaderMap) -> bool {
    if viewer.contains_key("if-none-match") {
        let etag = cached
            .get("etag")
            .map(|v| v.as_bytes().strip_prefix(b"W/").unwrap_or(v.as_bytes()));
        return viewer.get_all("if-none-match").iter().any(|value| {
            let mut quoted = false;
            value
                .as_bytes()
                .split(|&b| {
                    if b == b'"' {
                        quoted = !quoted;
                    }
                    !quoted && b == b','
                })
                .any(|part| {
                    let tag = part.trim_ascii();
                    tag == b"*" || etag == Some(tag.strip_prefix(b"W/").unwrap_or(tag))
                })
        });
    }
    let date = |h: &HeaderMap, key: &str| {
        chrono::DateTime::parse_from_rfc2822(h.get(key)?.to_str().ok()?).ok()
    };
    matches!((date(cached, "last-modified"), date(viewer, "if-modified-since")), (Some(last), Some(since)) if last <= since)
}

impl Cache {
    pub(super) fn invalidate(&mut self, id: &str, paths: &[Value]) {
        // An older origin stream must not repopulate an invalidated object.
        self.generation = self.generation.wrapping_add(1);
        self.entries.retain(|key, entry| {
            let remove = (key.distribution == id || key.tenant == id)
                && (paths.is_empty()
                    || paths.iter().filter_map(Value::as_str).any(|path| {
                        path.strip_suffix('*')
                            .map_or(key.path == path, |prefix| key.path.starts_with(prefix))
                    }));
            if remove {
                self.bytes -= entry.body.len();
            }
            !remove
        });
    }

    fn hit(&mut self, key: &Key) -> Option<(HeaderMap, Bytes, u64)> {
        let entry = self.entries.get_mut(key)?;
        let age = entry.age.saturating_add(entry.inserted.elapsed().as_secs());
        if age >= entry.ttl {
            self.bytes -= self.entries.remove(key).unwrap().body.len();
            return None;
        }
        entry.used = Instant::now();
        Some((entry.headers.clone(), entry.body.clone(), age))
    }

    fn put(&mut self, key: Key, entry: Entry) {
        if let Some(old) = self.entries.remove(&key) {
            self.bytes -= old.body.len();
        }
        while self.entries.len() >= 512 || self.bytes + entry.body.len() > MAX_BYTES {
            let oldest = self
                .entries
                .iter()
                .min_by_key(|(_, v)| v.used)
                .unwrap()
                .0
                .clone();
            self.bytes -= self.entries.remove(&oldest).unwrap().body.len();
        }
        self.bytes += entry.body.len();
        self.entries.insert(key, entry);
    }
}

fn serve(
    (headers, body, age): (HeaderMap, Bytes, u64),
    key: &Key,
    method: &Method,
    viewer: &HeaderMap,
) -> Lookup {
    let mut result = Response::new(if method == Method::HEAD {
        Body::empty()
    } else {
        Body::from(body.clone())
    });
    *result.headers_mut() = headers;
    result.headers_mut().insert("age", age.into());
    if !key.options && not_modified(viewer, result.headers()) {
        *result.status_mut() = StatusCode::NOT_MODIFIED;
        *result.body_mut() = Body::empty();
        result.headers_mut().remove("content-length");
        result.headers_mut().remove("content-range");
    } else if key.range.is_some() {
        *result.status_mut() = StatusCode::PARTIAL_CONTENT;
    } else if method == Method::GET && viewer.contains_key("range") {
        ranges::apply(viewer, &mut result, &body);
    }
    Lookup::Hit(result)
}

pub(super) enum Lookup {
    Hit(Response),
    Miss(Fill),
    Bypass,
}

pub(super) struct Fill {
    cache: Arc<Mutex<Cache>>,
    key: Key,
    generation: u64,
    _guard: OwnedMutexGuard<()>,
}

pub(super) async fn lookup(
    store: &Store,
    doc: &Value,
    behavior: &Value,
    policy: &Value,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
) -> Lookup {
    let options = method == Method::OPTIONS;
    if !matches!(*method, Method::GET | Method::HEAD)
        && !(options
            && items(&behavior["AllowedMethods"]["CachedMethods"])
                .iter()
                .any(|v| v == "OPTIONS"))
        || ["if-match", "if-unmodified-since"]
            .iter()
            .any(|h| headers.contains_key(*h))
        || number(&policy["MaxTTL"]).or_else(|| number(&behavior["MaxTTL"])) == Some(0)
    {
        return Lookup::Bypass;
    }
    let Some(mut key) = cache_key(doc, behavior, policy, options, uri, headers) else {
        return Lookup::Bypass;
    };
    let (gate, generation) = {
        let mut cache = store.edge_cache.lock().unwrap();
        if let Some(result) = cache.hit(&key) {
            drop(cache);
            return serve(result, &key, method, headers);
        }
        if method == Method::GET
            && let Some(range) = headers.get("range")
        {
            let Ok(spec) = range.to_str() else {
                return Lookup::Bypass;
            };
            if headers.contains_key("if-range") || spec.contains(',') || spec.len() > 64 {
                return Lookup::Bypass;
            }
            key.range = Some(spec.into());
            if let Some(result) = cache.hit(&key) {
                drop(cache);
                return serve(result, &key, method, headers);
            }
        }
        let gate = match cache.gates.get(&key).and_then(Weak::upgrade) {
            Some(gate) => gate,
            None => {
                if cache.gates.len() >= 512 {
                    cache.gates.retain(|_, g| g.strong_count() > 0);
                    if cache.gates.len() >= 512 {
                        return Lookup::Bypass;
                    }
                }
                let gate = Arc::new(Gate::new(()));
                cache.gates.insert(key.clone(), Arc::downgrade(&gate));
                gate
            }
        };
        (gate, cache.generation)
    };
    let guard = gate.lock_owned().await;
    let mut cache = store.edge_cache.lock().unwrap();
    if let Some(result) = cache.hit(&key) {
        drop(cache);
        return serve(result, &key, method, headers);
    }
    if method == Method::HEAD {
        return Lookup::Bypass;
    }
    Lookup::Miss(Fill {
        cache: store.edge_cache.clone(),
        key,
        generation,
        _guard: guard,
    })
}

impl Fill {
    pub(super) fn accepts(&self, response: &Response) -> bool {
        let Some(spec) = &self.key.range else {
            return response.status() == StatusCode::OK
                && !response.headers().contains_key("content-range");
        };
        let header = |name: &str| response.headers().get(name)?.to_str().ok();
        response.status() == StatusCode::PARTIAL_CONTENT
            && matches!((header("content-range"), header("content-length").and_then(|n| n.parse().ok())),
                (Some(range), Some(length)) if ranges::matches_partial(spec, range, length))
    }

    pub(super) fn capture(
        self,
        behavior: &Value,
        policy: &Value,
        headers: &HeaderMap,
        body: Body,
    ) -> Body {
        let Some((ttl, age)) = ttl::freshness(behavior, policy, headers) else {
            return body;
        };
        let length = headers
            .get("content-length")
            .and_then(|v| v.to_str().ok()?.parse::<usize>().ok());
        if length.is_some_and(|n| n > MAX_OBJECT)
            || headers.contains_key("set-cookie")
            || headers.get("vary").is_some_and(|h| h == "*")
        {
            return body;
        }
        // Reserve space separately for concurrent streams. Oversized or busy
        // fills still stream to the viewer without retaining a second copy.
        let budget = self.cache.lock().unwrap().pending.clone();
        let Ok(reservation) = budget.try_acquire_many_owned(length.unwrap_or(MAX_OBJECT) as u32)
        else {
            return body;
        };
        let now = Instant::now();
        let entry = Entry {
            headers: headers.clone(),
            body: Bytes::new(),
            inserted: now,
            age,
            ttl,
            used: now,
        };
        Body::new(Capture {
            _reservation: reservation,
            body,
            fill: Some((self, entry)),
            bytes: Vec::new(),
            length,
        })
    }
}

// Forward each frame immediately. Only a complete response becomes visible to waiters.
struct Capture {
    _reservation: OwnedSemaphorePermit,
    body: Body,
    fill: Option<(Fill, Entry)>,
    bytes: Vec<u8>,
    length: Option<usize>,
}
impl HttpBody for Capture {
    type Data = Bytes;
    type Error = axum::Error;
    fn size_hint(&self) -> SizeHint {
        self.body.size_hint()
    }
    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Task<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, axum::Error>>> {
        let frame = std::task::ready!(Pin::new(&mut self.body).poll_frame(cx));
        if self.fill.is_some() {
            match &frame {
                Some(Ok(f))
                    if f.is_data()
                        && self.bytes.len() + f.data_ref().unwrap().len()
                            <= self.length.unwrap_or(MAX_OBJECT) =>
                {
                    self.bytes.extend_from_slice(f.data_ref().unwrap());
                }
                Some(_) => {
                    self.fill = None;
                    self.bytes = Vec::new();
                }
                None => {}
            }
            if (frame.is_none()
                || self.body.is_end_stream()
                || self.length == Some(self.bytes.len()))
                && let Some((fill, mut entry)) = self.fill.take()
                && self.length.is_none_or(|size| size == self.bytes.len())
            {
                let mut cache = fill.cache.lock().unwrap();
                if cache.generation == fill.generation {
                    entry.body = Bytes::from(std::mem::take(&mut self.bytes));
                    cache.put(fill.key, entry);
                }
            }
        }
        Poll::Ready(frame)
    }
}

fn cache_key(
    doc: &Value,
    behavior: &Value,
    policy: &Value,
    options: bool,
    uri: &Uri,
    headers: &HeaderMap,
) -> Option<Key> {
    use sha2::{Digest, Sha256};
    let legacy = &behavior["ForwardedValues"];
    let params = &policy["ParametersInCacheKeyAndForwardedToOrigin"];
    let keys = items(&legacy["QueryStringCacheKeys"]);
    let names = items(&legacy["Headers"]);
    if policy.is_null() && names.iter().any(|v| v == "*") {
        return None;
    }
    let selected = |kind: &str, name: &str| {
        if !policy.is_null() {
            return serving::selects(params, kind, name);
        }
        match kind {
            "headers" => names
                .iter()
                .filter_map(Value::as_str)
                .any(|v| v.eq_ignore_ascii_case(name)),
            "cookies" => serving::forwards(behavior, policy, &Value::Null, kind, name),
            _ => {
                boolean(&legacy["QueryString"]).unwrap_or(false)
                    && (keys.is_empty() || keys.iter().any(|v| v == name))
            }
        }
    };
    let mut path = uri
        .path()
        .strip_prefix("/_cloudfront/")
        .map(|s| s.find('/').map(|i| &s[i..]).unwrap_or("/"))
        .unwrap_or(uri.path())
        .to_string();
    let query = signed::app_query(uri.query().unwrap_or_default());
    let mut separator = '?';
    for pair in query.split('&').filter(|s| !s.is_empty()) {
        if let Some((name, _)) = url::form_urlencoded::parse(pair.as_bytes()).next()
            && selected("query", &name)
        {
            path.push(separator);
            path.push_str(pair);
            separator = '&';
        }
    }
    let mut hash = Sha256::new();
    hash.update(text(doc, "LastModifiedTime"));
    hash.update(text(doc, "_TenantVersion"));
    hash.update(policy.to_string());
    let mut add = |v: &[u8]| {
        hash.update(v.len().to_be_bytes());
        hash.update(v);
    };
    let mut fields = headers
        .keys()
        .filter(|name| {
            let key = name.as_str();
            selected("headers", key)
                || key == "accept-encoding"
                    && (policy.is_null()
                        || ["EnableAcceptEncodingGzip", "EnableAcceptEncodingBrotli"]
                            .iter()
                            .any(|f| boolean(&params[*f]).unwrap_or(false)))
        })
        .map(|h| h.as_str())
        .collect::<Vec<_>>();
    fields.sort_unstable();
    for name in fields {
        for value in headers.get_all(name) {
            add(name.as_bytes());
            add(value.as_bytes());
        }
    }
    let mut cookies = headers
        .get_all("cookie")
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|s| s.split(';'))
        .map(str::trim)
        .filter(|pair| {
            pair.split_once('=').is_some_and(|(name, _)| {
                name != "aws-cf-cd-id"
                    && !name
                        .strip_prefix("CloudFront-")
                        .is_some_and(signed::parameter)
                    && selected("cookies", name)
            })
        })
        .collect::<Vec<_>>();
    cookies.sort_unstable();
    for c in cookies {
        add(c.as_bytes());
    }
    Some(Key {
        distribution: text(doc, "Id").into(),
        tenant: text(doc, "_TenantId").into(),
        path,
        options,
        variant: hash.finalize().into(),
        range: None,
    })
}

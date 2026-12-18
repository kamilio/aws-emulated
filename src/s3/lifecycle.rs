//! Bucket lifecycle expiration, transitions and abandoned multipart uploads.
mod transitions;
use super::*;
use roxmltree::Node;

struct Rule {
    id: String,
    enabled: bool,
    filter: Filter,
    expiration: Option<Expiration>,
    noncurrent: Option<(Option<i64>, Option<usize>)>,
    abort: Option<i64>,
    transitions: Vec<transitions::Transition>,
    noncurrent_transitions: Vec<transitions::Transition>,
}
#[derive(Default)]
struct Filter {
    prefix: String,
    tags: BTreeMap<String, String>,
    greater: Option<u64>,
    less: Option<u64>,
}
enum Expiration {
    Days(i64),
    Date(i64),
    DeleteMarker(bool),
}
impl Expiration {
    fn at(&self, created: i64) -> Option<i64> {
        match self {
            Self::Days(days) => Some(after_days(created, *days)),
            Self::Date(date) => Some(*date),
            Self::DeleteMarker(_) => None,
        }
    }
}
fn after_days(created: i64, days: i64) -> i64 {
    (created.div_euclid(86400) + days + 1) * 86400
}
fn elements(node: Node<'_, '_>, allowed: &[&str], repeated: &[&str]) -> Result<(), Error> {
    if node
        .children()
        .any(|child| child.is_text() && !child.text().unwrap_or_default().trim().is_empty())
    {
        return Err(invalid("Lifecycle container fields cannot contain text"));
    }
    let mut seen = BTreeSet::new();
    for child in node.children().filter(Node::is_element) {
        let name = child.tag_name().name();
        if !allowed.contains(&name) || (!repeated.contains(&name) && !seen.insert(name)) {
            return Err(invalid("Unknown or repeated lifecycle field"));
        }
    }
    Ok(())
}
fn child<'a, 'input>(node: Node<'a, 'input>, name: &str) -> Option<Node<'a, 'input>> {
    node.children().find(|n| n.has_tag_name(name))
}
fn number(node: Node<'_, '_>, minimum: i64, maximum: i64) -> Result<i64, Error> {
    let value = node
        .text()
        .unwrap_or_default()
        .parse::<i64>()
        .map_err(|_| invalid("Lifecycle values must be integers"))?;
    if !(minimum..=maximum).contains(&value) {
        return Err(invalid("Lifecycle numeric value is out of range"));
    }
    Ok(value)
}
fn parse_filter(node: Node<'_, '_>, and: bool) -> Result<Filter, Error> {
    elements(
        node,
        &[
            "Prefix",
            "Tag",
            "ObjectSizeGreaterThan",
            "ObjectSizeLessThan",
        ],
        if and { &["Tag"] } else { &[] },
    )?;
    let count = node.children().filter(Node::is_element).count();
    if (!and && count > 1) || (and && count < 2) {
        return Err(invalid(
            "Multiple lifecycle filters require And with at least two predicates",
        ));
    }
    let mut filter = Filter::default();
    for item in node.children().filter(Node::is_element) {
        match item.tag_name().name() {
            "Prefix" => filter.prefix = item.text().unwrap_or_default().into(),
            "Tag" => {
                elements(item, &["Key", "Value"], &[])?;
                let key = child_text(item, "Key")
                    .filter(|key| !key.is_empty())
                    .ok_or_else(|| invalid("Tag requires a nonempty Key"))?;
                let value = child(item, "Value")
                    .ok_or_else(|| invalid("Tag requires Value"))?
                    .text()
                    .unwrap_or_default();
                if key.chars().count() > 128
                    || value.chars().count() > 256
                    || filter.tags.insert(key.into(), value.into()).is_some()
                {
                    return Err(invalid("Invalid or duplicate lifecycle tag"));
                }
            }
            "ObjectSizeGreaterThan" => filter.greater = Some(number(item, 0, i64::MAX)? as u64),
            "ObjectSizeLessThan" => filter.less = Some(number(item, 0, i64::MAX)? as u64),
            _ => unreachable!(),
        }
    }
    if filter
        .greater
        .zip(filter.less)
        .is_some_and(|(greater, less)| greater >= less)
    {
        return Err(invalid("Lifecycle size range must have increasing bounds"));
    }
    Ok(filter)
}
fn parse(body: &[u8]) -> Result<Vec<Rule>, Error> {
    let doc = xml(body)?;
    let root = doc.root_element();
    if !root.has_tag_name("LifecycleConfiguration") {
        return Err(invalid("Expected LifecycleConfiguration"));
    }
    elements(root, &["Rule"], &["Rule"])?;
    for scalar in root.descendants().filter(|n| {
        n.is_element()
            && matches!(
                n.tag_name().name(),
                "ID" | "Status"
                    | "Prefix"
                    | "Key"
                    | "Value"
                    | "ObjectSizeGreaterThan"
                    | "ObjectSizeLessThan"
                    | "Days"
                    | "Date"
                    | "ExpiredObjectDeleteMarker"
                    | "NoncurrentDays"
                    | "NewerNoncurrentVersions"
                    | "DaysAfterInitiation"
                    | "StorageClass"
            )
    }) {
        if scalar.children().any(|n| n.is_element()) {
            return Err(invalid("Lifecycle scalar fields cannot contain elements"));
        }
    }
    let mut rules = Vec::new();
    let mut ids = BTreeSet::new();
    for node in root.children().filter(Node::is_element) {
        elements(
            node,
            &[
                "ID",
                "Status",
                "Filter",
                "Prefix",
                "Expiration",
                "NoncurrentVersionExpiration",
                "AbortIncompleteMultipartUpload",
                "Transition",
                "NoncurrentVersionTransition",
            ],
            &["Transition", "NoncurrentVersionTransition"],
        )?;
        let id = child_text(node, "ID").unwrap_or_default().to_owned();
        if id.len() > 255 || (!id.is_empty() && !ids.insert(id.clone())) {
            return Err(invalid(
                "Lifecycle rule IDs must be unique and at most 255 bytes",
            ));
        }
        let enabled = match child_text(node, "Status") {
            Some("Enabled") => true,
            Some("Disabled") => false,
            _ => return Err(invalid("Lifecycle Status must be Enabled or Disabled")),
        };
        let filter = match (child(node, "Filter"), child(node, "Prefix")) {
            (Some(filter), None) => {
                if let Some(and) = child(filter, "And") {
                    elements(filter, &["And"], &[])?;
                    parse_filter(and, true)?
                } else {
                    parse_filter(filter, false)?
                }
            }
            (None, Some(prefix)) => Filter {
                prefix: prefix.text().unwrap_or_default().into(),
                ..Filter::default()
            },
            _ => return Err(invalid("Lifecycle rule requires Filter or legacy Prefix")),
        };
        let expiration = child(node,"Expiration").map(|expiration| {
            elements(expiration,&["Days","Date","ExpiredObjectDeleteMarker"],&[])?;
            let fields=expiration.children().filter(Node::is_element).collect::<Vec<_>>();
            if fields.len()!=1 { return Err(invalid("Expiration requires exactly one of Days, Date or ExpiredObjectDeleteMarker")); }
            let value=fields[0];
            Ok(match value.tag_name().name() {
                "Days"=>Expiration::Days(number(value,1,i32::MAX as i64)?),
                "Date"=>{
                    let date=chrono::DateTime::parse_from_rfc3339(value.text().unwrap_or_default()).map_err(|_|invalid("Expiration Date must be an ISO 8601 midnight UTC date"))?;
                    if date.offset().local_minus_utc()!=0 || date.timestamp().rem_euclid(86400)!=0 || date.timestamp_subsec_nanos()!=0 { return Err(invalid("Expiration Date must be midnight UTC")); }
                    Expiration::Date(date.timestamp())
                },
                _=>match value.text() {
                    Some("true")=>Expiration::DeleteMarker(true),Some("false")=>Expiration::DeleteMarker(false),
                    _=>return Err(invalid("ExpiredObjectDeleteMarker must be a boolean")),
                },
            })
        }).transpose()?;
        let noncurrent = child(node, "NoncurrentVersionExpiration")
            .map(|expiration| {
                elements(
                    expiration,
                    &["NoncurrentDays", "NewerNoncurrentVersions"],
                    &[],
                )?;
                let days = child(expiration, "NoncurrentDays")
                    .map(|value| number(value, 1, i32::MAX as i64))
                    .transpose()?;
                let keep = child(expiration, "NewerNoncurrentVersions")
                    .map(|value| number(value, 1, 100))
                    .transpose()?;
                if keep.is_some() && child(node, "Filter").is_none() {
                    return Err(invalid("NewerNoncurrentVersions requires Filter"));
                }
                Ok((days, keep.map(|keep| keep as usize)))
            })
            .transpose()?;
        let abort = child(node, "AbortIncompleteMultipartUpload")
            .map(|abort| {
                elements(abort, &["DaysAfterInitiation"], &[])?;
                number(
                    child(abort, "DaysAfterInitiation")
                        .ok_or_else(|| invalid("DaysAfterInitiation is required"))?,
                    0,
                    i32::MAX as i64,
                )
            })
            .transpose()?;
        if !filter.tags.is_empty()
            && (abort.is_some() || matches!(expiration, Some(Expiration::DeleteMarker(_))))
        {
            return Err(invalid(
                "Tag filters cannot select multipart uploads or expired delete markers",
            ));
        }
        if abort.is_some() && (filter.greater.is_some() || filter.less.is_some()) {
            return Err(invalid(
                "Multipart expiration requires a prefix-only filter",
            ));
        }
        let transitions = transitions::parse(node, false)?;
        let noncurrent_transitions = transitions::parse(node, true)?;
        transitions::validate_expiration(&transitions, &expiration)?;
        if expiration.is_none()
            && noncurrent.is_none()
            && abort.is_none()
            && transitions.is_empty()
            && noncurrent_transitions.is_empty()
        {
            return Err(invalid("Lifecycle rule requires an action"));
        }
        rules.push(Rule {
            id,
            enabled,
            filter,
            expiration,
            noncurrent,
            abort,
            transitions,
            noncurrent_transitions,
        });
    }
    if rules.is_empty() || rules.len() > 1000 {
        return Err(invalid("Lifecycle configuration requires 1 to 1000 rules"));
    }
    Ok(rules)
}

pub(super) fn configuration(
    db: &Connection,
    method: &Method,
    bucket: &str,
    headers: &HeaderMap,
    config: &Value,
    body: &[u8],
) -> Result<Response, Error> {
    if method == Method::GET {
        let saved = config["lifecycle"].as_str().ok_or_else(|| {
            s3_error(
                StatusCode::NOT_FOUND,
                "NoSuchLifecycleConfiguration",
                "The lifecycle configuration does not exist",
            )
        })?;
        return response(
            StatusCode::OK,
            &[
                ("content-type", "application/xml".into()),
                (
                    "x-amz-transition-default-minimum-object-size",
                    config["lifecycle_minimum_size"]
                        .as_str()
                        .unwrap_or("all_storage_classes_128K")
                        .into(),
                ),
            ],
            saved.as_bytes().to_vec(),
        );
    }
    let mut config = config.clone();
    config
        .as_object_mut()
        .expect("bucket config")
        .remove("lifecycleAfterKey");
    let status = if method == Method::PUT {
        parse(body)?;
        let minimum = if headers.contains_key("x-amz-transition-default-minimum-object-size") {
            super::header(headers, "x-amz-transition-default-minimum-object-size")
        } else {
            "all_storage_classes_128K"
        };
        if !matches!(
            minimum,
            "all_storage_classes_128K" | "varies_by_storage_class"
        ) {
            return Err(invalid("Invalid transition default minimum object size"));
        }
        config["lifecycle"] =
            json!(std::str::from_utf8(body).map_err(|_| invalid("Invalid lifecycle XML"))?);
        config["lifecycle_minimum_size"] = json!(minimum);
        StatusCode::OK
    } else if method == Method::DELETE {
        config
            .as_object_mut()
            .expect("bucket config")
            .remove("lifecycle");
        config
            .as_object_mut()
            .expect("bucket config")
            .remove("lifecycle_minimum_size");
        StatusCode::NO_CONTENT
    } else {
        return Err(Error::unsupported("Lifecycle configuration method"));
    };
    db.execute(
        "UPDATE s3_buckets SET configuration=?2 WHERE name=?1",
        params![bucket, config.to_string()],
    )?;
    let headers = if method == Method::PUT {
        vec![(
            "x-amz-transition-default-minimum-object-size",
            config["lifecycle_minimum_size"]
                .as_str()
                .expect("validated minimum size")
                .to_owned(),
        )]
    } else {
        vec![]
    };
    response(status, &headers, vec![])
}
impl Filter {
    fn matches(&self, key: &str, size: usize, tags: &str) -> Result<bool, Error> {
        if !key.starts_with(&self.prefix)
            || self.greater.is_some_and(|min| size as u64 <= min)
            || self.less.is_some_and(|max| size as u64 >= max)
        {
            return Ok(false);
        }
        if self.tags.is_empty() {
            return Ok(true);
        }
        let tags = xml(tags.as_bytes())?;
        Ok(self.tags.iter().all(|(key, value)| {
            tags.descendants()
                .filter(|n| n.has_tag_name("Tag"))
                .any(|tag| {
                    child_text(tag, "Key") == Some(key)
                        && child(tag, "Value").map(|v| v.text().unwrap_or_default()) == Some(value)
                })
        }))
    }
}
pub(super) fn header(
    config: &Value,
    key: &str,
    size: usize,
    tags: &str,
    created: i64,
) -> Result<Option<String>, Error> {
    let Some(configuration) = config["lifecycle"].as_str() else {
        return Ok(None);
    };
    let mut first: Option<(i64, String)> = None;
    for rule in parse(configuration.as_bytes())? {
        if rule.enabled
            && rule.filter.matches(key, size, tags)?
            && let Some(at) = rule.expiration.and_then(|e| e.at(created))
            && first.as_ref().is_none_or(|(previous, _)| at < *previous)
        {
            first = Some((at, rule.id));
        }
    }
    Ok(first.and_then(|(at, id)| {
        chrono::DateTime::from_timestamp(at, 0).map(|date| {
            format!(
                "expiry-date=\"{}\", rule-id=\"{}\"",
                date.format("%a, %d %b %Y %H:%M:%S GMT"),
                percent_encoding::utf8_percent_encode(&id, URL_CHARS)
            )
        })
    }))
}

const BATCH: usize = 1000;

/// Apply up to 1,000 lifecycle deletions, transitions and aborts with their notifications.
/// The standalone server runs this each second; embedded S3 also runs it on API access.
pub fn expire(store: &Store) -> Result<usize, Error> {
    let buckets = {
        let db = store.lock()?;
        let mut stmt = db.prepare_cached("SELECT name FROM s3_buckets WHERE json_type(configuration,'$.lifecycle')='text'
            UNION SELECT name FROM (SELECT name FROM s3_buckets WHERE coalesce(json_extract(configuration,'$.tieringScannedAt'),0)<?1 AND EXISTS(SELECT 1 FROM s3_objects WHERE bucket=s3_buckets.name AND deleted=0 AND coalesce(size,length(body))>=131072 AND json_extract(headers,'$.\"x-amz-storage-class\"')='INTELLIGENT_TIERING') ORDER BY coalesce(json_extract(configuration,'$.tieringScannedAt'),0),name LIMIT 16) ORDER BY name")?;
        let mut names = stmt
            .query_map([now()], |r| r.get::<_, String>(0))?
            .collect::<Result<Vec<_>, _>>()?;
        if let Some(last) = db
            .query_row("SELECT bucket FROM s3_lifecycle_cursor", [], |r| {
                r.get::<_, String>(0)
            })
            .optional()?
        {
            let start = names.partition_point(|name| name <= &last);
            names.rotate_left(start);
        }
        names
    };
    let mut count = 0;
    let mut failure = storage::expire_restores(&*store.lock()?).err();
    for bucket in buckets {
        // Roll back failed notifications and object mutations together. Other
        // buckets can still make progress and the next tick retries the failure.
        match sweep_bucket(store, &bucket, BATCH - count, true) {
            Ok(n) => count += n,
            Err(error) => {
                failure.get_or_insert(error);
            }
        }
        if count == BATCH {
            break;
        }
    }
    failure.map_or(Ok(count), Err)
}

pub(super) fn expire_request(
    store: &Store,
    ctx: &Context,
    uri: &Uri,
    headers: &HeaderMap,
) -> Result<(), Error> {
    if control::is_request(uri, headers) {
        return Ok(());
    }
    let path = decode(uri.path().strip_prefix('/').unwrap_or_default())?;
    let (bucket, _) = bucket_key(ctx, &path, headers)?;
    if headers.contains_key("x-amz-copy-source") {
        let (source, _, _) = copy_location(headers)?;
        if source != bucket {
            expire_bucket(store, &source)?;
        }
    }
    expire_bucket(store, bucket)
}

pub(super) fn expire_bucket(store: &Store, bucket: &str) -> Result<(), Error> {
    sweep_bucket(store, bucket, BATCH, false).map(|_| ())
}

fn sweep_bucket(
    store: &Store,
    bucket: &str,
    limit: usize,
    background: bool,
) -> Result<usize, Error> {
    if bucket.is_empty() {
        return Ok(0);
    }
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let raw: Option<String> = tx
        .prepare_cached("SELECT configuration FROM s3_buckets WHERE name=?1")?
        .query_row([bucket], |row| row.get(0))
        .optional()?;
    let Some(raw) = raw else { return Ok(0) };
    let mut config: Value = serde_json::from_str(&raw)?;
    let mut count = tiering::sweep(&tx, bucket, &mut config, limit)?;
    'lifecycle: {
        let Some(xml) = config["lifecycle"].as_str() else {
            break 'lifecycle;
        };
        let at = now();
        let rules = parse(xml.as_bytes())?;
        let rules = rules.iter().filter(|rule| rule.enabled).collect::<Vec<_>>();
        if rules.is_empty() || count >= limit {
            break 'lifecycle;
        }
        // Reserve up to half the remaining work for abandoned uploads. Collect
        // only matching IDs, so unrelated prefixes cannot consume the budget.
        let mut uploads = Vec::new();
        if let Some(days) = rules.iter().filter_map(|rule| rule.abort).min() {
            let before = (at.div_euclid(86400) - days) * 86400;
            let mut stmt = tx.prepare_cached(
                "SELECT id,key,created FROM s3_uploads WHERE bucket=?1 AND created<?2 ORDER BY created,id",
            )?;
            let mut rows = stmt.query(params![bucket, before])?;
            while let Some(row) = rows.next()? {
                let key: String = row.get(1)?;
                let created = row.get(2)?;
                if rules.iter().any(|rule| {
                    rule.abort
                        .is_some_and(|days| after_days(created, days) <= at)
                        && key.starts_with(&rule.filter.prefix)
                }) {
                    uploads.push(row.get::<_, String>(0)?);
                    if uploads.len() == limit - count {
                        break;
                    }
                }
            }
        }
        let object_limit = limit - uploads.len().min((limit - count) / 2);
        let mut keys = if rules.iter().any(|rule| {
            matches!(rule.expiration, Some(Expiration::Date(date)) if date <= at)
                || rule
                    .transitions
                    .iter()
                    .any(|t| t.date.is_some_and(|date| date <= at))
        }) {
            let mut stmt =
                tx.prepare("SELECT DISTINCT key FROM s3_objects WHERE bucket=?1 ORDER BY key")?;
            stmt.query_map([bucket], |r| r.get::<_, String>(0))?
                .collect::<Result<Vec<_>, _>>()?
        } else {
            // Read only indexed candidate keys before loading version metadata, which
            // can share SQLite overflow pages with large payloads. These predicates
            // deliberately overselect; the full rule and version checks remain below.
            let mut keys = BTreeSet::new();
            if let Some(days) = rules
                .iter()
                .filter_map(|rule| match rule.expiration {
                    Some(Expiration::Days(days)) => Some(days),
                    _ => None,
                })
                .chain(
                    rules
                        .iter()
                        .flat_map(|rule| rule.transitions.iter().filter_map(|t| t.days)),
                )
                .min()
            {
                // after_days(since, days) <= at iff since < this UTC midnight.
                let before = (at.div_euclid(86400) - days) * 86400;
                let mut stmt =
                    tx.prepare("SELECT key FROM s3_objects WHERE bucket=?1 AND modified<?2")?;
                for key in stmt.query_map(params![bucket, before], |r| r.get::<_, String>(0))? {
                    keys.insert(key?);
                }
            }
            if rules
                .iter()
                .any(|rule| matches!(rule.expiration, Some(Expiration::DeleteMarker(true))))
            {
                let mut stmt =
                    tx.prepare("SELECT key FROM s3_objects WHERE bucket=?1 AND deleted=1")?;
                for key in stmt.query_map([bucket], |r| r.get::<_, String>(0))? {
                    keys.insert(key?);
                }
            }
            if rules
                .iter()
                .any(|rule| matches!(rule.noncurrent, Some((None, Some(_)))))
            {
                let mut stmt = tx.prepare(
                    "SELECT key FROM s3_objects WHERE bucket=?1 AND noncurrent_at IS NOT NULL",
                )?;
                for key in stmt.query_map([bucket], |r| r.get::<_, String>(0))? {
                    keys.insert(key?);
                }
            } else if let Some(days) = rules
                .iter()
                .filter_map(|rule| rule.noncurrent.and_then(|(days, _)| days))
                .chain(
                    rules
                        .iter()
                        .flat_map(|rule| rule.noncurrent_transitions.iter().filter_map(|t| t.days)),
                )
                .min()
            {
                let before = (at.div_euclid(86400) - days) * 86400;
                let mut stmt =
                    tx.prepare("SELECT key FROM s3_objects WHERE bucket=?1 AND noncurrent_at<?2")?;
                for key in stmt.query_map(params![bucket, before], |r| r.get::<_, String>(0))? {
                    keys.insert(key?);
                }
            }
            keys.into_iter().collect()
        };
        // Both candidate paths produce sorted, distinct keys. Resume after
        // the last full batch even if earlier keys were added in the meantime.
        if let Some(last) = config["lifecycleAfterKey"].as_str() {
            let start = keys.partition_point(|key| key.as_str() <= last);
            keys.rotate_left(start);
        }
        for key in keys {
            let versions = {
                let mut stmt=tx.prepare_cached("SELECT version,deleted,COALESCE(size,length(body)),modified,noncurrent_at,tags FROM s3_objects WHERE bucket=?1 AND key=?2 ORDER BY id DESC")?;
                stmt.query_map(params![bucket, key], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, bool>(1)?,
                        r.get::<_, i64>(2)? as usize,
                        r.get::<_, i64>(3)?,
                        r.get::<_, Option<i64>>(4)?,
                        r.get::<_, String>(5)?,
                    ))
                })?
                .collect::<Result<Vec<_>, _>>()?
            };
            for (rank, (version, deleted, size, _, noncurrent, tags)) in
                versions.iter().skip(1).enumerate()
            {
                let mut due = false;
                for rule in &rules {
                    if let Some((days, keep)) = rule.noncurrent
                        && (days.is_some() || keep.is_some())
                        && keep.is_none_or(|keep| rank >= keep)
                        && days.is_none_or(|days| {
                            noncurrent.is_some_and(|since| after_days(since, days) <= at)
                        })
                        && rule.filter.matches(&key, *size, tags)?
                    {
                        due = true;
                        break;
                    }
                }
                if count >= object_limit {
                    break;
                }
                let Some(object) = load_object(&tx, bucket, &key, Some(version), false, None)?
                else {
                    continue;
                };
                if due {
                    match object_lock::protect(&object, false) {
                        Ok(()) => {
                            delete_object(&tx, bucket, &key, Some(version), &config, false, true)?;
                            count += 1;
                            continue;
                        }
                        Err(error) if error.code == "AccessDenied" => {}
                        Err(error) => return Err(error),
                    }
                }
                if !deleted
                    && let Some(since) = noncurrent
                    && let Some((class, _)) = transitions::select(
                        &rules,
                        &config,
                        &key,
                        &object,
                        Some((*since, rank)),
                        at,
                    )?
                {
                    count += usize::from(transitions::apply(
                        &tx, bucket, &key, &config, &object, class,
                    )?);
                }
            }
            if let Some((version, deleted, size, modified, _, tags)) = versions.first() {
                let alone = if *deleted {
                    tx.query_row(
                        "SELECT count(*)=1 FROM s3_objects WHERE bucket=?1 AND key=?2",
                        params![bucket, key],
                        |r| r.get::<_, bool>(0),
                    )?
                } else {
                    false
                };
                let mut expiry = BTreeSet::new();
                for rule in &rules {
                    if let Some(expiration) = &rule.expiration
                        && (!*deleted || alone)
                        && rule.filter.matches(&key, *size, tags)?
                    {
                        let due = expiration.at(*modified).or_else(|| {
                            (alone && matches!(expiration, Expiration::DeleteMarker(true)))
                                .then_some(at)
                        });
                        if let Some(due) = due.filter(|date| *date <= at) {
                            expiry.insert(due);
                        }
                    }
                }
                if count < object_limit {
                    let object = load_object(&tx, bucket, &key, Some(version), false, None)?
                        .expect("selected version");
                    let transition = if *deleted {
                        None
                    } else {
                        transitions::select(&rules, &config, &key, &object, None, at)?
                    };
                    let marker = config.get("versioning").is_some();
                    let transition_wins = transition.is_some_and(|(_, due)| {
                        expiry.is_empty() || (marker && expiry.iter().all(|date| *date == due))
                    });
                    if transition_wins {
                        count += usize::from(transitions::apply(
                            &tx,
                            bucket,
                            &key,
                            &config,
                            &object,
                            transition.expect("selected transition").0,
                        )?);
                    } else if !expiry.is_empty() {
                        delete_object(
                            &tx,
                            bucket,
                            &key,
                            if *deleted { Some(version) } else { None },
                            &config,
                            false,
                            true,
                        )?;
                        count += 1;
                    }
                }
            }
            if count >= object_limit {
                tx.execute("UPDATE s3_buckets SET configuration=json_set(configuration,'$.lifecycleAfterKey',?2) WHERE name=?1",params![bucket,key])?;
                break;
            }
        }
        let mut abort = tx.prepare_cached("DELETE FROM s3_uploads WHERE id=?1")?;
        for id in uploads.into_iter().take(limit - count) {
            count += abort.execute([id])?;
        }
    }
    // Advance only with a committed, full background batch. A request-time
    // sweep must not move the scheduler past buckets it never visited.
    if background && count == limit {
        tx.execute(
            "INSERT OR REPLACE INTO s3_lifecycle_cursor(singleton,bucket) VALUES(1,?1)",
            [bucket],
        )?;
    }
    tx.commit()?;
    Ok(count)
}

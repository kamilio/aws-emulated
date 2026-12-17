use super::{LIMIT, failure};
use crate::Error;
use axum::http::{HeaderMap, StatusCode, Uri};
use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use java_compat::lang::{JError, JList, JMap, JObject, JValue, MapKind};
use serde_json::{Value, json};
use std::sync::Arc;
use std::time::Duration;

fn problem() -> JError {
    JError::new("aws.MappingError", "Invalid mapping template input")
}
fn mapping_error() -> Error {
    failure(
        StatusCode::INTERNAL_SERVER_ERROR,
        "Unable to transform request or response",
    )
}
fn value(value: &Value) -> JValue {
    match value {
        Value::Null => JValue::Null,
        Value::Bool(v) => JValue::Bool(*v),
        Value::String(v) => JValue::str(v.clone()),
        Value::Number(v) => v
            .as_i64()
            .map(JValue::Long)
            .unwrap_or_else(|| JValue::BigDecimal(v.to_string().into())),
        Value::Array(v) => JValue::List(JList::array_list(v.iter().map(self::value).collect())),
        Value::Object(v) => JValue::Map(JMap::from_entries(
            MapKind::Linked,
            v.iter()
                .map(|(k, v)| (JValue::str(k.clone()), self::value(v))),
        )),
    }
}
struct Input {
    strict: bool,
    body: String,
    parameters: JMap,
}
impl JObject for Input {
    fn class_name(&self) -> String {
        "aws.Input".into()
    }
    fn to_java_string(&self) -> String {
        "input".into()
    }
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    fn invoke(&self, name: &str, args: &[JValue]) -> Option<Result<Option<JValue>, JError>> {
        if !matches!(name, "getBody" | "params" | "json" | "path") {
            return None;
        }
        let result = (|| match (name, args) {
            ("getBody", []) => Ok(JValue::str(self.body.clone())),
            ("params", []) => Ok(JValue::Map(self.parameters.clone())),
            ("params", [key]) => {
                let key = key.as_str().ok_or_else(problem)?;
                for kind in ["path", "querystring", "header"] {
                    if let Some(JValue::Map(map)) = self.parameters.get_str(kind)
                        && let Some(v) = map.get_str(key)
                    {
                        return Ok(v);
                    }
                }
                Ok(JValue::str(""))
            }
            ("json" | "path", [path]) => {
                let body: Value = serde_json::from_str(&self.body).map_err(|_| problem())?;
                let path = path.as_str().ok_or_else(problem)?;
                let selected = select(&body, path, self.strict).map_err(|_| problem())?;
                Ok(if name == "json" {
                    JValue::str(selected.to_string())
                } else {
                    value(&selected)
                })
            }
            _ => Err(problem()),
        })();
        Some(result.map(Some))
    }
}
struct Util;
impl JObject for Util {
    fn class_name(&self) -> String {
        "aws.Util".into()
    }
    fn to_java_string(&self) -> String {
        "util".into()
    }
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    fn invoke(&self, name: &str, args: &[JValue]) -> Option<Result<Option<JValue>, JError>> {
        if !matches!(
            name,
            "escapeJavaScript"
                | "urlEncode"
                | "urlDecode"
                | "base64Encode"
                | "base64Decode"
                | "parseJson"
        ) {
            return None;
        }
        Some((|| {
            let [arg] = args else { return Err(problem()) };
            let arg = arg.as_str().ok_or_else(problem)?;
            Ok(Some(match name {
                "escapeJavaScript" => JValue::str(java_compat::escape_ecma_script(arg)),
                "urlEncode" => JValue::str(java_compat::url_encode(arg)),
                "urlDecode" => JValue::str(java_compat::url_decode(arg).map_err(|_| problem())?),
                "base64Encode" => JValue::str(BASE64.encode(arg)),
                "base64Decode" => JValue::str(
                    String::from_utf8(BASE64.decode(arg).map_err(|_| problem())?)
                        .map_err(|_| problem())?,
                ),
                "parseJson" => value(&serde_json::from_str(arg).map_err(|_| problem())?),
                _ => return Err(problem()),
            }))
        })())
    }
}
#[cfg(feature = "apigateway")]
pub(crate) fn json_path(body: &Value, path: &str) -> Result<Value, Error> {
    select(body, path, false)
}

fn select(body: &Value, path: &str, strict: bool) -> Result<Value, Error> {
    let path = serde_json_path::JsonPath::parse(path).map_err(|_| mapping_error())?;
    // A wildcard/filter/slice remains a list even when it finds only one node.
    // Scan the parser's canonical spelling, ignoring quoted member names.
    let normalized = path.to_string();
    let mut quote = None;
    let mut escaped = false;
    let mut singular = true;
    let mut previous = '\0';
    for c in normalized.chars() {
        if quote.is_some() {
            if escaped {
                escaped = false;
            } else if c == '\\' {
                escaped = true;
            } else if Some(c) == quote {
                quote = None;
            }
        } else if matches!(c, '\'' | '"') {
            quote = Some(c);
        } else if matches!(c, '*' | '?' | ':' | ',') || (c == '.' && previous == '.') {
            singular = false;
            break;
        }
        previous = c;
    }
    let found = path.query(body).all();
    if strict && singular && found.is_empty() {
        return Err(mapping_error());
    }
    Ok(if singular && found.len() == 1 {
        found[0].clone()
    } else {
        json!(found)
    })
}
// AWS applies each override once; a second assignment is a mapping failure.
struct AssignOnce(JMap);
impl JObject for AssignOnce {
    fn class_name(&self) -> String {
        "aws.Overrides".into()
    }
    fn to_java_string(&self) -> String {
        "overrides".into()
    }
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    fn invoke(&self, name: &str, args: &[JValue]) -> Option<Result<Option<JValue>, JError>> {
        match (name, args) {
            ("get", [key]) => Some(Ok(self.0.get(key))),
            ("put", [key, value]) => Some(if self.0.contains_key(key) {
                Err(problem())
            } else {
                self.0.put(key.clone(), value.clone());
                Ok(None)
            }),
            _ => None,
        }
    }
}
pub(crate) struct Rendered {
    pub body: String,
    pub status: Option<u16>,
    pub headers: HeaderMap,
}
#[cfg(feature = "apigatewayv2")]
pub(crate) fn render(
    body: &str,
    source: &str,
    context: &Value,
    variables: &Value,
    headers: &HeaderMap,
    uri: &Uri,
) -> Result<String, Error> {
    Ok(render_with_parameters(
        body,
        source,
        context,
        variables,
        headers,
        uri,
        &Value::Null,
        true,
    )?
    .body)
}

pub(crate) fn render_with_parameters(
    body: &str,
    source: &str,
    document: &Value,
    variables: &Value,
    request_headers: &HeaderMap,
    uri: &Uri,
    path_parameters: &Value,
    strict: bool,
) -> Result<Rendered, Error> {
    let mut properties = velocity::props::ExtProperties::new();
    for (key, value) in [
        ("resource.loaders", "string"),
        (
            "resource.loader.string.class",
            velocity::resource::STRING_LOADER,
        ),
        ("resource.loader.string.repository.static", "false"),
        (
            "introspector.uberspect.class",
            "org.apache.velocity.util.introspection.SecureUberspector",
        ),
        ("directive.foreach.max_loops", "1000"),
        ("velocimacro.max_depth", "20"),
        ("space.gobbling", "lines"),
    ] {
        properties.set_property(key, value.into());
    }
    properties.set_property("runtime.strict_mode.enable", strict.to_string().into());
    let engine = velocity::Engine::with_properties(&properties).map_err(|_| mapping_error())?;
    let parameters = JMap::new(MapKind::Linked);
    parameters.put_str(
        "path",
        JValue::Map(JMap::from_entries(
            MapKind::Linked,
            path_parameters
                .as_object()
                .into_iter()
                .flatten()
                .map(|(k, v)| (JValue::str(k.clone()), value(v))),
        )),
    );
    let query = JMap::new(MapKind::Linked);
    for (key, v) in url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes()) {
        query.put_str(&key, JValue::str(v.into_owned()));
    }
    parameters.put_str("querystring", JValue::Map(query));
    let headers = JMap::new(MapKind::CaseInsensitive);
    for (key, v) in request_headers {
        if let Ok(v) = v.to_str() {
            headers.put_str(key.as_str(), JValue::str(v.to_owned()));
        }
    }
    parameters.put_str("header", JValue::Map(headers));
    let mut context = velocity::Context::new();
    context.put(
        "input",
        JValue::Object(Arc::new(Input {
            strict,
            body: body.into(),
            parameters,
        })),
    );
    context.put("util", JValue::Object(Arc::new(Util)));
    context.put("stageVariables", value(variables));
    let JValue::Map(document) = value(document) else {
        return Err(mapping_error());
    };
    let overrides = JMap::new(MapKind::Linked);
    let override_headers = JMap::new(MapKind::CaseInsensitive);
    overrides.put_str(
        "header",
        JValue::Object(Arc::new(AssignOnce(override_headers.clone()))),
    );
    document.put_str(
        "responseOverride",
        JValue::Object(Arc::new(AssignOnce(overrides.clone()))),
    );
    context.put("context", JValue::Map(document));
    let _deadline = velocity::deadline::start(Some(Duration::from_millis(250)), problem());
    let body = engine
        .evaluate(&mut context, "API Gateway", source)
        .map_err(|_| mapping_error())?;
    if body.len() > LIMIT {
        return Err(mapping_error());
    }
    let status = overrides
        .get_str("status")
        .map(|v| {
            match v {
                JValue::Int(n) => u16::try_from(n).ok(),
                JValue::Long(n) => u16::try_from(n).ok(),
                _ => None,
            }
            .filter(|n| (100..=599).contains(n))
            .ok_or_else(mapping_error)
        })
        .transpose()?;
    let mut headers = HeaderMap::new();
    for (key, value) in override_headers.entries() {
        let name =
            axum::http::HeaderName::from_bytes(key.as_str().ok_or_else(mapping_error)?.as_bytes())
                .map_err(|_| mapping_error())?;
        let values = match value {
            JValue::List(v) => v.items(),
            v => vec![v],
        };
        for v in values {
            headers.append(
                name.clone(),
                v.to_java_string().parse().map_err(|_| mapping_error())?,
            );
        }
    }
    Ok(Rendered {
        body,
        status,
        headers,
    })
}

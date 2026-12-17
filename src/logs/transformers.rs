//! Ordered ingestion-time processors; original events remain independently readable.
use super::*;
use regex::Regex;

pub(super) fn load(db: &Connection, id: &str) -> Result<Option<String>, Error> {
    Ok(db
        .query_row(
            "SELECT document FROM logs_transformers WHERE group_id=?1",
            [id],
            |r| r.get(0),
        )
        .optional()?)
}
pub(super) fn require(db: &Connection, id: &str) -> Result<(), Error> {
    if load(db, id)?.is_none() {
        return Err(invalid(
            "applyOnTransformedLogs requires a log group transformer",
        ));
    }
    Ok(())
}
pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if action == "TestTransformer" {
        let pipeline = Pipeline::new(&input["transformerConfig"])?;
        let messages = input["logEventMessages"]
            .as_array()
            .filter(|v| !v.is_empty() && v.len() <= 50)
            .ok_or_else(|| invalid("Supply 1 to 50 logEventMessages"))?;
        let mut output = Vec::new();
        for (i, message) in messages.iter().enumerate() {
            let message = message
                .as_str()
                .filter(|v| !v.is_empty() && v.len() <= 1_048_576)
                .ok_or_else(|| invalid("Invalid log event message"))?;
            output.push(json!({"eventNumber":i+1,"eventMessage":message,"transformedEventMessage":pipeline.apply(message,&json!({})).unwrap_or_else(|_|message.to_owned())}));
        }
        return Ok(json!({"transformedLogs":output}));
    }
    let (id, group) = group(db, ctx, required(input, "logGroupIdentifier")?)?;
    match action {
        "GetTransformer" => {
            let row: Option<(i64, i64, String)> = db
                .query_row(
                    "SELECT created,modified,document FROM logs_transformers WHERE group_id=?1",
                    [id],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
                .optional()?;
            let (created, modified, document) = row.ok_or_else(|| {
                Error::new("ResourceNotFoundException", "Log transformer not found")
            })?;
            Ok(
                json!({"logGroupIdentifier":input["logGroupIdentifier"],"creationTime":created,"lastModifiedTime":modified,"transformerConfig":serde_json::from_str::<Value>(&document)?}),
            )
        }
        "DeleteTransformer" => {
            db.execute("DELETE FROM logs_transformers WHERE group_id=?1", [id])?;
            Ok(json!({}))
        }
        "PutTransformer" => {
            if group["logGroupClass"].as_str().unwrap_or("STANDARD") != "STANDARD" {
                return Err(invalid("Log transformers require STANDARD log groups"));
            }
            Pipeline::new(&input["transformerConfig"])?;
            db.execute("INSERT INTO logs_transformers(group_id,created,modified,document) VALUES(?1,?2,?2,?3) ON CONFLICT(group_id) DO UPDATE SET modified=excluded.modified,document=excluded.document",params![id,now(),input["transformerConfig"].to_string()])?;
            Ok(json!({}))
        }
        _ => Err(Error::unsupported(action)),
    }
}

pub(super) struct Pipeline {
    processors: Vec<(String, Value)>,
    patterns: std::collections::BTreeMap<String, Regex>,
}
fn text<'a>(value: &'a Value, key: &str, max: usize) -> Result<&'a str, Error> {
    value[key]
        .as_str()
        .filter(|s| !s.is_empty() && s.chars().count() <= max)
        .ok_or_else(|| invalid(format!("Invalid transformer {key}")))
}
fn keys(value: &Value, allowed: &[&str]) -> Result<(), Error> {
    let object = value
        .as_object()
        .ok_or_else(|| invalid("Processor configuration must be an object"))?;
    if object.keys().any(|key| !allowed.contains(&key.as_str())) {
        return Err(invalid("Unknown processor field"));
    }
    Ok(())
}
fn entries<'a>(value: &'a Value, key: &str, max: usize) -> Result<&'a Vec<Value>, Error> {
    value[key]
        .as_array()
        .filter(|v| !v.is_empty() && v.len() <= max)
        .ok_or_else(|| invalid(format!("Invalid processor {key}")))
}
fn path(value: &str) -> Result<Vec<&str>, Error> {
    let parts = value.split('.').collect::<Vec<_>>();
    if value.is_empty() || parts.iter().any(|p| p.is_empty()) || value.chars().count() > 128 {
        return Err(invalid("Invalid field path"));
    }
    Ok(parts)
}
fn get<'a>(value: &'a Value, key: &str, metadata: &'a Value) -> Option<&'a Value> {
    if key.starts_with('@') {
        return metadata.get(key);
    }
    let mut node = value;
    for part in key.split('.') {
        node = match node {
            Value::Array(a) => a.get(part.parse::<usize>().ok()?)?,
            _ => node.get(part)?,
        };
    }
    Some(node)
}
fn remove(value: &mut Value, key: &str) -> Option<Value> {
    let (parent, last) = key.rsplit_once('.').unwrap_or(("", key));
    let mut node = value;
    if !parent.is_empty() {
        for part in parent.split('.') {
            node = node.get_mut(part)?;
        }
    }
    node.as_object_mut()?.remove(last)
}
fn set(value: &mut Value, key: &str, new: Value, overwrite: bool) -> Result<(), Error> {
    let mut node = value;
    let parts = path(key)?;
    for part in &parts[..parts.len() - 1] {
        if !node.is_object() {
            return Err(invalid("Destination parent is not an object"));
        }
        if node.get(*part).is_none() {
            node[*part] = json!({});
        }
        node = &mut node[*part];
    }
    let map = node
        .as_object_mut()
        .ok_or_else(|| invalid("Destination is not an object"))?;
    if overwrite || !map.contains_key(parts[parts.len() - 1]) {
        map.insert(parts.last().unwrap().to_string(), new);
    }
    Ok(())
}
impl Pipeline {
    pub(super) fn new(config: &Value) -> Result<Self, Error> {
        let list = config
            .as_array()
            .filter(|v| !v.is_empty() && v.len() <= 20)
            .ok_or_else(|| invalid("Supply 1 to 20 processors"))?;
        let mut processors = Vec::new();
        let mut patterns = std::collections::BTreeMap::new();
        for (index, processor) in list.iter().enumerate() {
            let object = processor
                .as_object()
                .filter(|v| v.len() == 1)
                .ok_or_else(|| invalid("Each processor must contain exactly one operation"))?;
            let (kind, settings) = object.iter().next().unwrap();
            if index == 0 && !matches!(kind.as_str(), "parseJSON" | "parseKeyValue") {
                return Err(invalid("The first processor must parse the log message"));
            }
            match kind.as_str() {
                "parseJSON" => {
                    keys(settings, &["source", "destination"])?;
                    for key in ["source", "destination"] {
                        if settings.get(key).is_some() {
                            path(text(settings, key, 128)?)?;
                        }
                    }
                }
                "parseKeyValue" => {
                    keys(
                        settings,
                        &[
                            "source",
                            "destination",
                            "fieldDelimiter",
                            "keyValueDelimiter",
                            "keyPrefix",
                            "nonMatchValue",
                            "overwriteIfExists",
                        ],
                    )?;
                    for key in [
                        "source",
                        "destination",
                        "fieldDelimiter",
                        "keyValueDelimiter",
                        "keyPrefix",
                        "nonMatchValue",
                    ] {
                        if settings.get(key).is_some() {
                            text(settings, key, 128)?;
                        }
                    }
                    boolean(settings, "overwriteIfExists", false)?;
                }
                "lowerCaseString" | "upperCaseString" | "trimString" | "deleteKeys" => {
                    keys(settings, &["withKeys"])?;
                    for key in entries(
                        settings,
                        "withKeys",
                        if kind == "deleteKeys" { 5 } else { 10 },
                    )? {
                        path(key.as_str().ok_or_else(|| invalid("Expected field path"))?)?;
                    }
                }
                "addKeys" | "copyValue" | "moveKeys" | "renameKeys" | "typeConverter"
                | "splitString" | "substituteString" => {
                    keys(settings, &["entries"])?;
                    for entry in entries(
                        settings,
                        "entries",
                        if matches!(
                            kind.as_str(),
                            "typeConverter" | "splitString" | "substituteString"
                        ) {
                            10
                        } else {
                            5
                        },
                    )? {
                        let allowed: &[&str] = match kind.as_str() {
                            "addKeys" => &["key", "value", "overwriteIfExists"],
                            "copyValue" | "moveKeys" => &["source", "target", "overwriteIfExists"],
                            "renameKeys" => &["key", "renameTo", "overwriteIfExists"],
                            "typeConverter" => &["key", "type"],
                            "splitString" => &["source", "delimiter"],
                            _ => &["source", "from", "to"],
                        };
                        keys(entry, allowed)?;
                        for key in allowed {
                            if *key == "overwriteIfExists" {
                                boolean(entry, key, false)?;
                            } else {
                                let value =
                                    text(entry, key, if *key == "value" { 256 } else { 128 })?;
                                if matches!(*key, "source" | "target" | "key" | "renameTo") {
                                    path(value)?;
                                }
                            }
                        }
                        if matches!(kind.as_str(), "moveKeys" | "renameKeys") {
                            let source =
                                entry["source"].as_str().or(entry["key"].as_str()).unwrap();
                            let target = entry["target"]
                                .as_str()
                                .or(entry["renameTo"].as_str())
                                .unwrap();
                            if source != target
                                && (source.starts_with(&format!("{target}."))
                                    || target.starts_with(&format!("{source}.")))
                            {
                                return Err(invalid(
                                    "Move and rename paths must not contain each other",
                                ));
                            }
                        }
                        if kind == "typeConverter"
                            && !matches!(
                                entry["type"].as_str(),
                                Some("boolean" | "integer" | "double" | "string")
                            )
                        {
                            return Err(invalid("Invalid conversion type"));
                        }
                        if kind == "substituteString" {
                            let from = text(entry, "from", 128)?;
                            patterns.insert(
                                from.to_owned(),
                                Regex::new(from)
                                    .map_err(|_| invalid("Invalid substitution regex"))?,
                            );
                        }
                    }
                }
                _ => {
                    return Err(Error::unsupported(&format!(
                        "Log transformer processor {kind}"
                    )));
                }
            }
            processors.push((kind.clone(), settings.clone()));
        }
        Ok(Self {
            processors,
            patterns,
        })
    }
    pub(super) fn apply(&self, message: &str, metadata: &Value) -> Result<String, Error> {
        let mut value = json!({});
        let mut context = metadata.clone();
        context["@message"] = json!(message);
        for (kind, settings) in &self.processors {
            match kind.as_str() {
                "parseJSON" | "parseKeyValue" => {
                    let source = settings["source"].as_str().unwrap_or("@message");
                    let raw = get(&value, source, &context)
                        .and_then(Value::as_str)
                        .ok_or_else(|| invalid("Parser source must be a string"))?;
                    let parsed = if kind == "parseJSON" {
                        serde_json::from_str::<Value>(raw)
                            .map_err(|_| invalid("Invalid JSON log message"))?
                    } else {
                        let mut map = serde_json::Map::new();
                        let delimiter = settings["fieldDelimiter"].as_str().unwrap_or("&");
                        let pair = settings["keyValueDelimiter"].as_str().unwrap_or("=");
                        let prefix = settings["keyPrefix"].as_str().unwrap_or("");
                        for field in raw.split(delimiter) {
                            let (key, item) = field.split_once(pair).unwrap_or((
                                field,
                                settings["nonMatchValue"].as_str().unwrap_or(""),
                            ));
                            if !key.is_empty() {
                                let key = format!("{prefix}{key}");
                                if settings["overwriteIfExists"] == true || !map.contains_key(&key)
                                {
                                    map.insert(key, json!(item));
                                }
                            }
                        }
                        Value::Object(map)
                    };
                    if !parsed.is_object() {
                        return Err(invalid("Parsed log must be an object"));
                    }
                    if let Some(destination) = settings["destination"].as_str() {
                        set(&mut value, destination, parsed, true)?;
                    } else {
                        value
                            .as_object_mut()
                            .unwrap()
                            .extend(parsed.as_object().unwrap().clone());
                    }
                }
                "deleteKeys" => {
                    for key in settings["withKeys"].as_array().unwrap() {
                        remove(&mut value, key.as_str().unwrap());
                    }
                }
                "lowerCaseString" | "upperCaseString" | "trimString" => {
                    for key in settings["withKeys"].as_array().unwrap() {
                        let key = key.as_str().unwrap();
                        if let Some(v) = get(&value, key, &context) {
                            let v = v.as_str().ok_or_else(|| invalid("Expected string field"))?;
                            let v = match kind.as_str() {
                                "lowerCaseString" => v.to_lowercase(),
                                "upperCaseString" => v.to_uppercase(),
                                _ => v.trim().to_owned(),
                            };
                            set(&mut value, key, json!(v), true)?;
                        }
                    }
                }
                _ => {
                    for entry in settings["entries"].as_array().unwrap() {
                        let source = entry["source"].as_str().or(entry["key"].as_str()).unwrap();
                        let overwrite = entry["overwriteIfExists"] == true;
                        if kind == "addKeys" {
                            set(&mut value, source, entry["value"].clone(), overwrite)?;
                            continue;
                        }
                        let Some(original) = get(&value, source, &context).cloned() else {
                            continue;
                        };
                        match kind.as_str() {
                            "copyValue" | "moveKeys" | "renameKeys" => {
                                let target = entry["target"]
                                    .as_str()
                                    .or(entry["renameTo"].as_str())
                                    .unwrap();
                                if source == target
                                    || (!overwrite && get(&value, target, &context).is_some())
                                {
                                    continue;
                                }
                                set(&mut value, target, original, overwrite)?;
                                if kind != "copyValue" {
                                    remove(&mut value, source);
                                }
                            }
                            "splitString" => {
                                let text = original
                                    .as_str()
                                    .ok_or_else(|| invalid("Expected string field"))?;
                                set(
                                    &mut value,
                                    source,
                                    json!(
                                        text.split(entry["delimiter"].as_str().unwrap())
                                            .collect::<Vec<_>>()
                                    ),
                                    true,
                                )?;
                            }
                            "substituteString" => {
                                let text = original
                                    .as_str()
                                    .ok_or_else(|| invalid("Expected string field"))?;
                                let replacement = self.patterns[entry["from"].as_str().unwrap()]
                                    .replace_all(text, entry["to"].as_str().unwrap());
                                set(&mut value, source, json!(replacement), true)?;
                            }
                            "typeConverter" => {
                                let text = original
                                    .as_str()
                                    .map(str::to_owned)
                                    .unwrap_or_else(|| original.to_string());
                                let converted = match entry["type"].as_str().unwrap() {
                                    "string" => json!(text),
                                    "integer" => json!(
                                        text.parse::<i64>()
                                            .map_err(|_| invalid("Cannot convert to integer"))?
                                    ),
                                    "double" => {
                                        let n = text
                                            .parse::<f64>()
                                            .ok()
                                            .filter(|n| n.is_finite())
                                            .ok_or_else(|| invalid("Cannot convert to double"))?;
                                        json!(n)
                                    }
                                    "boolean" => match text.to_ascii_lowercase().as_str() {
                                        "true" => json!(true),
                                        "false" => json!(false),
                                        _ => return Err(invalid("Cannot convert to boolean")),
                                    },
                                    _ => unreachable!(),
                                };
                                set(&mut value, source, converted, true)?;
                            }
                            _ => unreachable!(),
                        }
                    }
                }
            }
        }
        let output = value.to_string();
        if output.len() > 1_048_576 {
            return Err(invalid("Transformed log exceeds 1 MiB"));
        }
        Ok(output)
    }
}

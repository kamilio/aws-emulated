//! Bounded native S3 datasets for JSONPath Distributed Maps.
use super::*;
#[cfg(feature = "s3")]
const MAX_OBJECT: usize = 16 * 1024 * 1024;
#[cfg(feature = "s3")]
const MAX_LOCAL_ITEMS: usize = 100_000;
fn failed(message: impl Into<String>) -> Error {
    Error::new("States.ItemReaderFailed", message)
}
pub(super) fn validate(reader: &Value) -> Result<(), Error> {
    if !cfg!(feature = "s3") {
        return Err(Error::unsupported("ItemReader requires the S3 feature"));
    }
    let bad = |message: &str| Error::new("InvalidDefinition", message);
    let reader = reader
        .as_object()
        .ok_or_else(|| bad("ItemReader must be an object"))?;
    if reader
        .keys()
        .any(|k| !matches!(k.as_str(), "Resource" | "Parameters" | "ReaderConfig"))
    {
        return Err(Error::unsupported("ItemReader field"));
    }
    if !reader
        .get("Resource")
        .and_then(Value::as_str)
        .is_some_and(|v| {
            v.starts_with("arn:")
                && v.split(':').nth(2) == Some("states")
                && v.ends_with(":::s3:getObject")
        })
    {
        return Err(Error::unsupported("ItemReader supports s3:getObject only"));
    }
    let params = reader
        .get("Parameters")
        .and_then(Value::as_object)
        .ok_or_else(|| bad("ItemReader Parameters must be an object"))?;
    if params.keys().any(|key| {
        !matches!(
            key.trim_end_matches(".$"),
            "Bucket" | "Key" | "VersionId" | "ExpectedBucketOwner"
        )
    }) {
        return Err(Error::unsupported("ItemReader S3 parameter"));
    }
    for key in ["Bucket", "Key"] {
        if !params.contains_key(key) && !params.contains_key(&format!("{key}.$")) {
            return Err(bad("ItemReader requires Bucket and Key"));
        }
    }
    data::validate_template(&Value::Object(params.clone())).map_err(|e| bad(&e.message))?;
    let config = reader
        .get("ReaderConfig")
        .and_then(Value::as_object)
        .ok_or_else(|| bad("ItemReader ReaderConfig is required"))?;
    if config.keys().any(|k| {
        !matches!(
            k.as_str(),
            "InputType"
                | "MaxItems"
                | "MaxItemsPath"
                | "ItemsPointer"
                | "CSVHeaderLocation"
                | "CSVHeaders"
                | "CSVDelimiter"
        )
    }) {
        return Err(Error::unsupported("ItemReader configuration field"));
    }
    let kind = config
        .get("InputType")
        .and_then(Value::as_str)
        .unwrap_or("");
    if !matches!(kind, "JSON" | "JSONL" | "CSV") {
        return Err(Error::unsupported(
            "ItemReader supports JSON, JSONL and CSV",
        ));
    }
    if config.contains_key("MaxItems") && config.contains_key("MaxItemsPath") {
        return Err(bad("MaxItems and MaxItemsPath are mutually exclusive"));
    }
    if config
        .get("MaxItems")
        .is_some_and(|v| v.as_u64().is_none_or(|n| n == 0 || n > 100_000_000))
    {
        return Err(bad("MaxItems must be between 1 and 100000000"));
    }
    if let Some(path) = config.get("MaxItemsPath") {
        data::validate_reference(path.as_str().ok_or_else(|| bad("Invalid MaxItemsPath"))?)
            .map_err(|e| bad(&e.message))?;
    }
    if let Some(pointer) = config.get("ItemsPointer") {
        if kind != "JSON"
            || pointer
                .as_str()
                .is_none_or(|s| s.len() >= 2000 || !s.is_empty() && !s.starts_with('/'))
        {
            return Err(bad("ItemsPointer requires a JSONPointer on JSON input"));
        }
    }
    if kind != "CSV" && config.keys().any(|k| k.starts_with("CSV")) {
        return Err(bad("CSV settings require CSV input"));
    }
    if kind == "CSV" {
        let location = config
            .get("CSVHeaderLocation")
            .and_then(Value::as_str)
            .unwrap_or("FIRST_ROW");
        if !matches!(location, "FIRST_ROW" | "GIVEN") {
            return Err(bad("Invalid CSVHeaderLocation"));
        }
        if let Some(delimiter) = config.get("CSVDelimiter") {
            if !matches!(
                delimiter.as_str(),
                Some("COMMA" | "PIPE" | "SEMICOLON" | "SPACE" | "TAB")
            ) {
                return Err(bad("Invalid CSVDelimiter"));
            }
        }
        if location == "GIVEN" {
            headers(config.get("CSVHeaders").unwrap_or(&Value::Null))
                .map_err(|e| bad(&e.message))?;
        } else if config.contains_key("CSVHeaders") {
            return Err(bad("CSVHeaders requires GIVEN location"));
        }
    }
    Ok(())
}
fn headers(value: &Value) -> Result<Vec<String>, Error> {
    let values = value
        .as_array()
        .filter(|v| !v.is_empty())
        .ok_or_else(|| failed("CSV headers must be a nonempty list"))?;
    let mut seen = std::collections::BTreeSet::new();
    let mut result = Vec::new();
    let mut bytes = values.len() - 1;
    for value in values {
        let name = value
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| failed("CSV headers must be nonempty strings"))?;
        bytes += name.len();
        if !seen.insert(name) {
            return Err(failed("Duplicate CSV header"));
        }
        result.push(name.to_owned());
    }
    if bytes > 10240 {
        return Err(failed("CSV headers exceed 10 KiB"));
    }
    Ok(result)
}
#[cfg(feature = "s3")]
pub(super) fn read(
    db: &Connection,
    ctx: &Context,
    reader: &Value,
    input: &Value,
    context: &Value,
    variables: &Value,
) -> Result<(Value, String), Error> {
    let parameters = data::template(&reader["Parameters"], input, context, variables)?;
    let bucket = required(&parameters, "Bucket")?;
    let key = required(&parameters, "Key")?;
    if reader["Resource"]
        .as_str()
        .and_then(|v| v.split(':').nth(1))
        != Some(ctx.partition())
    {
        return Err(failed("ItemReader resource belongs to another partition"));
    }
    if parameters
        .get("ExpectedBucketOwner")
        .is_some_and(|v| v.as_str() != Some(&ctx.account))
    {
        return Err(failed(
            "ExpectedBucketOwner does not match the local account",
        ));
    }
    let version = parameters
        .get("VersionId")
        .map(|v| {
            v.as_str()
                .ok_or_else(|| failed("VersionId must be a string"))
        })
        .transpose()?;
    let config = &reader["ReaderConfig"];
    let limit = if let Some(path) = config["MaxItemsPath"].as_str() {
        data::select(path, input, context, variables)?
    } else {
        config
            .get("MaxItems")
            .cloned()
            .unwrap_or(json!(100_000_000))
    };
    let limit = limit
        .as_u64()
        .filter(|n| *n > 0 && *n <= 100_000_000)
        .ok_or_else(|| failed("Resolved MaxItems must be between 1 and 100000000"))?
        as usize;
    #[cfg(feature = "s3")]
    let bytes =
        crate::s3::source_object(db, ctx, bucket, key, version, MAX_OBJECT).map_err(|error| {
            if error.status.is_server_error() || error.code == "ServiceDisabled" {
                error
            } else {
                failed(format!("S3 ItemReader {}: {}", error.code, error.message))
            }
        })?;
    let source = format!("S3://{bucket}/{key}");
    Ok((parse(&bytes, config, limit)?, source))
}
#[cfg(feature = "s3")]
fn push(items: &mut Vec<Value>, value: Value, decoded_bytes: &mut usize) -> Result<(), Error> {
    if items.len() == MAX_LOCAL_ITEMS {
        return Err(failed(
            "Local ItemReader is limited to 100000 items; use MaxItems to bound this dataset",
        ));
    }
    let bytes = value.to_string().len();
    if bytes > 8 * 1024 * 1024 {
        return Err(failed("An S3 source item exceeds 8 MiB"));
    }
    *decoded_bytes += bytes + usize::from(!items.is_empty());
    if *decoded_bytes > MAX_OBJECT {
        return Err(failed("Local ItemReader decoded dataset exceeds 16 MiB"));
    }
    items.push(value);
    Ok(())
}
#[cfg(feature = "s3")]
fn parse(bytes: &[u8], config: &Value, limit: usize) -> Result<Value, Error> {
    if bytes.starts_with(&[0x1f, 0x8b]) || bytes.starts_with(&[0x28, 0xb5, 0x2f, 0xfd]) {
        return Err(failed(
            "Compressed S3 ItemReader objects are not implemented",
        ));
    }
    let text = std::str::from_utf8(bytes)
        .map_err(|_| failed("ItemReader requires UTF-8 input"))?
        .trim_start_matches('\u{feff}');
    let mut items = Vec::new();
    let mut decoded_bytes = 2usize;
    match config["InputType"].as_str().expect("validated input type") {
        "JSON" => {
            let value: Value = serde_json::from_str(text)
                .map_err(|e| failed(format!("Invalid JSON dataset: {e}")))?;
            let value = if let Some(pointer) = config["ItemsPointer"].as_str() {
                value
                    .pointer(pointer)
                    .ok_or_else(|| failed("ItemsPointer does not select a dataset"))?
            } else {
                &value
            };
            let array = value
                .as_array()
                .ok_or_else(|| failed("JSON ItemReader requires an array dataset"))?;
            for value in array.iter().take(limit) {
                push(&mut items, value.clone(), &mut decoded_bytes)?;
            }
        }
        "JSONL" => {
            for line in text
                .lines()
                .filter(|line| !line.trim().is_empty())
                .take(limit)
            {
                push(
                    &mut items,
                    serde_json::from_str(line)
                        .map_err(|e| failed(format!("Invalid JSONL record: {e}")))?,
                    &mut decoded_bytes,
                )?;
            }
        }
        "CSV" => {
            let delimiter = match config["CSVDelimiter"].as_str().unwrap_or("COMMA") {
                "PIPE" => b'|',
                "SEMICOLON" => b';',
                "SPACE" => b' ',
                "TAB" => b'\t',
                _ => b',',
            };
            let first = config["CSVHeaderLocation"] != "GIVEN";
            let normalized = csv_escapes(text, delimiter);
            let mut csv = csv::ReaderBuilder::new()
                .flexible(true)
                .has_headers(first)
                .delimiter(delimiter)
                .from_reader(normalized.as_slice());
            let names = if first {
                let names = csv
                    .headers()
                    .map_err(|e| failed(format!("Invalid CSV header: {e}")))?;
                headers(&json!(names
                    .iter()
                    .map(|name| csv_unescape(name, delimiter))
                    .collect::<Vec<_>>()))?
            } else {
                headers(&config["CSVHeaders"])?
            };
            for row in csv.records().take(limit) {
                let row = row.map_err(|e| failed(format!("Invalid CSV row: {e}")))?;
                push(
                    &mut items,
                    Value::Object(
                        names
                            .iter()
                            .enumerate()
                            .map(|(index, name)| {
                                (
                                    name.clone(),
                                    json!(csv_unescape(
                                        row.get(index).unwrap_or_default(),
                                        delimiter
                                    )),
                                )
                            })
                            .collect(),
                    ),
                    &mut decoded_bytes,
                )?;
            }
        }
        _ => unreachable!("validated reader"),
    }
    Ok(Value::Array(items))
}

// The csv crate handles record and quote syntax. Protect AWS backslash escapes
// before parsing so an escaped delimiter in an unquoted field stays literal.
#[cfg(feature = "s3")]
fn csv_escapes(text: &str, delimiter: u8) -> Vec<u8> {
    let mut output = Vec::with_capacity(text.len());
    let mut bytes = text.bytes();
    while let Some(byte) = bytes.next() {
        if byte == b'\\' {
            match bytes.next() {
                Some(value) if value == delimiter => output.extend_from_slice(b"\0d"),
                Some(b'"') => output.extend_from_slice(b"\0q"),
                Some(b'\\') => output.extend_from_slice(b"\0b"),
                Some(0) => output.extend_from_slice(b"\0z"),
                Some(value) => output.push(value),
                None => {}
            }
        } else if byte == 0 {
            output.extend_from_slice(b"\0z");
        } else {
            output.push(byte);
        }
    }
    output
}

#[cfg(feature = "s3")]
fn csv_unescape(field: &str, delimiter: u8) -> String {
    let mut output = Vec::with_capacity(field.len());
    let mut bytes = field.bytes();
    while let Some(byte) = bytes.next() {
        if byte == 0 {
            output.push(match bytes.next() {
                Some(b'd') => delimiter,
                Some(b'q') => b'"',
                Some(b'b') => b'\\',
                _ => 0,
            });
        } else {
            output.push(byte);
        }
    }
    String::from_utf8(output).expect("CSV escape normalization preserves UTF-8")
}

#[cfg(not(feature = "s3"))]
pub(super) fn read(
    _db: &Connection,
    _ctx: &Context,
    _reader: &Value,
    _input: &Value,
    _context: &Value,
    _variables: &Value,
) -> Result<(Value, String), Error> {
    Err(failed(
        "S3 ItemReader is unavailable because the local S3 service is disabled",
    ))
}

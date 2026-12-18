//! Bounded native S3 datasets for JSONPath Distributed Maps.
use super::*;
#[cfg(feature = "s3")]
mod compression;
#[cfg(feature = "s3")]
mod inventory;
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
    let resource = reader.get("Resource").and_then(Value::as_str).unwrap_or("");
    let list = resource.ends_with(":::s3:listObjectsV2");
    if !resource.starts_with("arn:")
        || resource.split(':').nth(2) != Some("states")
        || !(list || resource.ends_with(":::s3:getObject"))
    {
        return Err(Error::unsupported(
            "ItemReader supports s3:getObject and s3:listObjectsV2",
        ));
    }
    let params = reader
        .get("Parameters")
        .and_then(Value::as_object)
        .ok_or_else(|| bad("ItemReader Parameters must be an object"))?;
    if params.keys().any(|key| {
        let key = key.trim_end_matches(".$");
        !matches!(key, "Bucket" | "ExpectedBucketOwner")
            && !(if list {
                matches!(key, "Prefix")
            } else {
                matches!(key, "Key" | "VersionId")
            })
    }) {
        return Err(Error::unsupported("ItemReader S3 parameter"));
    }
    for key in if list {
        &["Bucket"][..]
    } else {
        &["Bucket", "Key"][..]
    } {
        if !params.contains_key(*key) && !params.contains_key(&format!("{key}.$")) {
            return Err(bad(
                "ItemReader requires Bucket, and getObject requires Key",
            ));
        }
    }
    data::validate_template(&Value::Object(params.clone())).map_err(|e| bad(&e.message))?;
    let empty = serde_json::Map::new();
    let config = match reader.get("ReaderConfig") {
        Some(value) => value
            .as_object()
            .ok_or_else(|| bad("ReaderConfig must be an object"))?,
        None if list => &empty,
        None => return Err(bad("ItemReader ReaderConfig is required")),
    };
    let transformation = config
        .get("Transformation")
        .and_then(Value::as_str)
        .unwrap_or("NONE");
    if config
        .get("Transformation")
        .is_some_and(|v| !matches!(v.as_str(), Some("NONE" | "LOAD_AND_FLATTEN")))
    {
        return Err(bad("Invalid ItemReader Transformation"));
    }
    if !list && config.contains_key("Transformation") {
        return Err(bad("Transformation requires s3:listObjectsV2"));
    }
    if config.keys().any(|k| {
        !matches!(
            k.as_str(),
            "InputType"
                | "ManifestType"
                | "Transformation"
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
    let inventory =
        kind == "MANIFEST" || config.get("ManifestType") == Some(&json!("S3_INVENTORY"));
    if let Some(manifest) = config.get("ManifestType") {
        match manifest.as_str() {
            Some("S3_INVENTORY") if config.contains_key("InputType") => {
                return Err(bad("S3_INVENTORY requires InputType to be omitted"));
            }
            Some("ATHENA_DATA") if list || !matches!(kind, "CSV" | "JSONL" | "PARQUET") => {
                return Err(bad("ATHENA_DATA requires s3:getObject and CSV, JSONL or PARQUET input"));
            }
            Some("ATHENA_DATA" | "S3_INVENTORY") => {}
            _ => return Err(bad("Invalid ItemReader ManifestType")),
        }
    }
    if inventory && list {
        return Err(bad("S3 Inventory requires s3:getObject"));
    }
    if inventory && config.keys().any(|k| k.starts_with("CSV")) {
        return Err(Error::unsupported(
            "S3 Inventory uses CSV headers from its fileSchema",
        ));
    }
    if !inventory
        && !(list && transformation == "NONE" && !config.contains_key("InputType"))
        && !matches!(kind, "JSON" | "JSONL" | "CSV" | "PARQUET")
    {
        return Err(Error::unsupported(
            "ItemReader supports JSON, JSONL, CSV and PARQUET",
        ));
    }
    if kind == "PARQUET"
        && (params.contains_key("VersionId") || params.contains_key("VersionId.$"))
    {
        return Err(bad("VersionId is not supported for PARQUET input"));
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
fn item_limit(config: &Value, input: &Value, context: &Value, variables: &Value) -> Result<usize, Error> {
    let limit = if let Some(path) = config["MaxItemsPath"].as_str() {
        data::select(path, input, context, variables)?
    } else {
        config.get("MaxItems").cloned().unwrap_or(json!(100_000_000))
    };
    limit
        .as_u64()
        .filter(|n| *n > 0 && *n <= 100_000_000)
        .map(|n| n as usize)
        .ok_or_else(|| failed("Resolved MaxItems must be between 1 and 100000000"))
}

#[cfg(feature = "s3")]
pub(super) fn inspect(
    reader: &Value,
    raw: &str,
    input: &Value,
    context: &Value,
    variables: &Value,
) -> Result<Vec<Value>, Error> {
    validate(reader)?;
    let config = &reader["ReaderConfig"];
    if reader["Resource"]
        .as_str()
        .is_some_and(|resource| resource.ends_with(":::s3:listObjectsV2"))
        || config.get("ManifestType").is_some()
        || !matches!(config["InputType"].as_str(), Some("JSON" | "JSONL" | "CSV"))
    {
        return Err(Error::unsupported(
            "TestState mapItemReaderData supports getObject JSON, JSONL and CSV datasets",
        ));
    }
    let limit = item_limit(config, input, context, variables)?;
    let mut items = Vec::new();
    parse(raw.as_bytes(), config, limit, &mut items, &mut 2, &mut 0)?;
    Ok(items)
}

#[cfg(not(feature = "s3"))]
pub(super) fn inspect(
    _reader: &Value,
    _raw: &str,
    _input: &Value,
    _context: &Value,
    _variables: &Value,
) -> Result<Vec<Value>, Error> {
    Err(Error::unsupported("ItemReader requires the S3 feature"))
}

#[cfg(feature = "s3")]
pub(super) fn read(
    db: &Connection,
    ctx: &Context,
    reader: &Value,
    input: &Value,
    context: &Value,
    variables: &Value,
) -> Result<(Value, Value), Error> {
    let parameters = data::template(&reader["Parameters"], input, context, variables)?;
    let bucket = required(&parameters, "Bucket")?;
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
    let limit = item_limit(config, input, context, variables)?;
    if reader["Resource"]
        .as_str()
        .is_some_and(|r| r.ends_with(":::s3:listObjectsV2"))
    {
        let prefix = match parameters.get("Prefix") {
            Some(value) => value
                .as_str()
                .ok_or_else(|| failed("Prefix must be a string"))?,
            None => "",
        };
        let flatten = config["Transformation"] == "LOAD_AND_FLATTEN";
        let objects = crate::s3::source_objects(
            db,
            ctx,
            bucket,
            prefix,
            if flatten {
                MAX_LOCAL_ITEMS + 1
            } else {
                limit.min(MAX_LOCAL_ITEMS + 1)
            },
        )
        .map_err(source_error)?;
        if objects.len() > MAX_LOCAL_ITEMS {
            return Err(failed(
                "Local ItemReader listing exceeds 100000 objects; use a narrower Prefix",
            ));
        }
        let mut items = Vec::new();
        let mut decoded_bytes = 2;
        if !flatten {
            for object in objects {
                push(&mut items, object, &mut decoded_bytes)?;
            }
            return Ok((Value::Array(items), json!(format!("S3://{bucket}"))));
        }
        return read_files(
            db,
            ctx,
            objects.iter().map(|object| Ok((bucket, required(object, "Key")?))),
            config,
            limit,
            0,
        );
    }
    let key = required(&parameters, "Key")?;
    let bytes = crate::s3::source_object(db, ctx, bucket, key, version, MAX_OBJECT)
        .map_err(source_error)?;
    if config["InputType"] == "MANIFEST" || config["ManifestType"] == "S3_INVENTORY" {
        return inventory::read(db, ctx, bucket, &bytes, limit);
    }
    if config["ManifestType"] == "ATHENA_DATA" {
        let decoded = compression::decode(&bytes)?;
        let mut manifest = csv::ReaderBuilder::new()
            .has_headers(false)
            .from_reader(decoded.as_ref());
        let files = manifest.records().map(|record| {
            let record = record.map_err(|e| failed(format!("Invalid Athena manifest: {e}")))?;
            let (bucket, key) = record.get(0)
                .filter(|_| record.len() == 1)
                .and_then(|uri| uri.strip_prefix("s3://"))
                .and_then(|path| path.split_once('/'))
                .filter(|(bucket, key)| !bucket.is_empty() && !key.is_empty())
                .ok_or_else(|| failed("Athena manifest requires one s3://bucket/key per row"))?;
            Ok((bucket.to_owned(), key.to_owned()))
        });
        return read_files(db, ctx, files, config, limit, decoded.len());
    }
    let source = format!("S3://{bucket}/{key}");
    let mut items = Vec::new();
    parse(&bytes, config, limit, &mut items, &mut 2, &mut 0)?;
    Ok((Value::Array(items), json!(source)))
}
#[cfg(feature = "s3")]
fn read_files<B: AsRef<str>, K: AsRef<str>>(
    db: &Connection,
    ctx: &Context,
    files: impl IntoIterator<Item = Result<(B, K), Error>>,
    config: &Value,
    limit: usize,
    mut expanded_bytes: usize,
) -> Result<(Value, Value), Error> {
    let mut items = Vec::new();
    let mut decoded_bytes = 2;
    // Persist one source range per nonempty object rather than repeat its URI
    // for every row. ItemSelector resolves the original source even in batches.
    let mut ranges = Vec::new();
    for (index, file) in files.into_iter().enumerate() {
        if items.len() == limit {
            break;
        }
        if index >= MAX_LOCAL_ITEMS {
            return Err(failed("Local ItemReader is limited to 100000 files"));
        }
        let (bucket, key) = file?;
        let (bucket, key) = (bucket.as_ref(), key.as_ref());
        let bytes = crate::s3::source_object(db, ctx, bucket, key, None, MAX_OBJECT)
            .map_err(source_error)?;
        let start = items.len();
        parse(
            &bytes,
            config,
            limit - start,
            &mut items,
            &mut decoded_bytes,
            &mut expanded_bytes,
        )?;
        if items.len() != start {
            let source = format!("S3://{bucket}/{key}");
            decoded_bytes += source.len() + 32;
            if decoded_bytes > MAX_OBJECT {
                return Err(failed("Local ItemReader decoded dataset exceeds 16 MiB"));
            }
            ranges.push(json!({"start":start,"source":source}));
        }
    }
    Ok((Value::Array(items), json!({"ranges":ranges})))
}
#[cfg(feature = "s3")]
fn source_error(error: Error) -> Error {
    if error.status.is_server_error() || error.code == "ServiceDisabled" {
        error
    } else {
        failed(format!("S3 ItemReader {}: {}", error.code, error.message))
    }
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
fn parse(
    bytes: &[u8],
    config: &Value,
    limit: usize,
    items: &mut Vec<Value>,
    decoded_bytes: &mut usize,
    expanded_bytes: &mut usize,
) -> Result<(), Error> {
    if config["InputType"] == "PARQUET" {
        use parquet::file::reader::FileReader;
        let (reader, size) = crate::parquet_rows::open(bytes, true, None).map_err(failed)?;
        if size > MAX_OBJECT.saturating_sub(*expanded_bytes) {
            return Err(failed("Local ItemReader expanded dataset exceeds 16 MiB"));
        }
        *expanded_bytes += size;
        let invalid = |error| failed(format!("Invalid Parquet record: {error}"));
        for row in reader.get_row_iter(None).map_err(invalid)?.take(limit) {
            push(items, row.map_err(invalid)?.to_json_value(), decoded_bytes)?;
        }
        return Ok(());
    }
    let decoded = compression::decode(bytes)?;
    let bytes = decoded.as_ref();
    *expanded_bytes += bytes.len();
    if *expanded_bytes > MAX_OBJECT {
        return Err(failed("Local ItemReader expanded dataset exceeds 16 MiB"));
    }
    let text = std::str::from_utf8(bytes)
        .map_err(|_| failed("ItemReader requires UTF-8 input"))?
        .trim_start_matches('\u{feff}');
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
                push(items, value.clone(), decoded_bytes)?;
            }
        }
        "JSONL" => {
            for line in text
                .lines()
                .filter(|line| !line.trim().is_empty())
                .take(limit)
            {
                push(
                    items,
                    serde_json::from_str(line)
                        .map_err(|e| failed(format!("Invalid JSONL record: {e}")))?,
                    decoded_bytes,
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
                    items,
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
                    decoded_bytes,
                )?;
            }
        }
        _ => unreachable!("validated reader"),
    }
    Ok(())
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
) -> Result<(Value, Value), Error> {
    Err(failed(
        "S3 ItemReader is unavailable because the local S3 service is disabled",
    ))
}

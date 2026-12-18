use super::*;

const MAX_RECORD: usize = 1024 * 1024;

fn json_row(row: Value) -> Result<Value, Error> {
    let object = row
        .as_object()
        .ok_or_else(|| invalid("Import record must be an object"))?;
    let mut input = json!({});
    for (source, target) in [
        ("emailAddress", "EmailAddress"),
        ("reason", "Reason"),
        ("unsubscribeAll", "UnsubscribeAll"),
        ("attributesData", "AttributesData"),
    ] {
        if let Some(value) = object.get(source) {
            input[target] = value.clone();
        }
    }
    if let Some(preferences) = object.get("topicPreferences") {
        input["TopicPreferences"] = json!(preferences
            .as_array()
            .ok_or_else(|| invalid("Invalid topicPreferences"))?
            .iter()
            .map(|p| json!({"TopicName":p["topicName"],"SubscriptionStatus":p["subscriptionStatus"]}))
            .collect::<Vec<_>>());
    }
    Ok(input)
}

fn csv_row(
    row: &csv::StringRecord,
    headers: Option<&csv::StringRecord>,
    deleting: bool,
) -> Result<Value, Error> {
    let Some(headers) = headers else {
        if row.len() != 2 && !(deleting && row.len() == 1) {
            return Err(invalid("Expected email address and suppression reason"));
        }
        return Ok(json!({"EmailAddress":row[0],"Reason":row.get(1)}));
    };
    if headers.len() != row.len() {
        return Err(invalid("Contact record does not match its CSV header"));
    }
    let mut input = json!({});
    let mut preferences = Vec::new();
    for (header, value) in headers.iter().zip(row.iter()) {
        if value.is_empty() {
            continue;
        }
        match header {
            "emailAddress" => input["EmailAddress"] = json!(value),
            "unsubscribeAll" => {
                input["UnsubscribeAll"] = json!(
                    value
                        .parse::<bool>()
                        .map_err(|_| invalid("Invalid unsubscribeAll"))?
                );
            }
            "attributesData" => input["AttributesData"] = json!(value),
            "topicPreferences" => {
                let parsed: Value = serde_json::from_str(value)
                    .map_err(|_| invalid("Invalid topicPreferences JSON"))?;
                let converted = json_row(json!({"topicPreferences":parsed}))?;
                preferences.extend(converted["TopicPreferences"].as_array().unwrap().clone());
            }
            _ => {
                let topic = header
                    .strip_prefix("topicPreferences.")
                    .ok_or_else(|| invalid("Unknown contact CSV header"))?;
                preferences.push(json!({"TopicName":topic,"SubscriptionStatus":value}));
            }
        }
    }
    input["TopicPreferences"] = json!(preferences);
    Ok(input)
}

fn write_row(
    db: &Connection,
    ctx: &Context,
    destination: &Value,
    mut input: Value,
) -> Result<(), Error> {
    if let Some(contact) = destination.get("ContactListDestination") {
        input["ContactListName"] = contact["ContactListName"].clone();
        if contact["ContactListImportAction"] == "DELETE" {
            return match contacts::handle(db, ctx, "DeleteContact", &input) {
                Err(e) if e.code == "NotFoundException" => Ok(()),
                result => result.map(|_| ()),
            };
        }
        match contacts::handle(db, ctx, "CreateContact", &input) {
            Err(e) if e.code == "AlreadyExistsException" => {
                contacts::handle(db, ctx, "UpdateContact", &input).map(|_| ())
            }
            result => result.map(|_| ()),
        }
    } else {
        let deleting =
            destination["SuppressionListDestination"]["SuppressionListImportAction"] == "DELETE";
        let action = if deleting {
            "DeleteSuppressedDestination"
        } else {
            "PutSuppressedDestination"
        };
        match suppression::handle(db, ctx, action, &input) {
            Err(e) if deleting && e.code == "NotFoundException" => Ok(()),
            result => result.map(|_| ()),
        }
    }
}

pub(super) fn apply(
    db: &Connection,
    ctx: &Context,
    destination: &Value,
    format: &str,
    body: &[u8],
) -> Result<(usize, Vec<u8>, usize), Error> {
    let mut processed = 0;
    let mut failures = Vec::new();
    let mut failed = 0;
    let mut consume = |raw: &[u8], row: Result<Value, Error>| -> Result<(), Error> {
        processed += 1;
        match row.and_then(|row| write_row(db, ctx, destination, row)) {
            Ok(()) => Ok(()),
            Err(e)
                if matches!(
                    e.code.as_str(),
                    "InvalidParameterValue" | "BadRequestException"
                ) =>
            {
                failed += 1;
                failures.extend_from_slice(raw);
                if !raw.ends_with(b"\n") {
                    failures.push(b'\n');
                }
                Ok(())
            }
            Err(e) => Err(e),
        }
    };
    match format {
        "JSON" => {
            for raw in body.split_inclusive(|b| *b == b'\n') {
                if raw.iter().all(u8::is_ascii_whitespace) {
                    continue;
                }
                let row = if raw.len() > MAX_RECORD {
                    Err(invalid("Import record exceeds 1 MiB"))
                } else {
                    serde_json::from_slice(raw)
                        .map_err(|_| invalid("Invalid JSON import record"))
                        .and_then(json_row)
                };
                consume(raw, row)?;
            }
        }
        "CSV" => {
            let mut reader = csv::ReaderBuilder::new()
                .has_headers(false)
                .flexible(true)
                .from_reader(body);
            let contacts = destination.get("ContactListDestination").is_some();
            let deleting = destination["SuppressionListDestination"]["SuppressionListImportAction"]
                == "DELETE"
                || destination["ContactListDestination"]["ContactListImportAction"] == "DELETE";
            let mut record = csv::StringRecord::new();
            let headers = if contacts {
                if !reader
                    .read_record(&mut record)
                    .map_err(|_| invalid("Invalid CSV header"))?
                {
                    return Ok((0, Vec::new(), 0));
                }
                if !record.iter().any(|v| v == "emailAddress") {
                    return Err(invalid("Contact CSV requires emailAddress header"));
                }
                let mut seen = std::collections::BTreeSet::new();
                if record.iter().any(|v| !seen.insert(v)) {
                    return Err(invalid("Duplicate CSV header"));
                }
                Some(record.clone())
            } else {
                None
            };
            loop {
                let start = reader.position().byte() as usize;
                let result = reader.read_record(&mut record);
                let end = reader.position().byte() as usize;
                let row = match result {
                    Ok(false) => break,
                    Ok(true) if end - start > MAX_RECORD => {
                        Err(invalid("Import record exceeds 1 MiB"))
                    }
                    Ok(true) => csv_row(&record, headers.as_ref(), deleting),
                    Err(_) => Err(invalid("Invalid CSV import record")),
                };
                consume(&body[start..end], row)?;
            }
        }
        _ => return Err(invalid("Unsupported import data format")),
    }
    Ok((processed, failures, failed))
}

//! Bucket metadata configuration. Table identities are local, with no Iceberg writer.
use super::*;
use analysis::{child, elements, text};
use roxmltree::Node;

fn state<'a>(node: Node<'a, '_>, key: &str) -> Result<&'a str, Error> {
    match text(node, key)? {
        value @ ("ENABLED" | "DISABLED") => Ok(value),
        _ => Err(invalid("Expected ENABLED or DISABLED")),
    }
}

fn expiration(node: Node<'_, '_>) -> Result<Value, Error> {
    let record = child(node, "RecordExpiration")?;
    elements(record, &["Expiration", "Days"], &[])?;
    let value = state(record, "Expiration")?;
    let mut result = json!({"Expiration":value});
    if value == "ENABLED" {
        let days = text(record, "Days")?
            .parse::<i32>()
            .ok()
            .filter(|d| *d >= 7)
            .ok_or_else(|| invalid("Record expiration must be 7 to 2147483647 days"))?;
        result["Days"] = json!(days);
    } else if child(record, "Days").is_ok() {
        return Err(invalid("Disabled expiration must omit Days"));
    }
    Ok(result)
}

fn encryption(node: Node<'_, '_>, region: &str) -> Result<(), Error> {
    if let Ok(settings) = child(node, "EncryptionConfiguration") {
        elements(settings, &["SseAlgorithm", "KmsKeyArn"], &[])?;
        match text(settings, "SseAlgorithm")? {
            "AES256" if child(settings, "KmsKeyArn").is_err() => (),
            "aws:kms" => {
                let arn = text(settings, "KmsKeyArn")?;
                let parts: Vec<_> = arn.split(':').collect();
                if !matches!(parts.as_slice(), ["arn", _, "kms", r, _, key] if *r == region && key.starts_with("key/") && key.len() > 4)
                {
                    return Err(invalid("Expected a KMS key ARN in the bucket region"));
                }
            }
            _ => return Err(invalid("Invalid metadata table encryption settings")),
        }
    }
    Ok(())
}

fn table(arn: &str, name: &str) -> Value {
    json!({"TableName":name,"TableArn":format!("{arn}/table/{}",uuid::Uuid::new_v4()),"TableStatus":"ACTIVE"})
}

fn optional_table(
    region: &str,
    result: &mut Value,
    kind: &str,
    node: Node<'_, '_>,
) -> Result<(), Error> {
    let annotation = kind == "Annotation";
    let allowed = ["ConfigurationState", "EncryptionConfiguration", "Role"];
    elements(node, &allowed[..if annotation { 3 } else { 2 }], &[])?;
    let enabled = state(node, "ConfigurationState")?;
    let key = format!("{kind}TableConfigurationResult");
    let previous = &result[&key];
    let mut next = json!({"ConfigurationState":enabled});
    if enabled == "ENABLED" {
        encryption(node, region)?;
        if previous.get("TableArn").is_some() {
            if child(node, "EncryptionConfiguration").is_ok() {
                return Err(invalid("Table encryption cannot be changed"));
            }
            next = previous.clone();
        } else {
            next = table(
                result["DestinationResult"]["TableBucketArn"]
                    .as_str()
                    .unwrap(),
                &kind.to_ascii_lowercase(),
            );
        }
        next["ConfigurationState"] = json!(enabled);
        if annotation && child(node, "Role").is_ok() {
            next["Role"] = json!(text(node, "Role")?);
        }
    } else {
        if child(node, "EncryptionConfiguration").is_ok() {
            return Err(invalid("Disabled tables cannot specify encryption"));
        }
    }
    result[key] = next;
    Ok(())
}

fn create(
    ctx: &Context,
    region: &str,
    bucket: &str,
    legacy: bool,
    root: Node<'_, '_>,
) -> Result<Value, Error> {
    let prefix = format!(
        "arn:{}:s3tables:{region}:{}:bucket/",
        ctx.partition(),
        ctx.account
    );
    if legacy {
        elements(root, &["S3TablesDestination"], &[])?;
        let destination = child(root, "S3TablesDestination")?;
        elements(destination, &["TableBucketArn", "TableName"], &[])?;
        let arn = text(destination, "TableBucketArn")?;
        let name = text(destination, "TableName")?;
        if arn.strip_prefix(&prefix).is_none_or(|v| {
            !(3..=63).contains(&v.len())
                || !v
                    .bytes()
                    .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'-')
        }) || !(1..=255).contains(&name.len())
            || !name
                .bytes()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'_')
        {
            return Err(invalid("Invalid S3 Tables destination for this bucket"));
        }
        let mut journal = table(arn, name);
        journal["RecordExpiration"] = json!({"Expiration":"DISABLED"});
        return Ok(
            json!({"DestinationResult":{"TableBucketType":"customer","TableBucketArn":arn,"TableNamespace":"aws_s3_metadata"},"JournalTableConfigurationResult":journal}),
        );
    }
    elements(
        root,
        &[
            "JournalTableConfiguration",
            "InventoryTableConfiguration",
            "AnnotationTableConfiguration",
        ],
        &[],
    )?;
    let journal = child(root, "JournalTableConfiguration")?;
    elements(
        journal,
        &["RecordExpiration", "EncryptionConfiguration"],
        &[],
    )?;
    encryption(journal, region)?;
    let arn = format!("{prefix}aws-s3");
    let mut result = json!({"DestinationResult":{"TableBucketType":"aws","TableBucketArn":arn,
        "TableNamespace":format!("b_{}",bucket.replace('.',"_"))},"JournalTableConfigurationResult":table(&arn,"journal")});
    result["JournalTableConfigurationResult"]["RecordExpiration"] = expiration(journal)?;
    for kind in ["Inventory", "Annotation"] {
        if let Ok(node) = child(root, &format!("{kind}TableConfiguration")) {
            optional_table(region, &mut result, kind, node)?;
        }
    }
    Ok(result)
}

// Only the fixed response fields above become element names.
fn fields(value: &Value) -> String {
    value
        .as_object()
        .into_iter()
        .flatten()
        .map(|(name, v)| match v {
            Value::Object(_) => format!("<{name}>{}</{name}>", fields(v)),
            Value::String(s) => field(name, s),
            _ => field(name, &v.to_string()),
        })
        .collect()
}

#[allow(clippy::too_many_arguments)]
pub(super) fn configuration(
    db: &Connection,
    ctx: &Context,
    method: &Method,
    bucket: &str,
    region: &str,
    operation: &str,
    config: &Value,
    body: &[u8],
) -> Result<Response, Error> {
    let legacy = operation == "metadataTable";
    let resource = legacy || operation == "metadataConfiguration";
    let current = &config["metadataConfiguration"];
    let wrong_method = || {
        s3_error(
            StatusCode::METHOD_NOT_ALLOWED,
            "MethodNotAllowed",
            "Unsupported metadata configuration operation",
        )
    };
    if config.get("directory_zone").is_some()
        || (resource && method == Method::PUT)
        || (!resource && method != Method::PUT)
    {
        return Err(wrong_method());
    }
    if current.is_null() && (method == Method::GET || method == Method::PUT) {
        return Err(s3_error(
            StatusCode::NOT_FOUND,
            "NoSuchConfiguration",
            "No metadata configuration exists",
        ));
    }
    let destination = &current["DestinationResult"];
    if (legacy && method != Method::POST && destination["TableBucketType"] == "aws")
        || (!resource && destination["TableBucketType"] == "customer")
    {
        return Err(wrong_method());
    }
    match *method {
        Method::GET if legacy => {
            let journal = &current["JournalTableConfigurationResult"];
            let dest = json!({"TableName":journal["TableName"],"TableArn":journal["TableArn"],"TableBucketArn":destination["TableBucketArn"],"TableNamespace":destination["TableNamespace"]});
            let mut output = json!({"MetadataTableConfigurationResult":{"S3TablesDestinationResult":dest},"Status":journal["TableStatus"]});
            if let Some(error) = journal.get("Error") {
                output["Error"] = error.clone();
            }
            return Ok(xml_response(
                StatusCode::OK,
                "GetBucketMetadataTableConfigurationResult",
                &fields(&output),
            ));
        }
        Method::GET => {
            return Ok(xml_response(
                StatusCode::OK,
                "GetBucketMetadataConfigurationResult",
                &fields(&json!({"MetadataConfigurationResult":current})),
            ));
        }
        _ => {}
    }
    let mut changed = config.clone();
    let result = &mut changed["metadataConfiguration"];
    let status = match *method {
        Method::DELETE => {
            changed
                .as_object_mut()
                .unwrap()
                .remove("metadataConfiguration");
            StatusCode::NO_CONTENT
        }
        Method::POST => {
            if !current.is_null() {
                return Err(s3_error(
                    StatusCode::CONFLICT,
                    "Conflict",
                    "A metadata configuration already exists",
                ));
            }
            let doc = xml(body)?;
            let root = doc.root_element();
            if !root.has_tag_name(if legacy {
                "MetadataTableConfiguration"
            } else {
                "MetadataConfiguration"
            }) {
                return Err(invalid("Invalid metadata configuration root"));
            }
            *result = create(ctx, region, bucket, legacy, root)?;
            StatusCode::OK
        }
        Method::PUT if !resource => {
            let doc = xml(body)?;
            let root = doc.root_element();
            let kind = operation
                .trim_start_matches("metadata")
                .trim_end_matches("Table");
            if root.tag_name().name() != format!("{kind}TableConfiguration") {
                return Err(invalid("Invalid table update root"));
            }
            if kind == "Journal" {
                elements(root, &["RecordExpiration"], &[])?;
                result["JournalTableConfigurationResult"]["RecordExpiration"] = expiration(root)?;
            } else {
                optional_table(region, result, kind, root)?;
            }
            StatusCode::OK
        }
        _ => return Err(wrong_method()),
    };
    if method != Method::DELETE {
        register(db, current, &mut changed["metadataConfiguration"])?;
    }
    db.execute(
        "UPDATE s3_buckets SET configuration=?2 WHERE name=?1",
        params![bucket, changed.to_string()],
    )?;
    response(status, &[], vec![])
}

// S3 retains tables independently of the source configuration and bucket.
fn register(db: &Connection, previous: &Value, result: &mut Value) -> Result<(), Error> {
    let destination = &result["DestinationResult"];
    let arn = destination["TableBucketArn"].as_str().unwrap().to_owned();
    let namespace = destination["TableNamespace"].as_str().unwrap().to_owned();
    let legacy = destination["TableBucketType"] == "customer";
    for kind in ["Journal", "Inventory", "Annotation"] {
        let key = format!("{kind}TableConfigurationResult");
        let Some(table) = result.get_mut(&key) else {
            continue;
        };
        let Some(id) = table["TableArn"].as_str() else {
            continue;
        };
        if previous[&key]["TableArn"] == id {
            continue;
        }
        let name = table["TableName"].as_str().unwrap();
        let inserted = db.execute(
            "INSERT INTO s3_metadata_tables(destination,namespace,name,arn)
             VALUES(?1,?2,?3,?4) ON CONFLICT DO NOTHING",
            params![arn, namespace, name, id],
        )?;
        if inserted == 0 {
            let existing:String=db.query_row(
                "SELECT arn FROM s3_metadata_tables WHERE destination=?1 AND namespace=?2 AND name=?3",
                params![arn,namespace,name],
                |row|row.get(0),
            )?;
            table["TableArn"] = json!(existing);
            table["TableStatus"] = json!("FAILED");
            let code = if legacy {
                "TableAlreadyExists".to_owned()
            } else {
                format!("{kind}TableAlreadyExists")
            };
            table["Error"] =
                json!({"ErrorCode":code,"ErrorMessage":"A retained metadata table already exists"});
        }
    }
    Ok(())
}

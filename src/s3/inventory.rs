//! Durable bucket inventory configurations and local report schedules.
use super::*;
use roxmltree::Node;
pub mod report;

fn fields(node: Node<'_, '_>, allowed: &[&str]) -> Result<(), Error> {
    let mut seen = BTreeSet::new();
    for child in node.children().filter(Node::is_element) {
        let name = child.tag_name().name();
        if !allowed.contains(&name) || !seen.insert(name) {
            return Err(invalid("Unknown or repeated inventory field"));
        }
    }
    if node
        .children()
        .any(|child| child.is_text() && !child.text().unwrap_or_default().trim().is_empty())
    {
        return Err(invalid("Inventory containers cannot contain text"));
    }
    Ok(())
}
fn child<'a, 'b>(node: Node<'a, 'b>, name: &str) -> Result<Node<'a, 'b>, Error> {
    node.children()
        .find(|child| child.has_tag_name(name))
        .ok_or_else(|| invalid(&format!("Missing inventory {name}")))
}
fn value<'a, 'b>(node: Node<'a, 'b>, name: &str) -> Result<&'a str, Error> {
    let node = child(node, name)?;
    if node.children().any(|node| node.is_element()) {
        return Err(invalid("Inventory values must be text"));
    }
    Ok(node.text().unwrap_or_default())
}
fn parse(ctx: &Context, body: &[u8], id: &str) -> Result<Value, Error> {
    let xml = xml(body)?;
    let root = xml.root_element();
    if !root.has_tag_name("InventoryConfiguration") || value(root, "Id")? != id {
        return Err(invalid(
            "InventoryConfiguration Id must match the request ID",
        ));
    }
    fields(
        root,
        &[
            "Destination",
            "IsEnabled",
            "Filter",
            "Id",
            "IncludedObjectVersions",
            "OptionalFields",
            "Schedule",
        ],
    )?;
    let enabled = match value(root, "IsEnabled")? {
        "true" => true,
        "false" => false,
        _ => return Err(invalid("Invalid inventory IsEnabled")),
    };
    let versions = value(root, "IncludedObjectVersions")?;
    if !matches!(versions, "All" | "Current") {
        return Err(invalid("Invalid IncludedObjectVersions"));
    }
    let schedule = child(root, "Schedule")?;
    fields(schedule, &["Frequency"])?;
    let frequency = value(schedule, "Frequency")?;
    if !matches!(frequency, "Daily" | "Weekly") {
        return Err(invalid("Invalid inventory Frequency"));
    }
    let destination = child(root, "Destination")?;
    fields(destination, &["S3BucketDestination"])?;
    let destination = child(destination, "S3BucketDestination")?;
    fields(
        destination,
        &["AccountId", "Bucket", "Format", "Prefix", "Encryption"],
    )?;
    let bucket = value(destination, "Bucket")?;
    let prefix = format!("arn:{}:s3:::", ctx.partition());
    let name = bucket
        .strip_prefix(&prefix)
        .filter(|name| !name.is_empty() && !name.contains(['/', ':']))
        .ok_or_else(|| invalid("Inventory destination must be a bucket ARN"))?;
    if name.len() > 255 {
        return Err(invalid("Invalid destination bucket ARN"));
    }
    let format = value(destination, "Format")?;
    if !matches!(format, "CSV" | "ORC" | "Parquet") {
        return Err(invalid("Invalid inventory Format"));
    }
    if format != "CSV" {
        return Err(Error::unsupported(
            "Native inventory reports support CSV only",
        ));
    }
    let mut target = json!({"Bucket":bucket,"Format":format});
    if child(destination, "AccountId").is_ok() {
        let account = value(destination, "AccountId")?;
        if account.len() != 12 || !account.bytes().all(|byte| byte.is_ascii_digit()) {
            return Err(invalid("Invalid inventory AccountId"));
        }
        if account != ctx.account {
            return Err(Error::unsupported("Cross-account inventory destinations"));
        }
        target["AccountId"] = json!(account);
    }
    if child(destination, "Prefix").is_ok() {
        let prefix = value(destination, "Prefix")?;
        if prefix.len() > 1024 {
            return Err(invalid("Inventory destination prefix exceeds 1024 bytes"));
        }
        target["Prefix"] = json!(prefix);
    }
    if let Ok(encryption) = child(destination, "Encryption") {
        fields(encryption, &["SSE-S3", "SSE-KMS"])?;
        if encryption.children().filter(Node::is_element).count() != 1 {
            return Err(invalid(
                "Inventory Encryption requires exactly one algorithm",
            ));
        }
        if child(encryption, "SSE-KMS").is_ok() {
            return Err(Error::unsupported("Inventory SSE-KMS report encryption"));
        }
        fields(child(encryption, "SSE-S3")?, &[])?;
        target["Encryption"] = json!({"SSES3":{}});
    }
    let mut result = json!({"Id":id,"IsEnabled":enabled,"IncludedObjectVersions":versions,
        "Destination":{"S3BucketDestination":target},"Schedule":{"Frequency":frequency}});
    if let Ok(filter) = child(root, "Filter") {
        fields(filter, &["Prefix"])?;
        let prefix = value(filter, "Prefix")?;
        if prefix.len() > 1024 {
            return Err(invalid("Inventory filter prefix exceeds 1024 bytes"));
        }
        result["Filter"] = json!({"Prefix":prefix});
    }
    if let Ok(optional) = child(root, "OptionalFields") {
        if optional
            .children()
            .any(|child| child.is_text() && !child.text().unwrap_or_default().trim().is_empty())
        {
            return Err(invalid("Inventory OptionalFields cannot contain text"));
        }
        let mut values = Vec::new();
        for field in optional.children().filter(Node::is_element) {
            if !field.has_tag_name("Field") || field.children().any(|child| child.is_element()) {
                return Err(invalid("Invalid inventory OptionalFields"));
            }
            let field = field.text().unwrap_or_default();
            if !matches!(
                field,
                "Size"
                    | "LastModifiedDate"
                    | "StorageClass"
                    | "ETag"
                    | "IsMultipartUploaded"
                    | "ReplicationStatus"
                    | "EncryptionStatus"
                    | "ObjectLockRetainUntilDate"
                    | "ObjectLockMode"
                    | "ObjectLockLegalHoldStatus"
                    | "ObjectLockEventHoldStatus"
                    | "ObjectLockEventHoldDuration"
                    | "IntelligentTieringAccessTier"
                    | "BucketKeyStatus"
                    | "ChecksumAlgorithm"
                    | "ObjectAccessControlList"
                    | "ObjectOwner"
                    | "LifecycleExpirationDate"
                    | "IntelligentTieringReferenceDate"
            ) {
                return Err(invalid("Invalid inventory optional field"));
            }
            if !matches!(
                field,
                "Size"
                    | "LastModifiedDate"
                    | "StorageClass"
                    | "ETag"
                    | "IsMultipartUploaded"
                    | "EncryptionStatus"
            ) {
                return Err(Error::unsupported("Inventory optional field"));
            }
            if values.iter().any(|value| *value == field) {
                return Err(invalid("Duplicate inventory optional field"));
            }
            values.push(field);
        }
        result["OptionalFields"] = json!(values);
    }
    Ok(result)
}
fn render(config: &Value) -> String {
    let target = &config["Destination"]["S3BucketDestination"];
    let mut destination = String::new();
    for name in ["AccountId", "Bucket", "Format", "Prefix"] {
        if let Some(value) = target[name].as_str() {
            destination.push_str(&field(name, value));
        }
    }
    if target.get("Encryption").is_some() {
        destination.push_str("<Encryption><SSE-S3/></Encryption>");
    }
    let mut result = format!(
        "<Destination><S3BucketDestination>{destination}</S3BucketDestination></Destination>{}{}{}<Schedule>{}</Schedule>",
        field(
            "IsEnabled",
            if config["IsEnabled"] == true {
                "true"
            } else {
                "false"
            }
        ),
        field("Id", config["Id"].as_str().unwrap()),
        field(
            "IncludedObjectVersions",
            config["IncludedObjectVersions"].as_str().unwrap()
        ),
        field(
            "Frequency",
            config["Schedule"]["Frequency"].as_str().unwrap()
        )
    );
    if let Some(prefix) = config["Filter"]["Prefix"].as_str() {
        result.push_str(&format!("<Filter>{}</Filter>", field("Prefix", prefix)));
    }
    if let Some(fields) = config["OptionalFields"].as_array() {
        result.push_str("<OptionalFields>");
        for value in fields {
            result.push_str(&field("Field", value.as_str().unwrap()));
        }
        result.push_str("</OptionalFields>");
    }
    result
}

pub(super) fn configuration(
    db: &Connection,
    ctx: &Context,
    method: &Method,
    bucket: &str,
    query: &BTreeMap<String, String>,
    config: &Value,
    body: &[u8],
) -> Result<Response, Error> {
    if method == Method::GET && !query.contains_key("id") {
        let marker = if let Some(token) = query.get("continuation-token") {
            let decoded: Value = serde_json::from_slice(
                &URL_SAFE_NO_PAD
                    .decode(token)
                    .map_err(|_| invalid("Invalid inventory continuation token"))?,
            )
            .map_err(|_| invalid("Invalid inventory continuation token"))?;
            if decoded["bucket"] != bucket || decoded["identity"] != config["identity"] {
                return Err(invalid("Inventory token belongs to another bucket"));
            }
            decoded["after"]
                .as_str()
                .ok_or_else(|| invalid("Invalid inventory continuation token"))?
                .to_owned()
        } else {
            String::new()
        };
        let mut statement = db.prepare(
            "SELECT id,document FROM s3_inventory WHERE bucket=?1 AND id>?2 ORDER BY id LIMIT 101",
        )?;
        let rows = statement
            .query_map(params![bucket, marker], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        let more = rows.len() > 100;
        let mut output = field("IsTruncated", if more { "true" } else { "false" });
        if let Some(token) = query.get("continuation-token") {
            output.push_str(&field("ContinuationToken", token));
        }
        for (_, raw) in rows.iter().take(100) {
            output.push_str(&format!(
                "<InventoryConfiguration>{}</InventoryConfiguration>",
                render(&serde_json::from_str::<Value>(raw)?)
            ));
        }
        if more {
            output.push_str(&field(
                "NextContinuationToken",
                &URL_SAFE_NO_PAD.encode(serde_json::to_vec(
                    &json!({"bucket":bucket,"identity":config["identity"],"after":rows[99].0}),
                )?),
            ));
        }
        return Ok(xml_response(
            StatusCode::OK,
            "ListInventoryConfigurationsResult",
            &output,
        ));
    }
    let id = query
        .get("id")
        .filter(|id| {
            !id.is_empty()
                && id.len() <= 64
                && id
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || b".-_".contains(&byte))
        })
        .ok_or_else(|| {
            invalid("Inventory Id requires 1 to 64 letters, numbers, dots, hyphens or underscores")
        })?;
    if query.contains_key("continuation-token") {
        return Err(invalid(
            "ContinuationToken requires a configuration listing",
        ));
    }
    if method == Method::GET {
        let raw: String = db
            .query_row(
                "SELECT document FROM s3_inventory WHERE bucket=?1 AND id=?2",
                params![bucket, id],
                |row| row.get(0),
            )
            .optional()?
            .ok_or_else(|| {
                s3_error(
                    StatusCode::NOT_FOUND,
                    "NoSuchConfiguration",
                    "Inventory configuration does not exist",
                )
            })?;
        return Ok(xml_response(
            StatusCode::OK,
            "InventoryConfiguration",
            &render(&serde_json::from_str::<Value>(&raw)?),
        ));
    }
    if method == Method::PUT {
        let document = parse(ctx, body, id)?;
        let previous: Option<String> = db
            .query_row(
                "SELECT document FROM s3_inventory WHERE bucket=?1 AND id=?2",
                params![bucket, id],
                |row| row.get(0),
            )
            .optional()?;
        if previous
            .map(|raw| serde_json::from_str::<Value>(&raw))
            .transpose()?
            .as_ref()
            == Some(&document)
        {
            return response(StatusCode::OK, &[], Vec::new());
        }
        let count: i64 = db.query_row(
            "SELECT count(*) FROM s3_inventory WHERE bucket=?1 AND id!=?2",
            params![bucket, id],
            |row| row.get(0),
        )?;
        if count >= 1000 {
            return Err(s3_error(
                StatusCode::BAD_REQUEST,
                "TooManyConfigurations",
                "A bucket supports at most 1000 inventory configurations",
            ));
        }
        db.execute(
            "DELETE FROM s3_inventory_reports WHERE bucket=?1 AND configuration_id=?2",
            params![bucket, id],
        )?;
        db.execute("INSERT INTO s3_inventory(bucket,id,document,next_run) VALUES(?1,?2,?3,?4) ON CONFLICT(bucket,id) DO UPDATE SET document=excluded.document,next_run=excluded.next_run,last_run=NULL,last_error=NULL",params![bucket,id,document.to_string(),if document["IsEnabled"]==true {now()}else{i64::MAX}])?;
        return response(StatusCode::OK, &[], Vec::new());
    }
    if method == Method::DELETE {
        db.execute(
            "DELETE FROM s3_inventory WHERE bucket=?1 AND id=?2",
            params![bucket, id],
        )?;
        return response(StatusCode::NO_CONTENT, &[], Vec::new());
    }
    Err(Error::unsupported("S3 inventory configuration method"))
}

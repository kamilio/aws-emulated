//! Stored document content and version metadata.
use super::*;
use sha2::{Digest, Sha256};

fn load(db: &Connection, ctx: &Context, name: &str) -> Result<Value, Error> {
    let value: Option<String> = db
        .query_row(
            "SELECT document FROM ssm_documents WHERE account=?1 AND region=?2 AND name=?3",
            params![ctx.account, ctx.region, name],
            |r| r.get(0),
        )
        .optional()?;
    value
        .map(|v| serde_json::from_str(&v).map_err(Error::from))
        .transpose()?
        .ok_or_else(|| Error::new("InvalidDocument", "Document does not exist"))
}
fn save(db: &Connection, ctx: &Context, name: &str, doc: &Value) -> Result<(), Error> {
    db.execute("INSERT INTO ssm_documents VALUES(?1,?2,?3,?4) ON CONFLICT(account,region,name) DO UPDATE SET document=excluded.document",
        params![ctx.account,ctx.region,name,doc.to_string()])?;
    Ok(())
}
fn select<'a>(doc: &'a Value, input: &Value) -> Result<&'a Value, Error> {
    let version = match input["DocumentVersion"].as_str().unwrap_or("$DEFAULT") {
        "$DEFAULT" => doc["DefaultVersion"].as_str().expect("default"),
        "$LATEST" => doc["LatestVersion"].as_str().expect("latest"),
        value => value,
    };
    doc["Versions"]
        .as_array()
        .expect("versions")
        .iter()
        .find(|v| {
            if let Some(name) = input.get("VersionName") {
                v.get("VersionName") == Some(name)
                    && (input.get("DocumentVersion").is_none() || v["DocumentVersion"] == version)
            } else {
                v["DocumentVersion"] == version
            }
        })
        .ok_or_else(|| Error::new("InvalidDocumentVersion", "Document version does not exist"))
}
fn description(doc: &Value, version: &Value) -> Value {
    let mut result = version.clone();
    result.as_object_mut().expect("version").remove("Content");
    if let Some(reviews) = result.as_object_mut().unwrap().remove("Reviews") {
        result["ReviewInformation"]=json!(reviews.as_array().unwrap().iter().map(|r|
            json!({"ReviewedTime":r["UpdatedTime"],"Status":r["ReviewStatus"],"Reviewer":r["Reviewer"]})).collect::<Vec<_>>());
        for (key, status) in [
            ("ApprovedVersion", "APPROVED"),
            ("PendingReviewVersion", "PENDING"),
        ] {
            if let Some(v) = doc["Versions"]
                .as_array()
                .unwrap()
                .iter()
                .rev()
                .find(|v| v["ReviewStatus"] == status)
            {
                result[key] = v["DocumentVersion"].clone();
            }
        }
    }
    result["DefaultVersion"] = doc["DefaultVersion"].clone();
    result["LatestVersion"] = doc["LatestVersion"].clone();
    result
}
fn page(
    ctx: &Context,
    action: &str,
    input: &Value,
    values: Vec<Value>,
    key: &str,
) -> Result<Value, Error> {
    let mut result = super::page(ctx, action, input, values, 50)?;
    result[key] = result
        .as_object_mut()
        .expect("page")
        .remove("Parameters")
        .expect("values");
    Ok(result)
}
pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if input.get("Attachments").is_some() || input.get("Requires").is_some() {
        return Err(Error::unsupported("Document attachments and dependencies"));
    }
    if action == "ListDocuments" {
        let mut filters = Vec::new();
        for field in ["Filters", "DocumentFilterList"] {
            let Some(rows) = input.get(field) else {
                continue;
            };
            for row in rows
                .as_array()
                .ok_or_else(|| invalid("Invalid document filters"))?
            {
                let (key, values) = if field == "DocumentFilterList" {
                    required(row, "value")?;
                    (required(row, "key")?, std::slice::from_ref(&row["value"]))
                } else {
                    let values = row["Values"]
                        .as_array()
                        .filter(|a| !a.is_empty() && a.iter().all(Value::is_string))
                        .ok_or_else(|| invalid("Invalid filter values"))?;
                    (required(row, "Key")?, values.as_slice())
                };
                if !matches!(key, "Name" | "Owner" | "DocumentType" | "PlatformTypes") {
                    return Err(Error::new(
                        "InvalidFilterKey",
                        "Unsupported document filter",
                    ));
                }
                filters.push((key, values));
            }
        }
        let mut statement = db.prepare(
            "SELECT document FROM ssm_documents WHERE account=?1 AND region=?2 ORDER BY name",
        )?;
        let rows = statement
            .query_map(params![ctx.account, ctx.region], |r| r.get::<_, String>(0))?
            .collect::<Result<Vec<_>, _>>()?;
        let mut values = Vec::new();
        for row in rows {
            let doc: Value = serde_json::from_str(&row)?;
            let version = select(&doc, &json!({}))?;
            if !filters.iter().all(|&(key, expected)| {
                expected.iter().any(|v| match key {
                    "Name" => version["Name"]
                        .as_str()
                        .unwrap_or("")
                        .starts_with(v.as_str().unwrap_or("")),
                    "Owner" => v == "Self" || v == "self" || v == &version["Owner"],
                    "PlatformTypes" => version["PlatformTypes"]
                        .as_array()
                        .is_some_and(|a| a.contains(v)),
                    _ => v == &version[key],
                })
            }) {
                continue;
            }
            let mut value = version.clone();
            value.as_object_mut().expect("version").retain(|k, _| {
                matches!(
                    k.as_str(),
                    "Name"
                        | "CreatedDate"
                        | "DisplayName"
                        | "Owner"
                        | "VersionName"
                        | "PlatformTypes"
                        | "DocumentVersion"
                        | "DocumentType"
                        | "SchemaVersion"
                        | "DocumentFormat"
                        | "TargetType"
                        | "Tags"
                )
            });
            values.push(value);
        }
        return page(ctx, action, input, values, "DocumentIdentifiers");
    }
    let name = required(input, "Name")?;
    let mut doc = if action == "CreateDocument" {
        if name.len() < 3
            || name.len() > 128
            || !name
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || b"_.-".contains(&c))
        {
            return Err(invalid("Invalid document name"));
        }
        match load(db, ctx, name) {
            Ok(_) => {
                return Err(Error::new(
                    "DocumentAlreadyExists",
                    "Document already exists",
                ));
            }
            Err(e) if e.code == "InvalidDocument" => {}
            Err(e) => return Err(e),
        }
        json!({"Versions":[],"DefaultVersion":"1","LatestVersion":"0"})
    } else {
        load(db, ctx, name)?
    };
    match action {
        "CreateDocument" | "UpdateDocument" => {
            let content = required(input, "Content")?;
            if content.len() > 65536 {
                return Err(Error::new(
                    "MaxDocumentSizeExceeded",
                    "Document exceeds 64 KiB",
                ));
            }
            let format = input["DocumentFormat"].as_str().unwrap_or("JSON");
            let parsed = parse(content, format)?;
            let versions = doc["Versions"].as_array().expect("versions");
            if action == "UpdateDocument" {
                // VersionName labels the new version, not the update source.
                if let Some(base) = input.get("DocumentVersion")
                    && base != "$LATEST"
                    && base != &doc["LatestVersion"]
                {
                    return Err(Error::new(
                        "InvalidDocumentVersion",
                        "Updates require the latest version",
                    ));
                }
                if versions
                    .iter()
                    .any(|v| v["Content"] == content && v["DocumentFormat"] == format)
                {
                    return Err(Error::new(
                        "DuplicateDocumentContent",
                        "Content already exists",
                    ));
                }
            }
            if let Some(name) = input.get("VersionName") {
                required(input, "VersionName")?;
                if versions.iter().any(|v| v.get("VersionName") == Some(name)) {
                    return Err(Error::new(
                        "DuplicateDocumentVersionName",
                        "Version name already exists",
                    ));
                }
            }
            let number = doc["LatestVersion"]
                .as_str()
                .expect("latest")
                .parse::<u64>()
                .expect("number")
                + 1;
            let mut version = if let Some(previous) = versions.last() {
                previous.clone()
            } else {
                let tags = input
                    .get("Tags")
                    .map(parse_tags)
                    .transpose()?
                    .unwrap_or_default();
                json!({"Name":name,"Owner":ctx.account,"DocumentType":input["DocumentType"].as_str().unwrap_or("Command"),"Tags":tag_values(tags),"PlatformTypes":["Windows","Linux","MacOS"]})
            };
            version
                .as_object_mut()
                .expect("version")
                .remove("VersionName");
            for key in ["DisplayName", "VersionName", "TargetType"] {
                if let Some(value) = input.get(key) {
                    version[key] = value.clone();
                }
            }
            version["DocumentVersion"] = json!(number.to_string());
            version["Content"] = json!(content);
            version["HashType"] = json!("Sha256");
            version["Hash"] = json!(format!("{:x}", Sha256::digest(content.as_bytes())));
            version["Parameters"] = parameters(&parsed);
            if version["DocumentType"] == "Automation.ChangeTemplate" {
                version["ReviewStatus"] = json!("NOT_REVIEWED");
                version["Author"] = json!(ctx.account);
                version["Reviews"] = json!([]);
            }
            version["DocumentFormat"] = json!(format);
            version["CreatedDate"] = json!(
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .expect("clock")
                    .as_secs_f64()
            );
            version["Status"] = json!("Active");
            for (source, target) in [
                ("description", "Description"),
                ("schemaVersion", "SchemaVersion"),
            ] {
                version.as_object_mut().expect("version").remove(target);
                if let Some(v) = parsed.get(source) {
                    version[target] = v.clone();
                }
            }
            doc["LatestVersion"] = json!(number.to_string());
            doc["Versions"]
                .as_array_mut()
                .expect("versions")
                .push(version.clone());
            save(db, ctx, name, &doc)?;
            Ok(json!({"DocumentDescription":description(&doc,&version)}))
        }
        "ListDocumentMetadataHistory" | "UpdateDocumentMetadata" => {
            let selected = select(&doc, input)?;
            if selected["DocumentType"] != "Automation.ChangeTemplate" {
                return Err(Error::new(
                    "InvalidDocumentOperation",
                    "Reviews require a change template",
                ));
            }
            if action == "ListDocumentMetadataHistory" {
                if required(input, "Metadata")? != "DocumentReviews" {
                    return Err(invalid("Unknown document metadata"));
                }
                let mut result = page(
                    ctx,
                    action,
                    input,
                    selected["Reviews"].as_array().cloned().unwrap_or_default(),
                    "ReviewerResponse",
                )?;
                let records = result
                    .as_object_mut()
                    .unwrap()
                    .remove("ReviewerResponse")
                    .unwrap();
                result["Metadata"] = json!({"ReviewerResponse":records});
                result["Name"] = json!(name);
                result["DocumentVersion"] = selected["DocumentVersion"].clone();
                result["Author"] = selected["Author"].clone();
                return Ok(result);
            }
            let number = selected["DocumentVersion"].clone();
            let version = doc["Versions"]
                .as_array_mut()
                .unwrap()
                .iter_mut()
                .find(|v| v["DocumentVersion"] == number)
                .unwrap();
            review(ctx, version, &input["DocumentReviews"])?;
            save(db, ctx, name, &doc)?;
            Ok(json!({}))
        }
        "DescribeDocument" => Ok(json!({"Document":description(&doc,select(&doc,input)?)})),
        "GetDocument" => {
            let mut version = select(&doc, input)?.clone();
            let original = required(&version, "DocumentFormat")?;
            let requested = input["DocumentFormat"]
                .as_str()
                .unwrap_or(if original == "Text" { "Text" } else { "JSON" });
            if original != requested {
                if original == "Text" || requested == "Text" {
                    return Err(Error::unsupported("Plain text document conversion"));
                }
                let parsed = parse(required(&version, "Content")?, original)?;
                let rendered = match requested {
                    "JSON" => serde_json::to_string(&parsed)?,
                    "YAML" => serde_yaml_ng::to_string(&parsed)
                        .map_err(|_| invalid("Cannot render YAML"))?,
                    _ => return Err(invalid("Unknown document format")),
                };
                version["Content"] = json!(rendered);
                version["DocumentFormat"] = json!(requested);
            }
            version.as_object_mut().expect("version").retain(|k, _| {
                matches!(
                    k.as_str(),
                    "Name"
                        | "CreatedDate"
                        | "DisplayName"
                        | "VersionName"
                        | "DocumentVersion"
                        | "Status"
                        | "Content"
                        | "DocumentType"
                        | "DocumentFormat"
                )
            });
            Ok(version)
        }
        "UpdateDocumentDefaultVersion" => {
            required(input, "DocumentVersion")?;
            let version = select(&doc, input)?.clone();
            doc["DefaultVersion"] = version["DocumentVersion"].clone();
            save(db, ctx, name, &doc)?;
            let mut result = json!({"Name":name,"DefaultVersion":doc["DefaultVersion"]});
            if let Some(v) = version.get("VersionName") {
                result["DefaultVersionName"] = v.clone();
            }
            Ok(json!({"Description":result}))
        }
        "ListDocumentVersions" => {
            let values = doc["Versions"]
                .as_array()
                .expect("versions")
                .iter()
                .map(|v| {
                    let mut value = v.clone();
                    value.as_object_mut().expect("version").retain(|k, _| {
                        matches!(
                            k.as_str(),
                            "Name"
                                | "DisplayName"
                                | "DocumentVersion"
                                | "VersionName"
                                | "CreatedDate"
                                | "DocumentFormat"
                                | "Status"
                                | "ReviewStatus"
                        )
                    });
                    value["IsDefaultVersion"] =
                        json!(v["DocumentVersion"] == doc["DefaultVersion"]);
                    value
                })
                .collect();
            page(ctx, action, input, values, "DocumentVersions")
        }
        "DeleteDocument" => {
            let version = if input.get("DocumentVersion").is_some() || input.get("VersionName").is_some() {
                select(&doc, input)?["DocumentVersion"].as_str()
            } else { None };
            let attached: bool = db.query_row(
                "SELECT EXISTS(SELECT 1 FROM ssm_associations a WHERE account=?1 AND region=?2
                 AND version=(SELECT max(version) FROM ssm_associations WHERE account=?1 AND region=?2 AND id=a.id)
                 AND json_extract(document,'$.Name')=?3 AND (?4 IS NULL OR json_extract(document,'$.DocumentVersion')=?4))",
                params![ctx.account,ctx.region,name,version], |r|r.get(0),
            )?;
            if attached {
                return Err(Error::new("AssociatedInstances","Delete the document association first"));
            }
            if input.get("DocumentVersion").is_some() || input.get("VersionName").is_some() {
                let version = select(&doc, input)?["DocumentVersion"].clone();
                if version == doc["DefaultVersion"] {
                    return Err(Error::new(
                        "InvalidDocumentOperation",
                        "Cannot delete the default version",
                    ));
                }
                doc["Versions"]
                    .as_array_mut()
                    .expect("versions")
                    .retain(|v| v["DocumentVersion"] != version);
                doc["LatestVersion"] = doc["Versions"]
                    .as_array()
                    .expect("versions")
                    .last()
                    .expect("default remains")["DocumentVersion"]
                    .clone();
                save(db, ctx, name, &doc)?;
            } else {
                db.execute(
                    "DELETE FROM ssm_documents WHERE account=?1 AND region=?2 AND name=?3",
                    params![ctx.account, ctx.region, name],
                )?;
            }
            Ok(json!({}))
        }
        _ => Err(Error::unsupported(action)),
    }
}

fn parse(content: &str, format: &str) -> Result<Value, Error> {
    let bad = || Error::new("InvalidDocumentContent", "Invalid document content");
    let doc = match format {
        "Text" => json!({}),
        "JSON" => serde_json::from_str(content).map_err(|_| bad())?,
        "YAML" => serde_yaml_ng::from_str(content).map_err(|_| bad())?,
        _ => return Err(invalid("Invalid DocumentFormat")),
    };
    Ok(doc)
}

fn parameters(doc: &Value) -> Value {
    let mut params = vec![];
    if let Some(fields) = doc["parameters"].as_object() {
        for (name, field) in fields {
            let mut value = json!({"Name":name,"Type":field["type"]});
            if let Some(description) = field.get("description") {
                value["Description"] = description.clone();
            }
            if let Some(default) = field.get("default") {
                value["DefaultValue"] = if default.is_string() {
                    default.clone()
                } else {
                    json!(default.to_string())
                };
            }
            params.push(value);
        }
    }
    Value::Array(params)
}

pub(super) fn tags(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let name = required(input, "ResourceId")?;
    let mut doc = load(db, ctx, name)?;
    let mut tags = parse_tags(&doc["Versions"][0]["Tags"])?;
    match action {
        "ListTagsForResource" => return Ok(json!({"TagList":tag_values(tags)})),
        "AddTagsToResource" => tags.extend(parse_tags(&input["Tags"])?),
        "RemoveTagsFromResource" => {
            for key in names(input, "TagKeys", 50)? {
                tags.remove(&key);
            }
        }
        _ => unreachable!(),
    }
    if tags.len() > 50 {
        return Err(Error::new("TooManyTagsError", "At most 50 document tags"));
    }
    let tags = tag_values(tags);
    for version in doc["Versions"].as_array_mut().unwrap() {
        version["Tags"] = tags.clone();
    }
    save(db, ctx, name, &doc)?;
    Ok(json!({}))
}

fn review(ctx: &Context, version: &mut Value, input: &Value) -> Result<(), Error> {
    let action = required(input, "Action")?;
    let current = version["ReviewStatus"].as_str().unwrap_or("NOT_REVIEWED");
    let status = match (current, action) {
        ("NOT_REVIEWED" | "REJECTED", "SendForReview") | ("PENDING", "UpdateReview") => "PENDING",
        ("PENDING", "Approve") => "APPROVED",
        ("PENDING", "Reject") => "REJECTED",
        _ => {
            return Err(Error::new(
                "InvalidDocumentOperation",
                "Invalid review transition",
            ));
        }
    };
    let comments = input.get("Comment").cloned().unwrap_or(json!([]));
    for comment in comments
        .as_array()
        .filter(|v| v.len() <= 1)
        .ok_or_else(|| invalid("At most one comment"))?
    {
        let text = required(comment, "Content")?;
        if text.trim().is_empty()
            || text.chars().count() > 1024
            || comment.get("Type").is_some_and(|t| t != "Comment")
        {
            return Err(invalid("Invalid review comment"));
        }
    }
    let now = chrono::Utc::now().timestamp_millis() as f64 / 1000.;
    version["ReviewStatus"] = json!(status);
    version.as_object_mut().unwrap().entry("Reviews").or_insert_with(||json!([])).as_array_mut().unwrap().push(json!({"Reviewer":ctx.account,"ReviewStatus":status,"CreateTime":now,"UpdatedTime":now,"Comment":comments}));
    Ok(())
}

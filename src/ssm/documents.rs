//! Stored document content and version metadata; documents are never executed.
use super::*;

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
            let parsed = match format {
                "Text" => json!({}),
                "JSON" => serde_json::from_str::<Value>(content)
                    .map_err(|_| Error::new("InvalidDocumentContent", "Invalid JSON content"))?,
                _ => {
                    return Err(Error::unsupported(
                        "Document format; supported formats are JSON and Text",
                    ));
                }
            };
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
        "DescribeDocument" => Ok(json!({"Document":description(&doc,select(&doc,input)?)})),
        "GetDocument" => {
            let mut version = select(&doc, input)?.clone();
            if input
                .get("DocumentFormat")
                .is_some_and(|f| f != &version["DocumentFormat"])
            {
                return Err(Error::unsupported("Document format conversion"));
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

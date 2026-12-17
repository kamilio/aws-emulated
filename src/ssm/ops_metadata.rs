use super::*;

fn bad(message: impl Into<String>) -> Error {
    Error::new("OpsMetadataInvalidArgumentException", message)
}
fn string<'a>(value: &'a Value, maximum: usize) -> Result<&'a str, Error> {
    value
        .as_str()
        .filter(|s| !s.trim().is_empty() && s.chars().count() <= maximum)
        .ok_or_else(|| bad("Invalid string length or value"))
}
fn metadata(value: &Value) -> Result<serde_json::Map<String, Value>, Error> {
    let map = value
        .as_object()
        .filter(|m| !m.is_empty() && m.len() <= 5)
        .ok_or_else(|| bad("Metadata must contain one to five keys"))?;
    for (key, value) in map {
        string(&json!(key), 256)?;
        let entry = value
            .as_object()
            .ok_or_else(|| bad("Metadata value must be an object"))?;
        if let Some(value) = entry.get("Value") {
            value
                .as_str()
                .filter(|s| !s.is_empty() && s.chars().count() <= 4096)
                .ok_or_else(|| bad("Invalid metadata value"))?;
        }
    }
    Ok(map.clone())
}
fn load(db: &Connection, ctx: &Context, arn: &str) -> Result<Value, Error> {
    let document: Option<String> = db
        .query_row(
            "SELECT document FROM ssm_ops_metadata WHERE account=?1 AND region=?2 AND arn=?3",
            params![ctx.account, ctx.region, arn],
            |row| row.get(0),
        )
        .optional()?;
    document
        .map(|s| serde_json::from_str(&s).map_err(Error::from))
        .transpose()?
        .ok_or_else(|| Error::new("OpsMetadataNotFoundException", "OpsMetadata does not exist"))
}
fn timestamp() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_secs_f64()
}
fn paginate(
    ctx: &Context,
    action: &str,
    input: &Value,
    values: Vec<Value>,
    maximum: u64,
) -> Result<Value, Error> {
    super::page(ctx, action, input, values, maximum).map_err(|error| {
        if matches!(
            error.code.as_str(),
            "ValidationException" | "InvalidNextToken"
        ) {
            bad(error.message)
        } else {
            error
        }
    })
}
pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if action == "ListOpsMetadata" {
        let filters = input
            .get("Filters")
            .map(|v| {
                v.as_array()
                    .filter(|v| v.len() <= 10)
                    .ok_or_else(|| bad("Invalid Filters"))
            })
            .transpose()?;
        if let Some(filters) = filters {
            for filter in filters {
                if string(&filter["Key"], 128)? != "ResourceId" {
                    return Err(bad("Unsupported filter key"));
                }
                let values = filter["Values"]
                    .as_array()
                    .filter(|v| !v.is_empty() && v.len() <= 10)
                    .ok_or_else(|| bad("Invalid filter values"))?;
                for value in values {
                    string(value, 1024)?;
                }
            }
        }
        let mut statement = db.prepare(
            "SELECT document FROM ssm_ops_metadata WHERE account=?1 AND region=?2 ORDER BY arn",
        )?;
        let rows = statement
            .query_map(params![ctx.account, ctx.region], |r| r.get::<_, String>(0))?
            .collect::<Result<Vec<_>, _>>()?;
        let mut values = Vec::new();
        for row in rows {
            let mut document: Value = serde_json::from_str(&row)?;
            if !filters.into_iter().flatten().all(|f| {
                f["Values"]
                    .as_array()
                    .expect("validated")
                    .contains(&document["ResourceId"])
            }) {
                continue;
            }
            document
                .as_object_mut()
                .expect("document")
                .remove("Metadata");
            document.as_object_mut().expect("document").remove("Tags");
            values.push(document);
        }
        let mut result = paginate(ctx, action, input, values, 50)?;
        result["OpsMetadataList"] = result
            .as_object_mut()
            .expect("page")
            .remove("Parameters")
            .expect("values");
        return Ok(result);
    }
    let mut document;
    let arn;
    if action == "CreateOpsMetadata" {
        let resource = string(&input["ResourceId"], 1024)?;
        let values = input
            .get("Metadata")
            .map(metadata)
            .transpose()?
            .unwrap_or_default();
        let tags = input
            .get("Tags")
            .map(super::parse_tags)
            .transpose()
            .map_err(|e| bad(e.message))?
            .unwrap_or_default();
        if tags.len() > 5 {
            return Err(bad("OpsMetadata supports at most five tags"));
        }
        let exists: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM ssm_ops_metadata WHERE account=?1 AND region=?2 AND json_extract(document,'$.ResourceId')=?3)", params![ctx.account, ctx.region, resource], |r| r.get(0))?;
        if exists {
            return Err(Error::new(
                "OpsMetadataAlreadyExistsException",
                "OpsMetadata already exists for this resource",
            ));
        }
        arn = format!(
            "arn:{}:ssm:{}:{}:opsmetadata/{}",
            ctx.partition(),
            ctx.region,
            ctx.account,
            uuid::Uuid::new_v4()
        );
        document = json!({"ResourceId":resource,"OpsMetadataArn":arn,"Metadata":values,"Tags":tag_values(tags),"CreationDate":timestamp()});
    } else {
        arn = string(&input["OpsMetadataArn"], 1011)?.to_owned();
        if !arn.starts_with("arn:") || !arn.contains(":opsmetadata/") {
            return Err(bad("Invalid OpsMetadataArn"));
        }
        document = load(db, ctx, &arn)?;
        match action {
            "DeleteOpsMetadata" => {
                db.execute(
                    "DELETE FROM ssm_ops_metadata WHERE account=?1 AND region=?2 AND arn=?3",
                    params![ctx.account, ctx.region, arn],
                )?;
                return Ok(json!({}));
            }
            "GetOpsMetadata" => {
                let entries = document["Metadata"]
                    .as_object()
                    .expect("metadata")
                    .iter()
                    .map(|(key, value)| json!({"Key":key,"Value":value}))
                    .collect();
                let mut result = paginate(ctx, action, input, entries, 10)?;
                let entries = result
                    .as_object_mut()
                    .expect("page")
                    .remove("Parameters")
                    .expect("entries");
                let values: serde_json::Map<String, Value> = entries
                    .as_array()
                    .expect("entries")
                    .iter()
                    .map(|e| {
                        (
                            e["Key"].as_str().expect("key").to_owned(),
                            e["Value"].clone(),
                        )
                    })
                    .collect();
                result["ResourceId"] = document["ResourceId"].clone();
                result["Metadata"] = json!(values);
                return Ok(result);
            }
            "UpdateOpsMetadata" => {
                let updates = input
                    .get("MetadataToUpdate")
                    .map(metadata)
                    .transpose()?
                    .unwrap_or_default();
                let deletes = input
                    .get("KeysToDelete")
                    .map(|v| {
                        v.as_array()
                            .filter(|v| !v.is_empty() && v.len() <= 10)
                            .ok_or_else(|| bad("Invalid KeysToDelete"))
                    })
                    .transpose()?;
                let values = document["Metadata"].as_object_mut().expect("metadata");
                for key in deletes.into_iter().flatten() {
                    let key = string(key, 256)?;
                    if updates.contains_key(key) {
                        return Err(bad("Cannot update and delete the same key"));
                    }
                    values.remove(key);
                }
                values.extend(updates);
                if values.len() > 5 {
                    return Err(Error::new(
                        "OpsMetadataKeyLimitExceededException",
                        "Metadata supports at most five keys",
                    ));
                }
            }
            _ => return Err(Error::unsupported(action)),
        }
    }
    document["LastModifiedDate"] = json!(timestamp());
    document["LastModifiedUser"] = ctx
        .identity
        .as_ref()
        .map(|i| i["Arn"].clone())
        .unwrap_or_else(|| json!(format!("arn:{}:iam::{}:root", ctx.partition(), ctx.account)));
    db.execute("INSERT INTO ssm_ops_metadata VALUES(?1,?2,?3,?4) ON CONFLICT(account,region,arn) DO UPDATE SET document=excluded.document", params![ctx.account,ctx.region,arn,document.to_string()])?;
    Ok(json!({"OpsMetadataArn":arn}))
}

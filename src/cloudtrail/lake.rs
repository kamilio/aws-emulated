use super::*;
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    match action {
        "CreateEventDataStore" => create(db, ctx, input),
        "ListEventDataStores" => list(db, ctx, input),
        "GetEventDataStore" => Ok(get(db, ctx, required(input, "EventDataStore")?)?.1),
        "UpdateEventDataStore"
        | "DeleteEventDataStore"
        | "RestoreEventDataStore"
        | "StartEventDataStoreIngestion"
        | "StopEventDataStoreIngestion" => {
            let (arn, mut document) = get(db, ctx, required(input, "EventDataStore")?)?;
            let pending = document["Status"] == "PENDING_DELETION";
            match action {
                "UpdateEventDataStore" => {
                    if pending {
                        return Err(Error::new(
                            "InactiveEventDataStoreException",
                            "The event data store is pending deletion",
                        ));
                    }
                    settings(&mut document, input)?;
                    unique_name(db, ctx, document["Name"].as_str().expect("name"), &arn)?;
                    db.execute(
                        "DELETE FROM cloudtrail_store_events WHERE arn=?1 AND time<?2",
                        params![
                            arn,
                            now()
                                - document["RetentionPeriod"].as_f64().expect("retention")
                                    * 86400.0
                        ],
                    )?;
                }
                "DeleteEventDataStore" => {
                    if pending {
                        return Err(Error::new(
                            "InactiveEventDataStoreException",
                            "The event data store is pending deletion",
                        ));
                    }
                    if document["TerminationProtectionEnabled"] == true {
                        return Err(Error::new(
                            "EventDataStoreTerminationProtectedException",
                            "Disable termination protection before deleting the event data store",
                        ));
                    }
                    document["Status"] = json!("PENDING_DELETION");
                    db.execute(
                        "UPDATE cloudtrail_stores SET deleted=?2 WHERE arn=?1",
                        params![arn, now()],
                    )?;
                }
                "RestoreEventDataStore" => {
                    if !pending {
                        return Err(Error::new(
                            "InvalidEventDataStoreStatusException",
                            "Only an event data store pending deletion can be restored",
                        ));
                    }
                    check_limit(db, ctx)?;
                    document["Status"] = json!("STOPPED_INGESTION");
                    db.execute(
                        "UPDATE cloudtrail_stores SET deleted=NULL WHERE arn=?1",
                        [&arn],
                    )?;
                }
                _ => {
                    let start = action == "StartEventDataStoreIngestion";
                    let expected = if start {
                        "STOPPED_INGESTION"
                    } else {
                        "ENABLED"
                    };
                    if document["Status"] != expected {
                        return Err(Error::new(
                            "InvalidEventDataStoreStatusException",
                            format!("The event data store must be {expected}"),
                        ));
                    }
                    document["Status"] = json!(if start {
                        "ENABLED"
                    } else {
                        "STOPPED_INGESTION"
                    });
                }
            }
            document["UpdatedTimestamp"] = json!(now());
            db.execute(
                "UPDATE cloudtrail_stores SET name=?2,document=?3 WHERE arn=?1",
                params![arn, document["Name"].as_str(), document.to_string()],
            )?;
            if matches!(action, "UpdateEventDataStore" | "RestoreEventDataStore") {
                Ok(document)
            } else {
                Ok(json!({}))
            }
        }
        _ => Err(Error::unsupported(&format!("CloudTrail {action}"))),
    }
}

fn boolean(input: &Value, key: &str, default: bool) -> Result<bool, Error> {
    input.get(key).map_or(Ok(default), |value| {
        value
            .as_bool()
            .ok_or_else(|| invalid(format!("{key} must be a boolean")))
    })
}

fn settings(document: &mut Value, input: &Value) -> Result<(), Error> {
    if input.get("KmsKeyId").is_some() {
        return Err(Error::unsupported("CloudTrail Lake KMS encryption"));
    }
    if boolean(input, "OrganizationEnabled", false)? {
        return Err(Error::unsupported(
            "CloudTrail Lake organization event data stores",
        ));
    }
    if let Some(name) = input.get("Name") {
        let name = name
            .as_str()
            .filter(|name| {
                (3..=128).contains(&name.len())
                    && name
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
            })
            .ok_or_else(|| {
                invalid(
                    "Name must contain 3 to 128 letters, digits, periods, underscores or hyphens",
                )
            })?;
        document["Name"] = json!(name);
    }
    for key in [
        "MultiRegionEnabled",
        "OrganizationEnabled",
        "TerminationProtectionEnabled",
    ] {
        if input.get(key).is_some() {
            document[key] = json!(boolean(input, key, false)?);
        }
    }
    if let Some(mode) = input.get("BillingMode") {
        if !matches!(
            mode.as_str(),
            Some("EXTENDABLE_RETENTION_PRICING" | "FIXED_RETENTION_PRICING")
        ) {
            return Err(invalid("Invalid BillingMode"));
        }
        if document["BillingMode"] == "EXTENDABLE_RETENTION_PRICING"
            && mode == "FIXED_RETENTION_PRICING"
        {
            return Err(invalid(
                "Cannot change extendable retention pricing to fixed retention pricing",
            ));
        }
        document["BillingMode"] = mode.clone();
    }
    if document.get("BillingMode").is_none() {
        document["BillingMode"] = json!("EXTENDABLE_RETENTION_PRICING");
    }
    let fixed = document["BillingMode"] == "FIXED_RETENTION_PRICING";
    if let Some(retention) = input.get("RetentionPeriod") {
        document["RetentionPeriod"] = retention.clone();
    } else if document.get("RetentionPeriod").is_none() {
        document["RetentionPeriod"] = json!(if fixed { 2557 } else { 366 });
    }
    if document["RetentionPeriod"]
        .as_u64()
        .is_none_or(|days| !(7..=if fixed { 2557 } else { 3653 }).contains(&days))
    {
        return Err(invalid(
            "RetentionPeriod is outside the range allowed by BillingMode",
        ));
    }
    if let Some(selected) = input.get("AdvancedEventSelectors") {
        let bad = || {
            Error::new(
                "InvalidEventSelectorsException",
                "Specify a single eventCategory per selector",
            )
        };
        selectors::parse(input)
            .map_err(|e| Error::new("InvalidEventSelectorsException", e.message))?;
        for selector in selected
            .as_array()
            .filter(|v| !v.is_empty())
            .ok_or_else(bad)?
        {
            let fields = selector["FieldSelectors"].as_array().ok_or_else(bad)?;
            let mut categories = fields.iter().filter(|v| v["Field"] == "eventCategory");
            let category = categories.next().ok_or_else(bad)?;
            if categories.next().is_some() || category.as_object().is_none_or(|v| v.len() != 2) {
                return Err(bad());
            }
            let values = category["Equals"]
                .as_array()
                .filter(|v| v.len() == 1)
                .ok_or_else(bad)?;
            match values[0].as_str() {
                Some("Management") => (),
                Some("Data")
                    if fields
                        .iter()
                        .any(|v| v["Field"] == "resources.type" && v["Equals"].is_array()) =>
                {
                    ()
                }
                Some(
                    "NetworkActivity" | "ConfigurationItem" | "AuditEvidence" | "ActivityAuditLog"
                    | "Insight",
                ) => return Err(Error::unsupported("CloudTrail Lake event category")),
                _ => return Err(bad()),
            }
        }
        document["AdvancedEventSelectors"] = selected.clone();
    }
    Ok(())
}

fn unique_name(db: &Connection, ctx: &Context, name: &str, arn: &str) -> Result<(), Error> {
    let exists: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM cloudtrail_stores WHERE account=?1 AND region=?2 AND name=?3 AND arn<>?4)", params![ctx.account, ctx.region, name, arn], |r| r.get(0))?;
    if exists {
        return Err(Error::new(
            "EventDataStoreAlreadyExistsException",
            "An event data store with this name already exists",
        ));
    }
    Ok(())
}

fn check_limit(db: &Connection, ctx: &Context) -> Result<(), Error> {
    let count: i64 = db.query_row(
        "SELECT COUNT(*) FROM cloudtrail_stores WHERE account=?1 AND region=?2 AND deleted IS NULL",
        params![ctx.account, ctx.region],
        |r| r.get(0),
    )?;
    if count >= 10 {
        return Err(Error::new(
            "EventDataStoreMaxLimitExceededException",
            "At most ten event data stores are allowed per Region",
        ));
    }
    Ok(())
}

fn create(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    required(input, "Name")?;
    let timestamp = now();
    let mut document = json!({
        "Name": input["Name"],
        "AdvancedEventSelectors": [{"FieldSelectors":[{"Field":"eventCategory","Equals":["Management"]}]}],
        "MultiRegionEnabled": true,
        "OrganizationEnabled": false,
        "TerminationProtectionEnabled": true,
        "CreatedTimestamp": timestamp,
        "UpdatedTimestamp": timestamp,
        "Status": if boolean(input, "StartIngestion", true)? { "ENABLED" } else { "STOPPED_INGESTION" }
    });
    settings(&mut document, input)?;
    let name = document["Name"].as_str().expect("name");
    unique_name(db, ctx, name, "")?;
    check_limit(db, ctx)?;
    let tags = control::parse_tags(input.get("TagsList").unwrap_or(&json!([])), false)?;
    let arn = format!(
        "arn:{}:cloudtrail:{}:{}:eventdatastore/{}",
        ctx.partition(),
        ctx.region,
        ctx.account,
        uuid::Uuid::new_v4()
    );
    document["EventDataStoreArn"] = json!(arn);
    db.execute("INSERT INTO cloudtrail_stores(arn,account,region,name,document,tags) VALUES(?1,?2,?3,?4,?5,?6)", params![arn, ctx.account, ctx.region, document["Name"].as_str(), document.to_string(), serde_json::to_string(&tags)?])?;
    document["TagsList"] = json!(
        tags.into_iter()
            .map(|(key, value)| {
                let mut tag = json!({"Key": key});
                if let Some(value) = value {
                    tag["Value"] = json!(value);
                }
                tag
            })
            .collect::<Vec<_>>()
    );
    Ok(document)
}

pub(super) fn get(db: &Connection, ctx: &Context, id: &str) -> Result<(String, Value), Error> {
    let prefix = format!(
        "arn:{}:cloudtrail:{}:{}:eventdatastore/",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    let arn = if id.starts_with("arn:") {
        let parts: Vec<_> = id.splitn(6, ':').collect();
        if parts.len() != 6
            || parts[2] != "cloudtrail"
            || parts[1].is_empty()
            || parts[3].is_empty()
            || parts[4].len() != 12
            || !parts[4].bytes().all(|b| b.is_ascii_digit())
            || !parts[5]
                .strip_prefix("eventdatastore/")
                .is_some_and(|suffix| uuid::Uuid::parse_str(suffix).is_ok())
        {
            return Err(Error::new(
                "EventDataStoreARNInvalidException",
                "Invalid event data store ARN",
            ));
        }
        if !id.starts_with(&prefix) {
            return Err(Error::new(
                "EventDataStoreNotFoundException",
                "The event data store does not exist in this account and Region",
            ));
        }
        id.to_owned()
    } else {
        if uuid::Uuid::parse_str(id).is_err() {
            return Err(invalid(
                "EventDataStore must be an ARN or event data store ID",
            ));
        }
        format!("{prefix}{id}")
    };
    let raw: Option<String> = db.query_row("SELECT document FROM cloudtrail_stores WHERE arn=?1 AND account=?2 AND region=?3 AND (deleted IS NULL OR deleted>?4)", params![arn, ctx.account, ctx.region, now() - 7.0 * 86400.0], |r| r.get(0)).optional()?;
    let raw = raw.ok_or_else(|| {
        Error::new(
            "EventDataStoreNotFoundException",
            "The event data store does not exist",
        )
    })?;
    Ok((arn, serde_json::from_str(&raw)?))
}

fn list(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let limit = input
        .get("MaxResults")
        .map_or(Some(1000), Value::as_i64)
        .filter(|limit| (1..=1000).contains(limit))
        .ok_or_else(|| {
            Error::new(
                "InvalidMaxResultsException",
                "MaxResults must be between 1 and 1000",
            )
        })?;
    let scope = json!([
        "ListEventDataStores",
        ctx.account,
        ctx.region,
        ctx.partition()
    ]);
    let invalid_token = || {
        Error::new(
            "InvalidNextTokenException",
            "Invalid event data store listing token",
        )
    };
    let mut after = String::new();
    if let Some(token) = input.get("NextToken") {
        let bytes = URL_SAFE_NO_PAD
            .decode(token.as_str().ok_or_else(invalid_token)?)
            .map_err(|_| invalid_token())?;
        let token: Value = serde_json::from_slice(&bytes).map_err(|_| invalid_token())?;
        if token["scope"] != scope {
            return Err(invalid_token());
        }
        after = token["after"]
            .as_str()
            .filter(|value| !value.is_empty())
            .ok_or_else(invalid_token)?
            .to_owned();
    }
    let mut statement = db.prepare("SELECT document FROM cloudtrail_stores WHERE account=?1 AND region=?2 AND arn>?3 AND (deleted IS NULL OR deleted>?4) ORDER BY arn LIMIT ?5")?;
    let mut stores = Vec::new();
    for raw in statement.query_map(
        params![
            ctx.account,
            ctx.region,
            after,
            now() - 7.0 * 86400.0,
            limit + 1
        ],
        |r| r.get::<_, String>(0),
    )? {
        let document: Value = serde_json::from_str(&raw?)?;
        let mut item = json!({});
        for key in [
            "EventDataStoreArn",
            "Name",
            "TerminationProtectionEnabled",
            "Status",
            "AdvancedEventSelectors",
            "MultiRegionEnabled",
            "OrganizationEnabled",
            "RetentionPeriod",
            "CreatedTimestamp",
            "UpdatedTimestamp",
        ] {
            if let Some(value) = document.get(key) {
                item[key] = value.clone();
            }
        }
        stores.push(item);
    }
    let mut output = json!({});
    if stores.len() > limit as usize {
        stores.pop();
        output["NextToken"] = json!(
            URL_SAFE_NO_PAD.encode(
                json!({"scope":scope,"after":stores.last().expect("page")["EventDataStoreArn"]})
                    .to_string()
            )
        );
    }
    output["EventDataStores"] = json!(stores);
    Ok(output)
}

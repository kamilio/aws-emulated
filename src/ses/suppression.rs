//! Account and tenant suppression lists applied to captured delivery attempts.
use super::*;

pub(super) fn attributes(input: &Value, tenant: bool) -> Result<Value, Error> {
    let object = input
        .as_object()
        .ok_or_else(|| invalid("Suppression attributes must be an object"))?;
    if object
        .keys()
        .any(|k| !matches!(k.as_str(), "SuppressedReasons" | "SuppressionScope"))
    {
        return Err(Error::unsupported("SES suppression validation options"));
    }
    if tenant && input.get("SuppressionScope").is_some() != input.get("SuppressedReasons").is_some()
    {
        return Err(invalid(
            "Tenant SuppressionScope and SuppressedReasons must be provided together",
        ));
    }
    let scope = input.get("SuppressionScope").filter(|v| !v.is_null());
    let reasons = input.get("SuppressedReasons").filter(|v| !v.is_null());
    if tenant && scope.is_some() != reasons.is_some() {
        return Err(invalid(
            "Tenant SuppressionScope and SuppressedReasons must be provided together",
        ));
    }
    let mut result = json!({});
    if let Some(reasons) = reasons {
        let values = reasons
            .as_array()
            .filter(|v| v.len() <= 2)
            .ok_or_else(|| invalid("Invalid SuppressedReasons"))?;
        let mut seen = std::collections::BTreeSet::new();
        for reason in values {
            if !reason
                .as_str()
                .is_some_and(|r| ["BOUNCE", "COMPLAINT"].contains(&r) && seen.insert(r))
            {
                return Err(invalid("Invalid SuppressedReasons"));
            }
        }
        result["SuppressedReasons"] = reasons.clone();
    }
    if let Some(scope) = scope {
        let scope = scope
            .as_str()
            .filter(|s| ["ACCOUNT", "TENANT"].contains(s))
            .ok_or_else(|| invalid("Invalid SuppressionScope"))?;
        result["SuppressionScope"] = json!(scope);
    }
    Ok(result)
}
pub(super) fn account(db: &Connection, ctx: &Context) -> Result<Value, Error> {
    match load(db, ctx, "account", "suppression") {
        Ok(v) => Ok(v),
        Err(e) if e.code == "NotFoundException" => {
            Ok(json!({"SuppressedReasons":["BOUNCE","COMPLAINT"]}))
        }
        Err(e) => Err(e),
    }
}
fn kind(db: &Connection, ctx: &Context, input: &Value) -> Result<String, Error> {
    if let Some(n) = input.get("TenantName") {
        let t = load(
            db,
            ctx,
            "tenant",
            n.as_str()
                .filter(|v| !v.is_empty())
                .ok_or_else(|| invalid("Invalid TenantName"))?,
        )?;
        Ok(format!("suppressed:{}", required(&t, "TenantId")?))
    } else {
        Ok("suppressed".to_owned())
    }
}
fn timestamp(v: &Value) -> Result<f64, Error> {
    v.as_f64()
        .or_else(|| {
            v.as_str().and_then(|s| {
                s.parse().ok().or_else(|| {
                    chrono::DateTime::parse_from_rfc3339(s)
                        .ok()
                        .map(|t| t.timestamp_millis() as f64 / 1000.0)
                })
            })
        })
        .filter(|n| n.is_finite())
        .ok_or_else(|| invalid("Invalid suppression timestamp"))
}
pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if action == "PutTenantSuppressionAttributes" {
        let n = required(input, "TenantName")?;
        let mut t = load(db, ctx, "tenant", n)?;
        let mut attrs = input.clone();
        attrs.as_object_mut().unwrap().remove("TenantName");
        t["SuppressionAttributes"] = attributes(&attrs, true)?;
        save(db, ctx, "tenant", n, &t)?;
        return Ok(json!({}));
    }
    if action == "PutConfigurationSetSuppressionOptions" {
        let n = required(input, "ConfigurationSetName")?;
        let mut config = load(db, ctx, "configuration-set", n)?;
        let mut options = input.clone();
        options
            .as_object_mut()
            .unwrap()
            .remove("ConfigurationSetName");
        let options = attributes(&options, false)?;
        if options.as_object().unwrap().is_empty() {
            config.as_object_mut().unwrap().remove("SuppressionOptions");
        } else {
            config["SuppressionOptions"] = options;
        }
        save(db, ctx, "configuration-set", n, &config)?;
        return Ok(json!({}));
    }
    if action == "PutAccountSuppressionAttributes" {
        let mut attrs = attributes(input, false)?;
        if attrs.get("SuppressedReasons").is_none() {
            attrs["SuppressedReasons"] = json!([]);
        }
        save(db, ctx, "account", "suppression", &attrs)?;
        return Ok(json!({}));
    }
    let kind = kind(db, ctx, input)?;
    if action == "ListSuppressedDestinations" {
        let mut rows = tenants::resources(db, ctx, &kind)?;
        if let Some(reasons) = input.get("Reasons") {
            let reasons = attributes(&json!({"SuppressedReasons":reasons}), false)?;
            rows.retain(|r| {
                reasons["SuppressedReasons"]
                    .as_array()
                    .unwrap()
                    .contains(&r["Reason"])
            });
        }
        let start = input.get("StartDate").map(timestamp).transpose()?;
        let end = input.get("EndDate").map(timestamp).transpose()?;
        if start.zip(end).is_some_and(|(a, b)| a > b) {
            return Err(invalid("StartDate must precede EndDate"));
        }
        rows.retain(|r| {
            start.is_none_or(|s| r["LastUpdateTime"].as_f64().unwrap() >= s)
                && end.is_none_or(|e| r["LastUpdateTime"].as_f64().unwrap() <= e)
        });
        return tenants::page(ctx, action, input, "SuppressedDestinationSummaries", rows);
    }
    let address = mailbox(required(input, "EmailAddress")?)?;
    match action {
        "PutSuppressedDestination" => {
            let reason = required(input, "Reason")?;
            if !["BOUNCE", "COMPLAINT"].contains(&reason) {
                return Err(invalid("Invalid suppression reason"));
            }
            save(
                db,
                ctx,
                &kind,
                &address,
                &json!({"EmailAddress":address,"Reason":reason,"LastUpdateTime":now()}),
            )?;
            Ok(json!({}))
        }
        "GetSuppressedDestination" => {
            Ok(json!({"SuppressedDestination":load(db,ctx,&kind,&address)?}))
        }
        "DeleteSuppressedDestination" => {
            load(db, ctx, &kind, &address)?;
            delete(db, ctx, &kind, &address)?;
            Ok(json!({}))
        }
        _ => Err(Error::unsupported(action)),
    }
}
pub(super) fn apply(
    db: &Connection,
    ctx: &Context,
    tenant: Option<&Value>,
    configuration: Option<&str>,
    destination: &Value,
    record: &mut Value,
) -> Result<(), Error> {
    let mut attributes = account(db, ctx)?;
    attributes["SuppressionScope"] = json!("ACCOUNT");
    if let Some(tenant) = tenant {
        for key in ["SuppressionScope", "SuppressedReasons"] {
            if let Some(v) = tenant["SuppressionAttributes"].get(key) {
                attributes[key] = v.clone();
            }
        }
    }
    if let Some(n) = configuration {
        let config = load(db, ctx, "configuration-set", n)?;
        for key in ["SuppressionScope", "SuppressedReasons"] {
            if let Some(v) = config["SuppressionOptions"].get(key) {
                attributes[key] = v.clone();
            }
        }
    }
    let kind = if attributes["SuppressionScope"] == "TENANT" {
        let t = tenant.ok_or_else(|| {
            invalid("TenantName is required for configuration set TENANT suppression")
        })?;
        format!("suppressed:{}", required(t, "TenantId")?)
    } else {
        "suppressed".to_owned()
    };
    let mut suppressed = Vec::new();
    let mut delivered = Vec::new();
    let mut query=db.prepare("SELECT document FROM ses_resources WHERE account=?1 AND region=?2 AND kind=?3 AND lower(name)=lower(?4) ORDER BY name")?;
    for key in ["ToAddresses", "CcAddresses", "BccAddresses"] {
        for address in destination[key].as_array().into_iter().flatten() {
            let address = mailbox(address.as_str().unwrap())?;
            let mut matched = None;
            for entry in query.query_map(params![ctx.account, ctx.region, kind, address], |r| {
                r.get::<_, String>(0)
            })? {
                let entry: Value = serde_json::from_str(&entry?)?;
                if attributes["SuppressedReasons"]
                    .as_array()
                    .is_some_and(|reasons| reasons.contains(&entry["Reason"]))
                {
                    matched = Some(entry);
                    break;
                }
            }
            if let Some(entry) = matched {
                suppressed.push(json!({"EmailAddress":address,"Reason":entry["Reason"]}));
            } else {
                delivered.push(address);
            }
        }
    }
    record["DeliveryStatus"] = json!(if suppressed.is_empty() {
        "ACCEPTED"
    } else if delivered.is_empty() {
        "SUPPRESSED"
    } else {
        "PARTIALLY_SUPPRESSED"
    });
    record["AcceptedRecipients"] = json!(delivered);
    if !suppressed.is_empty() {
        record["SuppressedRecipients"] = json!(suppressed);
    }
    Ok(())
}

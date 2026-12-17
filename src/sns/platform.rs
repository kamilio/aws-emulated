//! Native mobile push simulator. Accepted messages stay in a local inbox; no provider is contacted.
use super::*;

pub(super) fn handles(action: &str) -> bool {
    matches!(
        action,
        "CreatePlatformApplication"
            | "GetPlatformApplicationAttributes"
            | "SetPlatformApplicationAttributes"
            | "DeletePlatformApplication"
            | "ListPlatformApplications"
            | "CreatePlatformEndpoint"
            | "GetEndpointAttributes"
            | "SetEndpointAttributes"
            | "DeleteEndpoint"
            | "ListEndpointsByPlatformApplication"
    )
}
fn app(db: &Connection, ctx: &Context, arn: &str) -> Result<(String, Value), Error> {
    let row:Option<(String,String)>=db.query_row("SELECT platform,attributes FROM sns_platform_applications WHERE arn=?1 AND account=?2 AND region=?3",params![arn,ctx.account,ctx.region],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    let (platform, attributes) = row.ok_or_else(not_found)?;
    Ok((platform, serde_json::from_str(&attributes)?))
}
pub(super) fn endpoint(
    db: &Connection,
    ctx: &Context,
    arn: &str,
) -> Result<(String, String, Value), Error> {
    let row:Option<(String,String,String)>=db.query_row("SELECT e.application,a.platform,e.attributes FROM sns_platform_endpoints e JOIN sns_platform_applications a ON a.arn=e.application WHERE e.arn=?1 AND a.account=?2 AND a.region=?3",params![arn,ctx.account,ctx.region],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
    let (application, platform, attributes) = row.ok_or_else(not_found)?;
    Ok((application, platform, serde_json::from_str(&attributes)?))
}
fn app_attributes(
    db: &Connection,
    ctx: &Context,
    platform: &str,
    mut old: Value,
    new: BTreeMap<String, String>,
    create: bool,
) -> Result<Value, Error> {
    for (key, value) in new {
        match key.as_str() {
            "PlatformCredential" | "PlatformPrincipal" => {
                if value.is_empty() {
                    return Err(invalid("Platform credentials cannot be empty"));
                }
            }
            "ApplePlatformTeamID" | "ApplePlatformBundleID" => {
                if !platform.starts_with("APNS") && !platform.starts_with("MACOS") {
                    return Err(invalid("Apple attributes require an Apple platform"));
                }
            }
            "EventEndpointCreated" | "EventEndpointUpdated" | "EventEndpointDeleted" => {
                if !value.is_empty() {
                    let topic = load_topic(db, ctx, &value)?;
                    if topic["Attributes"]["FifoTopic"] == "true" {
                        return Err(invalid("Platform events require a standard topic"));
                    }
                }
            }
            "SuccessFeedbackRoleArn"
            | "FailureFeedbackRoleArn"
            | "SuccessFeedbackSampleRate"
            | "EventDeliveryFailure" => {
                if !value.is_empty() {
                    return Err(Error::unsupported("Mobile provider delivery feedback"));
                }
            }
            _ => {
                return Err(invalid(format!(
                    "Unsupported platform application attribute {key}"
                )));
            }
        }
        old[&key] = json!(value);
    }
    if create {
        required(&old, "PlatformCredential")?;
        if platform != "GCM" {
            required(&old, "PlatformPrincipal")?;
        }
    }
    Ok(old)
}
fn public_attributes(mut attributes: Value) -> Value {
    let attributes = attributes.as_object_mut().unwrap();
    attributes.remove("PlatformCredential");
    attributes.remove("PlatformPrincipal");
    Value::Object(attributes.clone())
}
fn endpoint_attributes(
    platform: &str,
    mut old: Value,
    new: BTreeMap<String, String>,
) -> Result<Value, Error> {
    for (key, mut value) in new {
        match key.as_str() {
            "Enabled" => {
                if !value.eq_ignore_ascii_case("true") && !value.eq_ignore_ascii_case("false") {
                    return Err(invalid("Enabled must be true or false"));
                }
                value.make_ascii_lowercase();
            }
            "CustomUserData" => {
                if value.len() >= 2048 {
                    return Err(invalid("CustomUserData must be less than 2 KiB"));
                }
            }
            "Token" => {
                if value.is_empty() {
                    return Err(invalid("Token cannot be empty"));
                }
                if platform.starts_with("APNS") || platform.starts_with("MACOS") {
                    value.make_ascii_lowercase();
                }
            }
            "UserId" | "ChannelId" if platform == "BAIDU" => {}
            _ => return Err(invalid(format!("Unsupported endpoint attribute {key}"))),
        }
        old[&key] = json!(value);
    }
    required(&old, "Token")?;
    if platform == "BAIDU" {
        required(&old, "UserId")?;
        if required(&old, "ChannelId")? != required(&old, "Token")? {
            return Err(invalid("Baidu Token must match ChannelId"));
        }
    }
    Ok(old)
}
fn event(
    db: &Connection,
    ctx: &Context,
    application: &str,
    attributes: &Value,
    endpoint: &str,
    kind: &str,
) -> Result<(), Error> {
    if let Some(topic) = attributes[format!("Event{kind}")]
        .as_str()
        .filter(|v| !v.is_empty())
    {
        // Deleting the configured event topic does not prevent endpoint management.
        match load_topic(db, ctx, topic) {
            Ok(_) => {}
            Err(e) if e.code == "NotFound" => return Ok(()),
            Err(e) => return Err(e),
        }
        super::publish(
            db,
            ctx,
            &json!({"TopicArn":topic,"Message":json!({"EventType":kind,"EndpointArn":endpoint,"Resource":application,"Service":"SNS","Time":chrono::Utc::now().to_rfc3339()}).to_string()}),
            0,
        )?;
    }
    Ok(())
}
pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    match action {
        "CreatePlatformApplication" => {
            let name = required(input, "Name")?;
            if name.len() > 256
                || !name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"_.-".contains(&b))
            {
                return Err(invalid("Invalid platform application Name"));
            }
            let platform = required(input, "Platform")?;
            if !matches!(
                platform,
                "ADM"
                    | "APNS"
                    | "APNS_SANDBOX"
                    | "APNS_VOIP"
                    | "APNS_VOIP_SANDBOX"
                    | "MACOS"
                    | "MACOS_SANDBOX"
                    | "GCM"
                    | "WNS"
                    | "MPNS"
                    | "BAIDU"
            ) {
                return Err(invalid("Invalid mobile platform"));
            }
            let attributes = app_attributes(
                db,
                ctx,
                platform,
                json!({}),
                map(input, "Attributes.entry.", "key", "value")?,
                true,
            )?;
            let arn = format!(
                "arn:{}:sns:{}:{}:app/{platform}/{name}",
                ctx.partition(),
                ctx.region,
                ctx.account
            );
            let existing: Option<String> = db
                .query_row(
                    "SELECT attributes FROM sns_platform_applications WHERE arn=?1",
                    [&arn],
                    |r| r.get(0),
                )
                .optional()?;
            if let Some(existing) = existing {
                if serde_json::from_str::<Value>(&existing)? != attributes {
                    return Err(invalid(
                        "Platform application already exists with different attributes",
                    ));
                }
            } else {
                db.execute("INSERT INTO sns_platform_applications(arn,account,region,name,platform,attributes) VALUES(?1,?2,?3,?4,?5,?6)",params![arn,ctx.account,ctx.region,name,platform,attributes.to_string()])?;
            }
            Ok(json!({"PlatformApplicationArn":arn}))
        }
        "ListPlatformApplications" | "ListEndpointsByPlatformApplication" => {
            listing(db, ctx, action, input)
        }
        "CreatePlatformEndpoint" => {
            let application = required(input, "PlatformApplicationArn")?;
            let (platform, app_attributes) = app(db, ctx, application)?;
            let mut attributes = map(input, "Attributes.entry.", "key", "value")?;
            let explicit_enabled = attributes.contains_key("Enabled");
            let token = required(input, "Token")?;
            if attributes.get("Token").is_some_and(|v| v != token) {
                return Err(invalid("Token and Attributes.Token disagree"));
            }
            attributes.insert("Token".into(), token.into());
            if let Some(custom) = input.get("CustomUserData") {
                let custom = custom
                    .as_str()
                    .ok_or_else(|| invalid("Invalid CustomUserData"))?;
                if attributes
                    .get("CustomUserData")
                    .is_some_and(|v| v != custom)
                {
                    return Err(invalid("CustomUserData values disagree"));
                }
                attributes.insert("CustomUserData".into(), custom.into());
            }
            let mut attributes =
                endpoint_attributes(&platform, json!({"Enabled":"true"}), attributes)?;
            let token = required(&attributes, "Token")?;
            let existing:Option<(String,String)>=db.query_row("SELECT arn,attributes FROM sns_platform_endpoints WHERE application=?1 AND token=?2",params![application,token],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
            if let Some((arn, old)) = existing {
                let old: Value = serde_json::from_str(&old)?;
                if !explicit_enabled {
                    attributes["Enabled"] = old["Enabled"].clone();
                }
                if old != attributes {
                    return Err(invalid(format!(
                        "Endpoint {arn} already exists with the same Token, but different attributes"
                    )));
                }
                return Ok(json!({"EndpointArn":arn}));
            }
            let name = application.rsplit('/').next().unwrap();
            let arn = format!(
                "arn:{}:sns:{}:{}:endpoint/{platform}/{name}/{}",
                ctx.partition(),
                ctx.region,
                ctx.account,
                uuid::Uuid::new_v4()
            );
            db.execute("INSERT INTO sns_platform_endpoints(arn,application,token,attributes) VALUES(?1,?2,?3,?4)",params![arn,application,token,attributes.to_string()])?;
            event(
                db,
                ctx,
                application,
                &app_attributes,
                &arn,
                "EndpointCreated",
            )?;
            Ok(json!({"EndpointArn":arn}))
        }
        "GetPlatformApplicationAttributes"
        | "SetPlatformApplicationAttributes"
        | "DeletePlatformApplication" => {
            let arn = required(input, "PlatformApplicationArn")?;
            let loaded = app(db, ctx, arn);
            if action == "DeletePlatformApplication"
                && loaded.as_ref().is_err_and(|e| e.code == "NotFound")
            {
                return Ok(json!({}));
            }
            let (platform, attributes) = loaded?;
            if action == "DeletePlatformApplication" {
                db.execute("DELETE FROM sns_platform_applications WHERE arn=?1", [arn])?;
                return Ok(json!({}));
            }
            if action == "GetPlatformApplicationAttributes" {
                return Ok(json!({"Attributes":public_attributes(attributes)}));
            }
            let attributes = app_attributes(
                db,
                ctx,
                &platform,
                attributes,
                map(input, "Attributes.entry.", "key", "value")?,
                false,
            )?;
            db.execute(
                "UPDATE sns_platform_applications SET attributes=?2 WHERE arn=?1",
                params![arn, attributes.to_string()],
            )?;
            Ok(json!({}))
        }
        _ => {
            let arn = required(input, "EndpointArn")?;
            let loaded = endpoint(db, ctx, arn);
            if action == "DeleteEndpoint" && loaded.as_ref().is_err_and(|e| e.code == "NotFound") {
                return Ok(json!({}));
            }
            let (application, platform, attributes) = loaded?;
            if action == "GetEndpointAttributes" {
                return Ok(json!({"Attributes":attributes}));
            }
            let (_, app_attributes) = app(db, ctx, &application)?;
            if action == "DeleteEndpoint" {
                db.execute("DELETE FROM sns_platform_endpoints WHERE arn=?1", [arn])?;
                event(
                    db,
                    ctx,
                    &application,
                    &app_attributes,
                    arn,
                    "EndpointDeleted",
                )?;
                return Ok(json!({}));
            }
            let updated = endpoint_attributes(
                &platform,
                attributes.clone(),
                map(input, "Attributes.entry.", "key", "value")?,
            )?;
            let token = required(&updated, "Token")?;
            if db.query_row("SELECT EXISTS(SELECT 1 FROM sns_platform_endpoints WHERE application=?1 AND token=?2 AND arn<>?3)",params![application,token,arn],|r|r.get::<_,bool>(0))?{return Err(invalid("Token is already associated with another endpoint"));}
            db.execute(
                "UPDATE sns_platform_endpoints SET attributes=?2,token=?3 WHERE arn=?1",
                params![arn, updated.to_string(), token],
            )?;
            if updated != attributes {
                event(
                    db,
                    ctx,
                    &application,
                    &app_attributes,
                    arn,
                    "EndpointUpdated",
                )?;
            }
            Ok(json!({}))
        }
    }
}
fn listing(db: &Connection, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    let application = if action == "ListEndpointsByPlatformApplication" {
        let arn = required(input, "PlatformApplicationArn")?;
        app(db, ctx, arn)?;
        Some(arn)
    } else {
        None
    };
    let scope = json!([ctx.account, ctx.region, action, application]);
    let after = if let Some(token) = input["NextToken"].as_str() {
        let value: Value = serde_json::from_slice(
            &STANDARD
                .decode(token)
                .map_err(|_| invalid("Invalid NextToken"))?,
        )
        .map_err(|_| invalid("Invalid NextToken"))?;
        if value["scope"] != scope {
            return Err(invalid("Invalid NextToken"));
        }
        required(&value, "after")?.to_owned()
    } else {
        String::new()
    };
    let mut statement=db.prepare(if application.is_some(){"SELECT arn,attributes FROM sns_platform_endpoints WHERE application=?1 AND arn>?2 ORDER BY arn LIMIT 101"}else{"SELECT arn,attributes FROM sns_platform_applications WHERE account=?1 AND arn>?2 AND region=?3 ORDER BY arn LIMIT 101"})?;
    let mut rows = if let Some(application) = application {
        statement.query(params![application, after])?
    } else {
        statement.query(params![ctx.account, after, ctx.region])?
    };
    let mut values = vec![];
    let field = if application.is_some() {
        "EndpointArn"
    } else {
        "PlatformApplicationArn"
    };
    while let Some(row) = rows.next()? {
        let attributes: Value = serde_json::from_str(&row.get::<_, String>(1)?)?;
        values.push(json!({field:row.get::<_,String>(0)?,"Attributes":if application.is_some(){attributes}else{public_attributes(attributes)}}));
    }
    let more = values.len() > 100;
    if more {
        values.pop();
    }
    let mut result =
        json!({if application.is_some(){"Endpoints"}else{"PlatformApplications"}:values});
    if more {
        result["NextToken"] = json!(
            STANDARD
                .encode(json!({"scope":scope,"after":values.last().unwrap()[field]}).to_string())
        );
    }
    Ok(result)
}

pub(super) fn select(
    platform: &str,
    message: &str,
    structured: Option<&Value>,
) -> Result<String, Error> {
    if let Some(structured) = structured {
        if let Some(selected) = structured.get(platform) {
            let selected = selected
                .as_str()
                .ok_or_else(|| invalid("Platform payload must be a string"))?;
            if !matches!(platform, "WNS" | "MPNS") && parse_json(selected)?.as_object().is_none() {
                return Err(invalid("Platform payload must encode a JSON object"));
            }
            return Ok(selected.into());
        }
        return structured["default"]
            .as_str()
            .map(str::to_owned)
            .ok_or_else(|| invalid("Structured message requires a default string"));
    }
    Ok(message.into())
}
pub(super) fn publish(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    if input.get("TopicArn").is_some() || input.get("PhoneNumber").is_some() {
        return Err(invalid("Specify exactly one publish destination"));
    }
    if input.get("MessageDeduplicationId").is_some() {
        return Err(invalid("MessageDeduplicationId requires a FIFO topic"));
    }
    let arn = required(input, "TargetArn")?;
    let message = required(input, "Message")?;
    let attributes = message_attributes(input)?;
    if message.len() + attribute_size(&attributes) > 262144 {
        return Err(invalid("Message and attributes exceed 256 KiB"));
    }
    if input["Subject"]
        .as_str()
        .is_some_and(|s| s.chars().count() >= 100 || s.chars().any(char::is_control))
    {
        return Err(invalid("Invalid Subject"));
    }
    let structured = match input["MessageStructure"].as_str() {
        None => None,
        Some("json") => {
            let value = parse_json(message)?;
            if !value.is_object() || !value["default"].is_string() {
                return Err(invalid("Structured message requires a default string"));
            }
            Some(value)
        }
        _ => return Err(invalid("Invalid MessageStructure")),
    };
    let (_, platform, _) = endpoint(db, ctx, arn)?;
    let selected = select(&platform, message, structured.as_ref())?;
    let id = uuid::Uuid::new_v4().to_string();
    receive(db, ctx, arn, &id, &selected, &attributes, None)?;
    Ok(json!({"MessageId":id}))
}
fn receive(
    db: &Connection,
    ctx: &Context,
    arn: &str,
    id: &str,
    message: &str,
    attributes: &Value,
    topic: Option<&str>,
) -> Result<(), Error> {
    let (application, platform, endpoint) = endpoint(db, ctx, arn)?;
    if endpoint["Enabled"] != "true" {
        return Err(Error::new("EndpointDisabled", "Endpoint is disabled"));
    }
    let timestamp = now();
    let mut doc = json!({"MessageId":id,"EndpointArn":arn,"PlatformApplicationArn":application,"Platform":platform,"Token":endpoint["Token"],"Message":message,"MessageAttributes":attributes,"DeliveryMode":"LOCAL","DeliveredTimestamp":timestamp});
    if let Some(topic) = topic {
        doc["TopicArn"] = json!(topic);
    }
    db.execute("INSERT INTO sns_platform_messages(account,region,endpoint,message_id,document,created) VALUES(?1,?2,?3,?4,?5,?6) ON CONFLICT(endpoint,message_id) DO NOTHING",params![ctx.account,ctx.region,arn,id,doc.to_string(),timestamp])?;
    Ok(())
}
pub(super) fn send(
    db: &Connection,
    arn: &str,
    input: &Value,
    subscription: &Value,
) -> Result<(), Error> {
    let topic = required(subscription, "TopicArn")?;
    let parts: Vec<_> = topic.split(':').collect();
    let ctx = Context {
        account: parts[4].into(),
        region: parts[3].into(),
        endpoint: String::new(),
        identity: None,
        access_key: String::new(),
    };
    let envelope = parse_json(required(input, "MessageBody")?)?;
    receive(
        db,
        &ctx,
        arn,
        required(&envelope, "MessageId")?,
        envelope["Message"]
            .as_str()
            .ok_or_else(|| invalid("Missing mobile message"))?,
        envelope.get("MessageAttributes").unwrap_or(&json!({})),
        Some(topic),
    )
}

/// Read the simulator's durable local inbox. This is not an AWS provider delivery receipt.
/// Sequence is a local cursor; messages remain inspectable after an endpoint is deleted.
pub fn platform_messages(
    store: &Store,
    ctx: &Context,
    endpoint: &str,
    after: i64,
    limit: usize,
) -> Result<Vec<Value>, Error> {
    if after < 0 || !(1..=1000).contains(&limit) {
        return Err(invalid("Invalid local inbox cursor or limit"));
    }
    let db = store.lock()?;
    let mut stmt=db.prepare("SELECT id,document FROM sns_platform_messages WHERE account=?1 AND region=?2 AND endpoint=?3 AND id>?4 ORDER BY id LIMIT ?5")?;
    stmt.query_map(
        params![ctx.account, ctx.region, endpoint, after, limit as i64],
        |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?)),
    )?
    .map(|r| {
        let (id, raw) = r?;
        let mut value: Value = serde_json::from_str(&raw)?;
        value["Sequence"] = json!(id);
        Ok(value)
    })
    .collect()
}

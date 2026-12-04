//! AWS service event sources and recoverable forwarding-rule ownership.
use super::*;
use sha2::{Digest, Sha256};
use std::{sync::Arc, time::Duration};
const SERVICE: &str = "AwsServiceEventsConfiguration";
const PARTNER: &str = "PartnerEventsConfiguration";
fn now() -> f64 {
    chrono::Utc::now().timestamp_millis() as f64 / 1000.0
}
fn failed() -> Error {
    invalid("EventSource forwarding could not be provisioned: InvalidEventPatternException")
}
pub(super) fn endpoint_region(ctx: &Context, arn: &str, member: &str) -> Result<(), Error> {
    let parts: Vec<_> = arn.splitn(6, ':').collect();
    if parts.get(1).copied() != Some(ctx.partition()) || parts.get(3).copied() != Some(ctx.region.as_str()) {
        return Err(invalid(format!("The region or partition in {member} does not match this endpoint")));
    }
    Ok(())
}
pub(super) fn own_account(ctx: &Context, arn: &str) -> Result<(), Error> {
    if arn.split(':').nth(4) != Some(ctx.account.as_str()) {
        return Err(error("AccessDeniedException", "Access denied.", StatusCode::FORBIDDEN));
    }
    Ok(())
}
pub(super) fn check_arn(ctx: &Context, arn: &str, member: &str) -> Result<(), Error> {
    endpoint_region(ctx, arn, member)?;
    own_account(ctx, arn)
}
pub(super) fn require_bus(db: &Connection, ctx: &Context, arn: &str) -> Result<Value, Error> {
    let name = arn.rsplit('/').nth(1).unwrap_or_default();
    let saved: Option<String> = db.query_row("SELECT document FROM eventbridgev2_buses WHERE account=?1 AND region=?2 AND name=?3",params![ctx.account,ctx.region,name],|r|r.get(0)).optional()?;
    let doc: Value = serde_json::from_str(&saved.ok_or_else(||error("ResourceNotFoundException", "Resource does not exist", StatusCode::NOT_FOUND))?)?;
    if doc["EventBusArn"] != arn {
        return Err(error("ResourceNotFoundException",format!("Event bus not found: {name}"),StatusCode::NOT_FOUND));
    }
    Ok(doc)
}
pub(super) fn read(db: &Connection, ctx: &Context, arn: &str) -> Result<Value, Error> {
    check_arn(ctx, arn, "EventSourceArn")?;
    let value: Option<String> = db
        .query_row(
            "SELECT document FROM eventbridgev2_sources WHERE account=?1 AND region=?2 AND arn=?3",
            params![ctx.account, ctx.region, arn],
            |r| r.get(0),
        )
        .optional()?;
    serde_json::from_str(&value.ok_or_else(|| {
        error(
            "ResourceNotFoundException",
            format!("EventSource not found: {arn}"),
            StatusCode::NOT_FOUND,
        )
    })?)
    .map_err(Into::into)
}
fn config(ctx: &Context, input: &Value) -> Result<(Value, Option<String>), Error> {
    let config =
        structure(input, "Configuration")?.ok_or_else(|| invalid("Configuration is required."))?;
    let variants: Vec<_> = [SERVICE, PARTNER, "WebhookEventsConfiguration"]
        .into_iter()
        .filter(|key| config.get(*key).is_some_and(|v| !v.is_null()))
        .collect();
    if variants.len() != 1 {
        return Err(invalid(
            "Configuration must set exactly one event source type.",
        ));
    }
    let kind = variants[0];
    if kind == "WebhookEventsConfiguration" {
        return Err(Error::unsupported("Webhook event sources"));
    }
    let value = structure(config, kind)?.unwrap();
    let mut echoed = json!({});
    if kind == SERVICE {
        let service = required(value, "AwsService")?;
        if service.len() > 256
            || !service.strip_prefix("aws.").is_some_and(|v| {
                !v.is_empty()
                    && v.bytes()
                        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
            })
        {
            return Err(invalid("AwsService must be an AWS service source name."));
        }
        echoed["AwsService"] = json!(service);
    } else {
        echoed["PartnerEventSourceArn"] = json!(required(value, "PartnerEventSourceArn")?);
    }
    let source = text(value, "Pattern")?;
    let pattern = match source.filter(|v| !v.is_empty()) {
        Some(source) => serde_json::from_str::<Value>(source)
            .map_err(|_| invalid("Pattern is not valid JSON"))?,
        None => json!({}),
    };
    if !pattern.is_object() {
        return Err(invalid("Pattern must be a JSON object"));
    }
    if kind == SERVICE {
        for key in ["source", "account", "region"] {
            if pattern.get(key).is_some() {
                return Err(invalid(format!(
                    "Pattern must not set the key '{key}'; the forwarding rule sets it from the requested AwsService and the source account and region"
                )));
            }
        }
    }
    if let Some(source) = source {
        echoed["Pattern"] = json!(source);
    }
    if let Some(on_failure) = structure(value, "OnFailureConfiguration")? {
        echoed["OnFailureConfiguration"] = json!({});
        if let Some(arn) = text(on_failure, "Arn")? {
            let parts: Vec<_> = arn.split(':').collect();
            if parts.len() != 6
                || parts[0] != "arn"
                || parts[1] != ctx.partition()
                || parts[2] != "sqs"
                || parts[5].is_empty()
            {
                return Err(invalid("Invalid OnFailureConfiguration.Arn"));
            }
            if parts[3] != ctx.region {
                return Err(invalid(format!(
                    "OnFailureConfiguration.Arn region '{}' must match the caller's region '{}'",
                    parts[3], ctx.region
                )));
            }
            if parts[4] != ctx.account {
                return Err(invalid(format!(
                    "OnFailureConfiguration.Arn account '{}' must match the caller's account '{}'",
                    parts[4], ctx.account
                )));
            }
            if parts[5].ends_with(".fifo") {
                return Err(invalid(
                    "OnFailureConfiguration.Arn must name a standard SQS queue: FIFO queues are not supported as EventSource dead-letter queues",
                ));
            }
            echoed["OnFailureConfiguration"]["Arn"] = json!(arn);
        }
    }
    if kind == PARTNER {
        let arn = echoed["PartnerEventSourceArn"].as_str().unwrap();
        let parts: Vec<_> = arn.splitn(6, ':').collect();
        if parts.len() != 6
            || parts[2] != "events"
            || !parts[5].starts_with("event-source/aws.partner/")
        {
            return Err(invalid("Invalid PartnerEventSourceArn"));
        }
        if parts[3] != ctx.region {
            return Err(invalid(format!(
                "PartnerEventSourceArn region '{}' must match the caller's region '{}'",
                parts[3], ctx.region
            )));
        }
        return Ok((json!({PARTNER:echoed}), None));
    }
    // A syntactically valid but unusable pattern leaves a failed source behind.
    let usable = source.filter(|v| !v.is_empty()).is_none_or(|source| {
        !pattern.as_object().unwrap().is_empty() && crate::event_pattern::parse(source).is_ok()
    });
    let own = pattern.to_string();
    let members = &own[1..own.len() - 1];
    let forwarding = format!(
        "{{\"source\":[{}],\"account\":[{}],\"region\":[{}]{}{}}}",
        echoed["AwsService"],
        json!(ctx.account),
        json!(ctx.region),
        if members.is_empty() { "" } else { "," },
        members
    );
    Ok((json!({SERVICE:echoed}), usable.then_some(forwarding)))
}
pub(super) fn identity(document: &Value, time: &str) -> Value {
    let mut output = json!({});
    for key in ["EventSourceArn", "Name", "EventBusArn", "State", time] {
        output[key] = document[key].clone();
    }
    output
}
pub(super) fn description(input: &Value, doc: &mut Value) -> Result<(), Error> {
    if let Some(value) = text(input, "Description")? {
        doc["Description"] = json!(value);
    }
    Ok(())
}
pub(super) fn save(db: &Connection, doc: &Value) -> Result<(), Error> {
    db.execute(
        "UPDATE eventbridgev2_sources SET document=?2 WHERE arn=?1",
        params![doc["EventSourceArn"].as_str(), doc.to_string()],
    )?;
    Ok(())
}
fn change(
    db: &Connection,
    ctx: &Context,
    doc: &Value,
    owner: &str,
    revision: i64,
    pattern: Option<&str>,
    deleted: bool,
) -> Result<(), Error> {
    let arn = required(doc, "EventSourceArn")?;
    let mut input = json!({"SourceArn":arn,"EventBusArn":doc["EventBusArn"],"Revision":revision,"Owner":owner,"Deleted":deleted});
    if let Some(pattern) = pattern {
        input["Pattern"] = json!(pattern);
    }
    if let Some(dlq) = doc["Configuration"][SERVICE]["OnFailureConfiguration"]["Arn"].as_str() {
        input["DeadLetterConfig"] = json!({"Arn":dlq});
    }
    db.execute("INSERT INTO eventbridgev2_source_changes(arn,account,region,owner,revision,document) VALUES(?1,?2,?3,?4,?5,?6) ON CONFLICT(arn) DO UPDATE SET revision=excluded.revision,document=excluded.document",params![arn,ctx.account,ctx.region,owner,revision,input.to_string()])?;
    Ok(())
}
pub(super) fn not_busy(db: &Connection, arn: &str) -> Result<(), Error> {
    if db.query_row(
        "SELECT EXISTS(SELECT 1 FROM eventbridgev2_source_changes WHERE arn=?1)",
        [arn],
        |r| r.get::<_, bool>(0),
    )? {
        return Err(error(
            "ConcurrentModificationException",
            "Event source forwarding is being updated",
            StatusCode::CONFLICT,
        ));
    }
    Ok(())
}
fn create(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let source_name = required(input, "Name")?;
    name(source_name, "Name")?;
    if source_name.starts_with("aws.") {
        return Err(invalid("Event source names cannot start with aws."));
    }
    let token = required(input, "ClientToken")?;
    if token.len() > 64 || !token.bytes().all(|b| (33..=126).contains(&b)) {
        return Err(invalid("Invalid ClientToken"));
    }
    let bus = required(input, "EventBusArn")?;
    let tags = input
        .get("Tags")
        .filter(|v| !v.is_null())
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    reserved(tags.keys())?;
    let (config, pattern) = config(ctx, input)?;
    let mut request = input.clone();
    request.as_object_mut().unwrap().remove("ClientToken");
    let hash = format!("{:x}", Sha256::digest(request.to_string()));
    let previous:Option<(String,String)>=db.query_row("SELECT document,request FROM eventbridgev2_sources WHERE account=?1 AND region=?2 AND token=?3",params![ctx.account,ctx.region,token],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    if let Some((document, saved)) = previous {
        if saved != hash {
            return Err(error(
                "IdempotentParameterMismatchException",
                "ClientToken was used by a previous request with different parameters",
                StatusCode::CONFLICT,
            ));
        }
        return Ok(serde_json::from_str(&document)?);
    }
    require_bus(db, ctx, bus)?;
    if let Some(partner) = config[PARTNER]["PartnerEventSourceArn"].as_str() {
        let source = partner
            .splitn(6, ':')
            .nth(5)
            .unwrap()
            .strip_prefix("event-source/")
            .unwrap();
        return Err(invalid(format!(
            "The partner event source {source} could not be described: Event source {source} does not exist."
        )));
    }
    if db.query_row("SELECT EXISTS(SELECT 1 FROM eventbridgev2_sources WHERE account=?1 AND region=?2 AND name=?3)",params![ctx.account,ctx.region,source_name],|r|r.get::<_,bool>(0))? {return Err(error("ResourceAlreadyExistsException","Resource already exists",StatusCode::CONFLICT));}
    tag_limit(tags.len())?;
    let arn = format!(
        "arn:{}:events:{}:{}:event-sourcev2/aws.service/{source_name}/{}",
        ctx.partition(),
        ctx.region,
        ctx.account,
        &uuid::Uuid::new_v4().simple().to_string()[..25]
    );
    let owner = if cfg!(feature = "eventbridge") && !ctx.endpoint.is_empty() {
        "local"
    } else {
        "remote"
    };
    let mut doc = json!({"EventSourceArn":arn,"Name":source_name,"EventBusArn":bus,"Configuration":config,"State":if pattern.is_some(){"CREATING"}else{"CREATE_FAILED"},"CreationTime":now(),"LastModifiedTime":now()});
    description(input, &mut doc)?;
    db.execute("INSERT INTO eventbridgev2_sources(account,region,name,arn,bus,document,tags,token,request,owner,revision) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,1)",params![ctx.account,ctx.region,source_name,arn,bus,doc.to_string(),Value::Object(tags).to_string(),token,hash,owner])?;
    if let Some(pattern) = pattern {
        change(db, ctx, &doc, owner, 1, Some(&pattern), false)?;
    }
    Ok(doc)
}
fn update(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let arn = required(input, "EventSourceArn")?;
    let mut doc = read(db, ctx, arn)?;
    let config = if input.get("Configuration").is_some_and(|v| !v.is_null()) {
        if input["Configuration"].get(SERVICE).is_none() {
            return Err(invalid(
                "Configuration type AWS_SERVICE_EVENTS cannot be changed",
            ));
        }
        Some(config(ctx, input)?)
    } else {
        None
    };
    if doc["Revoked"] == true {
        return Err(error(
            "InvalidStateException",
            "EventSource is revoked and cannot be updated",
            StatusCode::CONFLICT,
        ));
    }
    require_bus(db, ctx, required(&doc, "EventBusArn")?)?;
    not_busy(db, arn)?;
    description(input, &mut doc)?;
    doc["LastModifiedTime"] = json!(now());
    if let Some((config, pattern)) = config {
        doc["Configuration"] = config;
        doc["State"] = json!(if pattern.is_some() {
            "UPDATING"
        } else {
            "UPDATE_FAILED"
        });
        let (owner, revision): (String, i64) = db.query_row(
            "SELECT owner,revision FROM eventbridgev2_sources WHERE arn=?1",
            [arn],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        if let Some(pattern) = pattern {
            let revision = revision
                .checked_add(1)
                .ok_or_else(|| Error::internal("Source revision exhausted"))?;
            db.execute(
                "UPDATE eventbridgev2_sources SET revision=?2 WHERE arn=?1",
                params![arn, revision],
            )?;
            change(db, ctx, &doc, &owner, revision, Some(&pattern), false)?;
        }
    }
    save(db, &doc)?;
    Ok(doc)
}
pub async fn handle(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
    services: Option<&Discovery>,
) -> Result<Value, Error> {
    shapes::check(action, &crate::rpc_cbor::encode(input.clone(), "", &[])?)?;
    let empty = json!({});
    dispatch(store, ctx, action, if input.is_null() { &empty } else { input }, services).await
}
pub(super) async fn dispatch(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
    services: Option<&Discovery>,
) -> Result<Value, Error> {
    if action == "CreateEventSource" {
        let bus = required(input, "EventBusArn")?;
        endpoint_region(ctx, bus, "EventBusArn")?;
        let webhook = &input["Configuration"]["WebhookEventsConfiguration"];
        if let Some(role) = text(webhook, "RoleArn")? { own_account(ctx, role)?; }
        if let Some(tags) = input.get("Tags").and_then(Value::as_object) { reserved(tags.keys())?; }
        own_account(ctx, bus)?;
        webhooks::key_scope(ctx, webhook)?;
        text(input, "ClientToken")?.ok_or_else(|| invalid("ClientToken is required"))?;
    } else if action == "UpdateEventSource" {
        check_arn(ctx, required(input, "EventSourceArn")?, "EventSourceArn")?;
        if let Some(role) = text(&input["Configuration"]["WebhookEventsConfiguration"], "RoleArn")? { own_account(ctx, role)?; }
    } else if action == "RevokeResource" {
        check_arn(ctx, required(input, "Arn")?, "Arn")?;
    }
    if (action == "CreateEventSource" && input["Configuration"].get("WebhookEventsConfiguration").is_some_and(|v| !v.is_null()))
        || (matches!(action, "UpdateEventSource" | "DeleteEventSource") && input["EventSourceArn"].as_str().is_some_and(|v| v.contains(":event-sourcev2/webhook/")))
    {
        return super::webhooks::handle(store, ctx, action, input, services).await;
    }
    let result = {
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        let output = match action {
            "CreateEventSource" => create(&tx, ctx, input)?,
            "UpdateEventSource" => update(&tx, ctx, input)?,
            "DescribeEventSource" => {
                let mut doc = read(&tx, ctx, required(input, "EventSourceArn")?)?;
                match super::read(&tx, ctx, required(&doc, "EventBusArn")?) {
                    Ok(_) => {}
                    Err(e)
                        if e.status == StatusCode::NOT_FOUND && doc["State"] != "CREATE_FAILED" =>
                    {
                        doc.as_object_mut().unwrap().remove("Configuration");
                    }
                    Err(e) => return Err(e),
                }
                doc
            }
            "DeleteEventSource" => {
                let arn = required(input, "EventSourceArn")?;
                let doc = read(&tx, ctx, arn)?;
                let (owner, revision): (String, i64) = tx.query_row(
                    "SELECT owner,revision FROM eventbridgev2_sources WHERE arn=?1",
                    [arn],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )?;
                change(&tx, ctx, &doc, &owner, revision + 1, None, true)?;
                tx.execute("DELETE FROM eventbridgev2_sources WHERE arn=?1", [arn])?;
                json!({})
            }
            "ListEventSources" => list(&tx, ctx, input)?,
            "RevokeResource" => {
                let arn = required(input, "Arn")?;
                let mut doc = read(&tx, ctx, arn).map_err(|e| {
                    if e.status == StatusCode::NOT_FOUND {
                        error(
                            "AccessDeniedException",
                            "Access denied.",
                            StatusCode::FORBIDDEN,
                        )
                    } else {
                        e
                    }
                })?;
                if doc["Revoked"] != true {
                    doc["Revoked"] = json!(true);
                    doc["LastModifiedTime"] = json!(now());
                    save(&tx, &doc)?;
                }
                json!({"Arn":arn})
            }
            _ => return Err(Error::unsupported(action)),
        };
        tx.commit()?;
        output
    };
    if matches!(action, "CreateEventSource" | "UpdateEventSource") {
        if (action == "CreateEventSource" && result["State"] == "CREATE_FAILED")
            || (action == "UpdateEventSource"
                && input.get("Configuration").is_some()
                && result["State"] == "UPDATE_FAILED")
        {
            return Err(failed());
        }
        let arn = required(&result, "EventSourceArn")?;
        reconcile(store, arn, services).await?;
        let doc = read(&*store.lock()?, ctx, arn)?;
        return Ok(identity(
            &doc,
            if action == "CreateEventSource" {
                "CreationTime"
            } else {
                "LastModifiedTime"
            },
        ));
    }
    if action == "DeleteEventSource" {
        if let Err(e) = reconcile(store, required(input, "EventSourceArn")?, services).await {
            tracing::warn!(error=%e,"Event source rule cleanup will retry");
        }
    }
    Ok(result)
}
fn list(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let bus = text(input, "EventBusArn")?;
    if let Some(bus) = bus { endpoint_region(ctx, bus, "EventBusArn")?; }
    let prefix = text(input, "NamePrefix")?;
    if let Some(prefix) = prefix {
        name(prefix, "NamePrefix")?;
    }
    let max = input
        .get("MaxResults")
        .filter(|v| !v.is_null())
        .map(|v| {
            v.as_u64()
                .filter(|v| (1..=100).contains(v))
                .ok_or_else(|| invalid("MaxResults must be between 1 and 100."))
        })
        .transpose()?
        .unwrap_or(100);
    let binding = json!([ctx.account, ctx.region, bus, prefix]);
    let mut last = String::new();
    if let Some(token) = text(input, "NextToken")? {
        if token.len() > 4096 {
            return Err(invalid("Invalid nextToken"));
        }
        let value: Value = serde_json::from_slice(
            &URL_SAFE_NO_PAD
                .decode(token)
                .map_err(|_| invalid("Invalid nextToken"))?,
        )
        .map_err(|_| invalid("Invalid nextToken"))?;
        if value["scope"] != binding {
            return Err(invalid("Invalid nextToken"));
        }
        last = required(&value, "last")?.into();
    }
    if let Some(bus) = bus {
        if bus.split(':').nth(4) != Some(ctx.account.as_str()) { return Err(error("ResourceNotFoundException","Resource does not exist",StatusCode::NOT_FOUND)); }
        require_bus(db, ctx, bus)?;
    }
    let mut statement=db.prepare("SELECT document FROM eventbridgev2_sources WHERE account=?1 AND region=?2 AND (?3 IS NULL OR bus=?3) AND substr(name,1,length(?4))=?4 AND substr(arn,-25)>?5 ORDER BY substr(arn,-25) LIMIT ?6")?;
    let mut sources = Vec::new();
    for row in statement.query_map(
        params![
            ctx.account,
            ctx.region,
            bus,
            prefix.unwrap_or_default(),
            last,
            (max + 1) as i64
        ],
        |r| r.get::<_, String>(0),
    )? {
        let doc: Value = serde_json::from_str(&row?)?;
        let mut summary = identity(&doc, "CreationTime");
        summary["LastModifiedTime"] = doc["LastModifiedTime"].clone();
        summary["Type"] = json!(if doc["Configuration"].get("WebhookEventsConfiguration").is_some() { "WEBHOOK_EVENTS" } else { "AWS_SERVICE_EVENTS" });
        summary["EventSourceAccountId"] = json!(ctx.account);
        if doc["Revoked"] == true {
            summary["Revoked"] = json!(true);
        }
        sources.push(summary);
    }
    let mut output = json!({});
    if sources.len() > max as usize {
        sources.pop();
        let arn = sources.last().unwrap()["EventSourceArn"].as_str().unwrap();
        output["NextToken"] = json!(
            URL_SAFE_NO_PAD
                .encode(json!({"scope":binding,"last":&arn[arn.len()-25..]}).to_string())
        );
    }
    output["EventSources"] = json!(sources);
    Ok(output)
}
pub async fn reconcile(
    store: &Store,
    arn: &str,
    services: Option<&Discovery>,
) -> Result<(), Error> {
    let row: Option<(String, String, String, i64, String)> = {
        store.lock()?.query_row("SELECT account,region,owner,revision,document FROM eventbridgev2_source_changes WHERE arn=?1",[arn],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?))).optional()?
    };
    let Some((account, region, owner, revision, document)) = row else {
        return Ok(());
    };
    let ctx = Context {
        account,
        region,
        endpoint: String::new(),
        identity: None,
        access_key: String::new(),
    };
    let input: Value = serde_json::from_str(&document)?;
    if input["Kind"] == "webhook" {
        return super::webhooks::reconcile(store, arn, services, None).await;
    }
    if owner == "remote" {
        services
            .ok_or_else(|| Error::new("ServiceDisabled", "EventBridge discovery is unavailable"))?
            .json(&ctx, "events", "AwsEmulatedEvents.PutV2Rule", &input)
            .await?;
    }
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    // A newer delete/update may have replaced the operation while the peer was away.
    if !tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM eventbridgev2_source_changes WHERE arn=?1 AND revision=?2)",
        params![arn, revision],
        |r| r.get::<_, bool>(0),
    )? {
        return Ok(());
    }
    if owner == "local" {
        #[cfg(feature = "eventbridge")]
        crate::eventbridge::managed::put(&tx, &ctx, &input)?;
        #[cfg(not(feature = "eventbridge"))]
        return Err(Error::new(
            "ServiceDisabled",
            "The local EventBridge owner is disabled",
        ));
    }
    if input["Deleted"] != true {
        tx.execute("UPDATE eventbridgev2_sources SET document=json_set(document,'$.State','ACTIVE') WHERE arn=?1 AND revision=?2",params![arn,revision])?;
    }
    tx.execute(
        "DELETE FROM eventbridgev2_source_changes WHERE arn=?1 AND revision=?2",
        params![arn, revision],
    )?;
    tx.commit()?;
    Ok(())
}
pub fn worker(store: &Arc<Store>, services: Option<Discovery>) -> tokio::task::JoinHandle<()> {
    let store = Arc::downgrade(store);
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_secs(1)).await;
            let Some(store) = store.upgrade() else { break };
            let result = (|| {
                let db = store.lock()?;
                let mut q =
                    db.prepare("SELECT arn FROM eventbridgev2_source_changes ORDER BY arn")?;
                Ok::<_, Error>(
                    q.query_map([], |r| r.get::<_, String>(0))?
                        .collect::<Result<Vec<_>, _>>()?,
                )
            })();
            match result {
                Ok(arns) => {
                    for arn in arns {
                        if let Err(e) = reconcile(&store, &arn, services.as_ref()).await {
                            tracing::debug!(error=%e,"Event source forwarding will retry");
                        }
                    }
                }
                Err(e) => tracing::warn!(error=%e,"Event source polling failed"),
            }
        }
    })
}
/// Private handoff used by a managed rule. The caller owns the transaction so a
/// colocated EventBridge acknowledgement commits with event admission.
#[doc(hidden)]
pub fn accept_service_event(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let source = required(input, "SourceArn")?;
    let doc = match read(db, ctx, source) {
        Ok(doc) => doc,
        Err(e) if e.status == StatusCode::NOT_FOUND => return Ok(json!({})),
        Err(e) => return Err(e),
    };
    if doc["Configuration"].get(SERVICE).is_none() { return Err(invalid("Source is not an AWS service event source")); }
    if doc["Revoked"] == true || doc["State"] == "CREATE_FAILED" {
        return Ok(json!({}));
    }
    let bus = required(input, "EventBusArn")?;
    if doc["EventBusArn"] != bus {
        return Err(invalid("Invalid source bus"));
    }
    let rule = format!(
        "arn:{}:events:{}:{}:rule/{}",
        ctx.partition(),
        ctx.region,
        ctx.account,
        source.rsplit('/').next().unwrap()
    );
    if input["RuleArn"] != rule {
        return Err(invalid("Invalid source rule"));
    }
    require_bus(db, ctx, bus)?;
    let event = &input["Event"];
    if event["account"] != ctx.account
        || event["region"] != ctx.region
        || event["version"] != "0"
        || !required(event, "source")?.starts_with("aws.")
        || !event["detail"].is_object()
    {
        return Err(invalid("Invalid AWS service event"));
    }
    let id = required(event, "id")?;
    required(event, "detail-type")?;
    let clock = now();
    db.execute(
        "DELETE FROM eventbridgev2_seen_service_events WHERE expires<=?1",
        [clock],
    )?;
    if db.execute(
        "INSERT OR IGNORE INTO eventbridgev2_seen_service_events(bus,id,expires) VALUES(?1,?2,?3)",
        params![bus, id, clock + 300.0],
    )? == 0
    {
        return Ok(json!({}));
    }
    let sequence:i64=db.query_row("INSERT INTO eventbridgev2_sequences(bus,sequence) VALUES(?1,1) ON CONFLICT(bus) DO UPDATE SET sequence=sequence+1 RETURNING sequence",[bus],|r|r.get(0))?;
    let system = json!({"EventGroupId":id,"DeduplicationId":id,"ContentType":"application/eventbridge+json","aws:IngestionTime":chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis,true),"aws:Source":event["source"],"aws:DetailType":event["detail-type"],"aws:EventId":uuid::Uuid::new_v4().to_string(),"aws:SequenceNumber":sequence.to_string(),"aws:DeliveryType":"LIVE"});
    delivery::enqueue_events(
        db,
        ctx,
        bus,
        id,
        &[json!({"Data":event,"Metadata":{},"SystemMetadata":system})],
        None,
    )?;
    Ok(json!({}))
}

#[doc(hidden)]
pub fn put_service_event(store: &Store, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let output = accept_service_event(&tx, ctx, input)?;
    tx.commit()?;
    Ok(output)
}

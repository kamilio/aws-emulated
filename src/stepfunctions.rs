//! Persistent, optional Step Functions state machines and workflow execution.
use crate::{Context, Error, Store};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
mod activities;
mod authorization;
pub(crate) mod service;
#[cfg(feature = "discovery")]
pub use service::start_discovered as start_service_discovered;
mod branches;
mod map_runs;
mod item_reader;
mod result_writer;
mod callbacks;
mod data;
mod definition;
mod jsonata;
mod events;
mod ecs;
mod metrics;
pub use ecs::{EcsTask, claim_ecs_task, recover_ecs_tasks};
mod executions;
mod redrive;
mod express;
mod nested;
mod logging;
pub use logging::deliver as deliver_logs;
#[cfg(feature = "discovery")]
pub use logging::deliver_discovered as deliver_logs_discovered;
mod tasks;
mod test_state;
mod versions;
mod variables;
pub use events::deliver;
#[cfg(feature = "discovery")]
pub use events::deliver_discovered;
pub use executions::{tick, tick_with_endpoint};
#[cfg(any(feature = "lambda", feature = "discovery"))]
pub use tasks::{claim_task, recover_tasks};
fn invalid(message: impl Into<String>) -> Error {
    Error::new("ValidationException", message)
}
fn required<'a>(input: &'a Value, key: &str) -> Result<&'a str, Error> {
    input[key]
        .as_str()
        .filter(|v| !v.is_empty())
        .ok_or_else(|| invalid(format!("{key} is required")))
}
fn now() -> f64 {
    chrono::Utc::now().timestamp_millis() as f64 / 1000.0
}
fn arn(ctx: &Context, kind: &str, name: &str) -> String {
    format!(
        "arn:{}:states:{}:{}:{kind}:{name}",
        ctx.partition(),
        ctx.region,
        ctx.account
    )
}
fn name(value: &str) -> Result<(), Error> {
    if value.is_empty()
        || value.chars().count() > 80
        || value.chars().any(|c| {
            c.is_whitespace()
                || c.is_control()
                || "<>[]{}?*\"#%\\^|~`$&,;:/".contains(c)
                || matches!(c, '\u{fffe}' | '\u{ffff}')
        })
    {
        return Err(Error::new("InvalidName", "Invalid Step Functions name"));
    }
    Ok(())
}
fn resource<'a>(ctx: &Context, value: &'a str, kind: &str) -> Result<&'a str, Error> {
    value
        .strip_prefix(&arn(ctx, kind, ""))
        .filter(|v| !v.is_empty())
        .ok_or_else(|| {
            Error::new(
                "InvalidArn",
                "Resource must belong to this local account, region and partition",
            )
        })
}
fn machine(db: &Connection, ctx: &Context, name: &str) -> Result<Value, Error> {
    let document: String = db.query_row("SELECT document FROM stepfunctions_machines WHERE account=?1 AND region=?2 AND name=?3",params![ctx.account,ctx.region,name],|r|r.get(0)).optional()?.ok_or_else(|| Error::new("StateMachineDoesNotExist","State machine does not exist"))?;
    Ok(serde_json::from_str(&document)?)
}
fn save(db: &Connection, ctx: &Context, doc: &Value) -> Result<(), Error> {
    db.execute(
        "UPDATE stepfunctions_machines SET document=?4 WHERE account=?1 AND region=?2 AND name=?3",
        params![
            ctx.account,
            ctx.region,
            required(doc, "name")?,
            doc.to_string()
        ],
    )?;
    Ok(())
}
fn public(mut doc: Value) -> Value {
    doc.as_object_mut().expect("machine").remove("versionCount");
    doc.as_object_mut().expect("machine").remove("defaultLogging");
    doc
}
fn tags(value: Option<&Value>) -> Result<BTreeMap<String, String>, Error> {
    let mut tags = BTreeMap::new();
    if let Some(value) = value {
        for tag in value
            .as_array()
            .filter(|v| v.len() <= 50)
            .ok_or_else(|| invalid("At most 50 tags"))?
        {
            let key = required(tag, "key")?;
            let value = tag["value"]
                .as_str()
                .ok_or_else(|| invalid("Tag value is required"))?;
            if key.chars().count() > 128
                || value.chars().count() > 256
                || key.to_ascii_lowercase().starts_with("aws:")
                || tags.insert(key.into(), value.into()).is_some()
            {
                return Err(invalid("Invalid or duplicate tag"));
            }
        }
    }
    Ok(tags)
}
fn page(
    ctx: &Context,
    action: &str,
    input: &Value,
    values: Vec<Value>,
    field: &str,
) -> Result<Value, Error> {
    let limit = input
        .get("maxResults")
        .map(|v| {
            v.as_u64()
                .filter(|v| *v > 0 && *v <= 1000)
                .ok_or_else(|| invalid("maxResults must be between 1 and 1000"))
        })
        .transpose()?
        .unwrap_or(100) as usize;
    let mut scope = input.clone();
    for key in ["nextToken", "maxResults"] {
        scope.as_object_mut().expect("input").remove(key);
    }
    let scope = format!(
        "{:x}",
        Sha256::digest(format!("{}:{}:{action}:{scope}", ctx.account, ctx.region))
    );
    let bad = || Error::new("InvalidToken", "Invalid or expired pagination token");
    let offset = if let Some(token) = input.get("nextToken") {
        let raw = URL_SAFE_NO_PAD
            .decode(token.as_str().ok_or_else(bad)?)
            .map_err(|_| bad())?;
        let value: Value = serde_json::from_slice(&raw).map_err(|_| bad())?;
        if value["scope"] != scope || value["expires"].as_f64().unwrap_or(0.0) <= now() {
            return Err(bad());
        }
        value["offset"].as_u64().ok_or_else(bad)? as usize
    } else {
        0
    };
    if offset > values.len() {
        return Err(bad());
    }
    let end = (offset + limit).min(values.len());
    let mut result = json!({field:&values[offset..end]});
    if end < values.len() {
        result["nextToken"] = json!(
            URL_SAFE_NO_PAD
                .encode(json!({"scope":scope,"expires":now()+86400.0,"offset":end}).to_string())
        );
    }
    Ok(result)
}
fn configuration(ctx: &Context, input: &Value, document: &mut Value) -> Result<(), Error> {
    if let Some(role) = input.get("roleArn") {
        let prefix = format!("arn:{}:iam::{}:role/", ctx.partition(), ctx.account);
        if !role
            .as_str()
            .is_some_and(|v| v.starts_with(&prefix) && v.len() > prefix.len() && v.len() <= 256)
        {
            return Err(Error::new(
                "InvalidArn",
                "roleArn must identify a role in the machine's account",
            ));
        }
        document["roleArn"] = role.clone();
    }
    if let Some(raw) = input.get("definition") {
        let raw = raw
            .as_str()
            .ok_or_else(|| invalid("definition must be a string"))?;
        definition::validate(raw, document["type"] == "EXPRESS")?;
        document["definition"] = json!(raw);
    }
    if let Some(log) = input.get("loggingConfiguration") {
        document["loggingConfiguration"] = logging::configure(ctx, log)?;
        document["defaultLogging"] = json!(false);
    }
    if let Some(trace) = input.get("tracingConfiguration") {
        if !trace.is_object() {
            return Err(invalid("tracingConfiguration must be an object"));
        }
        let enabled = trace
            .get("enabled")
            .map(|v| {
                v.as_bool()
                    .ok_or_else(|| invalid("enabled must be a boolean"))
            })
            .transpose()?
            .unwrap_or(false);
        // Propagate trace context locally. No X-Ray segments are exported.
        document["tracingConfiguration"] = json!({"enabled": enabled});
    }
    if let Some(encryption) = input.get("encryptionConfiguration") {
        if encryption["type"] != "AWS_OWNED_KEY" {
            return Err(Error::unsupported(
                "Step Functions customer-managed encryption",
            ));
        }
        document["encryptionConfiguration"] = encryption.clone();
    }
    Ok(())
}

/// HTTP dispatch, including the activity worker's bounded long poll.
#[cfg(feature = "discovery")]
pub async fn dispatch_discovered(store: &Store, ctx: &Context, action: &str, input: &Value, services: Option<&crate::discovery::Discovery>) -> Result<Value, Error> {
    let ctx = authorization::resolve(store, ctx, services).await?;
    dispatch(store, &ctx, action, input).await
}

pub async fn dispatch(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if action == "StartSyncExecution" {
        return express::start_sync(store, ctx, input).await;
    }
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(60);
    loop {
        let result = handle(store, ctx, action, input)?;
        if action != "GetActivityTask"
            || result["taskToken"]
                .as_str()
                .is_some_and(|token| !token.is_empty())
            || tokio::time::Instant::now() >= deadline
        {
            return Ok(result);
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
}
pub fn handle(store: &Store, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    if !input.is_object() {
        return Err(invalid("Request must be an object"));
    }
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let result = request(&tx, ctx, action, input)?;
    tx.commit()?;
    Ok(result)
}
pub(crate) fn request(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    authorization::check(db, ctx, action, input)?;
    match action {
        "TestState" => test_state::handle(db, ctx, input),
        "CreateActivity" | "DescribeActivity" | "DeleteActivity" | "ListActivities"
        | "GetActivityTask" => activities::handle(db, ctx, action, input),
        "CreateStateMachine" => {
            let n = required(input, "name")?;
            name(n)?;
            required(input, "definition")?;
            required(input, "roleArn")?;
            let kind = input
                .get("type")
                .and_then(Value::as_str)
                .unwrap_or("STANDARD");
            if input
                .get("type")
                .is_some_and(|value| value != "STANDARD" && value != "EXPRESS")
            {
                return Err(invalid("type must be STANDARD or EXPRESS"));
            }
            let mut doc = json!({"stateMachineArn":arn(ctx,"stateMachine",n),"name":n,"type":kind,"status":"ACTIVE","creationDate":now(),"revisionId":uuid::Uuid::new_v4().to_string(),"versionCount":0,"defaultLogging":true,"loggingConfiguration":{"level":"OFF","includeExecutionData":false},"tracingConfiguration":{"enabled":false},"encryptionConfiguration":{"type":"AWS_OWNED_KEY"}});
            configuration(ctx, input, &mut doc)?;
            let initial_tags = tags(input.get("tags"))?;
            match machine(db, ctx, n) {
                Ok(previous) => {
                    for key in [
                        "definition",
                        "type",
                        "loggingConfiguration",
                        "tracingConfiguration",
                        "encryptionConfiguration",
                    ] {
                        if previous[key] != doc[key] {
                            return Err(Error::new(
                                "StateMachineAlreadyExists",
                                "A different state machine already uses this name",
                            ));
                        }
                    }
                    doc = previous;
                }
                Err(e) if e.code == "StateMachineDoesNotExist" => {
                    db.execute("INSERT INTO stepfunctions_machines(account,region,name,document,tags) VALUES(?1,?2,?3,?4,?5)",params![ctx.account,ctx.region,n,doc.to_string(),serde_json::to_string(&initial_tags)?])?;
                }
                Err(e) => return Err(e),
            }
            let mut result = json!({"stateMachineArn":doc["stateMachineArn"],"creationDate":doc["creationDate"]});
            versions::maybe_publish(db, ctx, input, &mut doc, &mut result)?;
            Ok(result)
        }
        "UpdateStateMachine" => {
            let n = resource(ctx, required(input, "stateMachineArn")?, "stateMachine")?;
            let mut doc = machine(db, ctx, n)?;
            if ![
                "definition",
                "roleArn",
                "loggingConfiguration",
                "tracingConfiguration",
                "encryptionConfiguration",
            ]
            .iter()
            .any(|k| input.get(k).is_some())
            {
                return Err(Error::new(
                    "MissingRequiredParameter",
                    "Supply a state machine update",
                ));
            }
            configuration(ctx, input, &mut doc)?;
            doc["revisionId"] = json!(uuid::Uuid::new_v4().to_string());
            save(db, ctx, &doc)?;
            let mut result = json!({"updateDate":now(),"revisionId":doc["revisionId"]});
            versions::maybe_publish(db, ctx, input, &mut doc, &mut result)?;
            Ok(result)
        }
        "DescribeStateMachine" => {
            let (doc, _, _) =
                versions::resolve(db, ctx, required(input, "stateMachineArn")?, false)?;
            Ok(public(doc))
        }
        "DeleteStateMachine" => {
            let n = resource(ctx, required(input, "stateMachineArn")?, "stateMachine")?;
            if n.contains(':') {
                return Err(Error::new(
                    "InvalidArn",
                    "DeleteStateMachine requires an unqualified ARN",
                ));
            }
            db.execute(
                "DELETE FROM stepfunctions_machines WHERE account=?1 AND region=?2 AND name=?3",
                params![ctx.account, ctx.region, n],
            )?;
            Ok(json!({}))
        }
        "ListStateMachines" => {
            let mut stmt=db.prepare("SELECT document FROM stepfunctions_machines WHERE account=?1 AND region=?2 ORDER BY name")?;
            let mut values = Vec::new();
            for row in
                stmt.query_map(params![ctx.account, ctx.region], |r| r.get::<_, String>(0))?
            {
                let doc: Value = serde_json::from_str(&row?)?;
                values.push(json!({"stateMachineArn":doc["stateMachineArn"],"name":doc["name"],"type":doc["type"],"creationDate":doc["creationDate"]}));
            }
            page(ctx, action, input, values, "stateMachines")
        }
        "ValidateStateMachineDefinition" => {
            if input
                .get("type")
                .is_some_and(|value| value != "STANDARD" && value != "EXPRESS")
            {
                return Err(invalid("type must be STANDARD or EXPRESS"));
            }
            match definition::validate(required(input, "definition")?, input["type"] == "EXPRESS") {
                Ok(_) => Ok(json!({"result":"OK","diagnostics":[],"truncated":false})),
                Err(error) if error.code == "InvalidDefinition" => Ok(
                    json!({"result":"FAIL","diagnostics":[{"severity":"ERROR","code":"INVALID_DEFINITION","message":error.message}],"truncated":false}),
                ),
                Err(error) => Err(error),
            }
        }
        "TagResource" | "UntagResource" | "ListTagsForResource" => {
            if input["resourceArn"]
                .as_str()
                .is_some_and(activities::is_activity)
            {
                return activities::handle(db, ctx, action, input);
            }
            let n = resource(ctx, required(input, "resourceArn")?, "stateMachine")?;
            machine(db, ctx, n)?;
            let saved:String=db.query_row("SELECT tags FROM stepfunctions_machines WHERE account=?1 AND region=?2 AND name=?3",params![ctx.account,ctx.region,n],|r|r.get(0))?;
            let mut values: BTreeMap<String, String> = serde_json::from_str(&saved)?;
            if action == "ListTagsForResource" {
                return Ok(
                    json!({"tags":values.into_iter().map(|(key,value)|json!({"key":key,"value":value})).collect::<Vec<_>>()}),
                );
            }
            if action == "TagResource" {
                values.extend(tags(Some(&input["tags"]))?);
            } else {
                for key in input["tagKeys"]
                    .as_array()
                    .ok_or_else(|| invalid("tagKeys is required"))?
                {
                    values.remove(key.as_str().ok_or_else(|| invalid("Invalid tag key"))?);
                }
            }
            if values.len() > 50 {
                return Err(invalid("At most 50 tags"));
            }
            db.execute("UPDATE stepfunctions_machines SET tags=?4 WHERE account=?1 AND region=?2 AND name=?3",params![ctx.account,ctx.region,n,serde_json::to_string(&values)?])?;
            Ok(json!({}))
        }
        "PublishStateMachineVersion"
        | "DeleteStateMachineVersion"
        | "ListStateMachineVersions"
        | "CreateStateMachineAlias"
        | "UpdateStateMachineAlias"
        | "DescribeStateMachineAlias"
        | "DeleteStateMachineAlias"
        | "ListStateMachineAliases" => versions::handle(db, ctx, action, input),
        "SendTaskSuccess" | "SendTaskFailure" | "SendTaskHeartbeat" => {
            callbacks::handle(db, ctx, action, input)
        }
        "DescribeMapRun" | "ListMapRuns" | "UpdateMapRun" => map_runs::handle(db,ctx,action,input),
        "StartExecution"
        | "RedriveExecution"
        | "DescribeExecution"
        | "ListExecutions"
        | "StopExecution"
        | "GetExecutionHistory"
        | "DescribeStateMachineForExecution" => executions::handle(db, ctx, action, input),
        _ => Err(Error::unsupported(action)),
    }
}

//! Persistent EventBridge buses, rules and durable local target delivery.
use crate::{Context, Error, Store};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
#[cfg(feature = "discovery")]
mod discovered;
mod input;
#[cfg(feature="logs")]
mod bus_logs;
mod archives;
mod partners;
mod endpoints;
pub mod managed;
use crate::event_pattern as pattern;
#[cfg(feature = "discovery")]
pub use discovered::tick as tick_discovered;
mod schedule;
mod targets;
mod connections;
mod destinations;
pub use destinations::tick as tick_api_destinations;
#[cfg(any(feature = "acm", feature = "logs", feature = "s3", feature = "stepfunctions", feature = "ssm", feature = "ecs", feature = "appconfig", feature = "autoscaling", feature = "resourcegroups", feature = "ses", feature = "xray", feature = "ecr", feature = "rds"))]
pub(crate) use targets::route;
pub use targets::tick;

/// Accept an S3 service envelope without changing the public PutEvents contract.
#[doc(hidden)]
pub fn put_s3_event(store: &Store, ctx: &Context, event: &Value) -> Result<Value, Error> {
    if event["source"] != "aws.s3"
        || event["version"] != "0"
        || event["account"] != ctx.account
        || event["region"] != ctx.region
        || !matches!(
            event["detail-type"].as_str(),
            Some("Object Created" | "Object Deleted")
        )
        || uuid::Uuid::parse_str(required(event, "id")?).is_err()
        || chrono::DateTime::parse_from_rfc3339(required(event, "time")?).is_err()
        || !event["detail"]["object"].is_object()
    {
        return Err(invalid("Invalid S3 service event envelope"));
    }
    let bucket = required(&event["detail"]["bucket"], "name")?;
    if event["resources"] != json!([format!("arn:{}:s3:::{bucket}", ctx.partition())]) {
        return Err(invalid("Invalid S3 service event resource"));
    }
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    default_bus(&tx, ctx)?;
    targets::route(&tx, ctx, "default", event, false, 0)?;
    tx.commit()?;
    Ok(json!({}))
}

/// Deliver a retried standalone X-Ray notification once per event ID.
#[doc(hidden)]
pub fn put_xray_event(store: &Store, ctx: &Context, event: &Value) -> Result<Value, Error> {
    let detail = &event["detail"];
    let id = required(event, "id")?;
    let name = required(detail, "GroupName")?;
    let group = required(detail, "GroupARN")?;
    let prefix = format!("arn:{}:xray:{}:{}:group/{name}", ctx.partition(), ctx.region, ctx.account);
    if event["source"] != "aws.xray" || event["version"] != "0"
        || event["account"] != ctx.account || event["region"] != ctx.region
        || event["detail-type"] != "AWS X-Ray Insight Update"
        || uuid::Uuid::parse_str(id).is_err()
        || uuid::Uuid::parse_str(required(detail, "InsightId")?).is_err()
        || chrono::DateTime::parse_from_rfc3339(required(event, "time")?).is_err()
        || !matches!(detail["State"].as_str(), Some("ACTIVE" | "CLOSED"))
        || detail["Category"] != "FAULT" || event["resources"] != json!([group])
        || !(name == "Default" && group == prefix || group.starts_with(&format!("{prefix}/")))
    {
        return Err(invalid("Invalid X-Ray insight update"));
    }
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    tx.execute("DELETE FROM eventbridge_xray_receipts WHERE expires<=?1", [now()])?;
    if tx.execute("INSERT OR IGNORE INTO eventbridge_xray_receipts VALUES(?1,?2,?3,?4)",
        params![ctx.account,ctx.region,id,now()+86400.0])? > 0 {
        default_bus(&tx, ctx)?;
        targets::route(&tx, ctx, "default", event, false, 0)?;
    }
    tx.commit()?;
    Ok(json!({}))
}

/// Receive lifecycle notifications from the standalone RDS process.
#[doc(hidden)]
pub fn put_rds_event(store: &Store, ctx: &Context, event: &Value) -> Result<Value, Error> {
    let detail = &event["detail"];
    let name = required(detail, "SourceIdentifier")?;
    let (resource, kind) = match required(detail, "SourceType")? {
        "DATA_GROUP" if name.starts_with("dg-") => ("data-group", "RDS Data Group Event"),
        "DB_INSTANCE" => ("db", "RDS DB Instance Event"),
        "DB_CLUSTER" => ("cluster", "RDS DB Cluster Event"),
        "SNAPSHOT" => ("snapshot", "RDS DB Snapshot Event"),
        "CLUSTER_SNAPSHOT" => ("cluster-snapshot", "RDS DB Cluster Snapshot Event"),
        "DB_PROXY" => ("db-proxy", "RDS DB Proxy Event"),
        _ => return Err(invalid("Invalid RDS event source")),
    };
    // A proxy ARN uses its immutable resource ID, even when the public name changes.
    let id = if resource == "db-proxy" {
        required(detail, "SourceArn")?.rsplit(':').next()
            .filter(|id| id.starts_with("prx-") && id.len() > 4)
            .ok_or_else(|| invalid("Invalid RDS proxy ARN"))?
    } else {
        name
    };
    let arn = format!("arn:{}:rds:{}:{}:{resource}:{id}", ctx.partition(), ctx.region, ctx.account);
    if event["source"] != "aws.rds" || event["version"] != "0"
        || event["account"] != ctx.account || event["region"] != ctx.region
        || event["detail-type"] != kind
        || uuid::Uuid::parse_str(required(event, "id")?).is_err()
        || chrono::DateTime::parse_from_rfc3339(required(event, "time")?).is_err()
        || detail["SourceArn"] != arn
        || event["resources"] != json!([arn])
        || !required(detail, "EventID")?.starts_with("RDS-EVENT-")
    {
        return Err(invalid("Invalid RDS lifecycle event"));
    }
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    default_bus(&tx, ctx)?;
    targets::route(&tx, ctx, "default", event, false, 0)?;
    tx.commit()?;
    Ok(json!({}))
}

/// Receive Parameter Store change metadata from an independent SSM owner.
#[doc(hidden)]
pub fn put_ssm_event(store: &Store, ctx: &Context, event: &Value) -> Result<Value, Error> {
    let detail = &event["detail"];
    let name = required(detail,"name")?;
    if event["source"]!="aws.ssm" || event["version"]!="0" || event["account"]!=ctx.account || event["region"]!=ctx.region
        || event["detail-type"]!="Parameter Store Change" || uuid::Uuid::parse_str(required(event,"id")?).is_err()
        || chrono::DateTime::parse_from_rfc3339(required(event,"time")?).is_err()
        || !matches!(detail["operation"].as_str(),Some("Create"|"Update"|"Delete"|"LabelParameterVersion"|"UnlabelParameterVersion"))
        || !matches!(detail["type"].as_str(),Some("String"|"StringList"|"SecureString"))
        || event["resources"]!=json!([format!("arn:{}:ssm:{}:{}:parameter/{}",ctx.partition(),ctx.region,ctx.account,name.trim_start_matches('/'))])
        || detail.as_object().is_none_or(|d|d.keys().any(|key|!matches!(key.as_str(),"operation"|"name"|"type"|"description"|"label"|"labels"|"fromVersion"|"toVersion"))) {
        return Err(invalid("Invalid SSM service event envelope"));
    }
    let mut db=store.lock()?;
    let tx=db.transaction()?;
    default_bus(&tx,ctx)?;
    targets::route(&tx,ctx,"default",event,false,0)?;
    tx.commit()?;
    Ok(json!({}))
}

/// Receive an immutable Standard workflow status envelope from local service IPC.
#[doc(hidden)]
pub fn put_stepfunctions_event(store: &Store, ctx: &Context, event: &Value) -> Result<Value, Error> {
    let detail = &event["detail"];
    let execution = required(detail, "executionArn")?;
    let machine = required(detail, "stateMachineArn")?;
    let prefix = format!("arn:{}:states:{}:{}:",ctx.partition(),ctx.region,ctx.account);
    let machine_name = machine.strip_prefix(&format!("{prefix}stateMachine:"))
        .filter(|v| !v.is_empty() && !v.contains(':'))
        .ok_or_else(|| invalid("Invalid Step Functions service event machine"))?;
    let name = required(detail, "name")?;
    if event["source"] != "aws.states" || event["version"] != "0"
        || event["account"] != ctx.account || event["region"] != ctx.region
        || event["detail-type"] != "Step Functions Execution Status Change"
        || uuid::Uuid::parse_str(required(event,"id")?).is_err()
        || chrono::DateTime::parse_from_rfc3339(required(event,"time")?).is_err()
        || execution != format!("{prefix}execution:{machine_name}:{name}")
        || event["resources"] != json!([execution])
        || !matches!(detail["status"].as_str(),Some("RUNNING"|"SUCCEEDED"|"FAILED"|"ABORTED"|"TIMED_OUT"|"PENDING_REDRIVE"))
        || !detail["startDate"].is_number() {
        return Err(invalid("Invalid Step Functions service event envelope"));
    }
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    default_bus(&tx,ctx)?;
    targets::route(&tx,ctx,"default",event,false,0)?;
    tx.commit()?;
    Ok(json!({}))
}

/// Receive a scoped ECS state change or pause-hook notification from another service.
#[doc(hidden)]
pub fn put_ecs_hook_event(store: &Store, ctx: &Context, event: &Value) -> Result<Value, Error> {
    let detail = &event["detail"];
    let prefix = format!("arn:{}:ecs:{}:{}:",ctx.partition(),ctx.region,ctx.account);
    if matches!(event["detail-type"].as_str(), Some("ECS Task State Change" | "ECS Container Instance State Change")) {
        let (kind,field) = if event["detail-type"] == "ECS Task State Change" {
            ("task","taskArn")
        } else {
            ("container-instance","containerInstanceArn")
        };
        let cluster = required(detail,"clusterArn")?.strip_prefix(&format!("{prefix}cluster/"))
            .filter(|v| !v.is_empty() && !v.contains('/')).ok_or_else(|| invalid("Invalid ECS task cluster"))?;
        if event["source"] != "aws.ecs" || event["version"] != "0" || event["account"] != ctx.account || event["region"] != ctx.region
            || uuid::Uuid::parse_str(required(event,"id")?).is_err()
            || chrono::DateTime::parse_from_rfc3339(required(event,"time")?).is_err()
            || required(detail,field)?.strip_prefix(&format!("{prefix}{kind}/{cluster}/")).is_none_or(|id| uuid::Uuid::parse_str(id).is_err())
            || event["resources"] != json!([detail[field]]) {
            return Err(invalid("Invalid ECS state change envelope"));
        }
    } else {
        let service = required(detail,"serviceArn")?.strip_prefix(&format!("{prefix}service/"))
            .filter(|v| v.split_once('/').is_some_and(|(cluster,name)| !cluster.is_empty() && !name.is_empty() && !name.contains('/')))
            .ok_or_else(|| invalid("Invalid ECS hook service ARN"))?;
        let cluster = service.split('/').next().expect("cluster");
        if event["source"] != "aws.ecs" || event["version"] != "0" || event["account"] != ctx.account || event["region"] != ctx.region
            || event["detail-type"] != "ECS Hook State Change" || detail["hookType"] != "PAUSE"
            || uuid::Uuid::parse_str(required(event,"id")?).is_err()
            || chrono::DateTime::parse_from_rfc3339(required(event,"time")?).is_err()
            || chrono::DateTime::parse_from_rfc3339(required(detail,"expiresAt")?).is_err()
            || chrono::DateTime::parse_from_rfc3339(required(detail,"updatedAt")?).is_err()
            || detail["clusterArn"] != format!("{prefix}cluster/{cluster}")
            || required(detail,"serviceDeploymentArn")?.strip_prefix(&format!("{prefix}service-deployment/{service}/")).is_none_or(str::is_empty)
            || !matches!(detail["eventName"].as_str(), Some("HOOK_AWAITING_ACTION" | "HOOK_SUCCEEDED" | "HOOK_FAILED" | "HOOK_TIMED_OUT")) {
            return Err(invalid("Invalid ECS hook event envelope"));
        }
        required(detail,"hookId")?;
    }
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    default_bus(&tx,ctx)?;
    targets::route(&tx,ctx,"default",event,false,0)?;
    tx.commit()?;
    Ok(json!({}))
}

/// Accept Pipes events without allowing other reserved sources through public PutEvents.
#[doc(hidden)]
pub fn put_pipe_events(store: &Store, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    default_bus(&tx, ctx)?;
    let result = put_events(&tx, ctx, input, 0, true)?;
    tx.commit()?;
    Ok(result)
}

fn invalid(message: impl Into<String>) -> Error {
    Error::new("ValidationException", message)
}
fn missing() -> Error {
    Error::new(
        "ResourceNotFoundException",
        "The specified EventBridge resource does not exist",
    )
}
fn now() -> f64 {
    chrono::Utc::now().timestamp_millis() as f64 / 1000.0
}
fn required<'a>(input: &'a Value, key: &str) -> Result<&'a str, Error> {
    input[key]
        .as_str()
        .filter(|v| !v.is_empty())
        .ok_or_else(|| invalid(format!("{key} is required")))
}
fn name(value: &str, maximum: usize) -> Result<(), Error> {
    if value.is_empty()
        || value.len() > maximum
        || !value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b".-_".contains(&b))
    {
        Err(invalid(
            "Names must contain letters, digits, hyphens, underscores or periods",
        ))
    } else {
        Ok(())
    }
}
fn arn(ctx: &Context, resource: &str) -> String {
    format!(
        "arn:{}:events:{}:{}:{resource}",
        ctx.partition(),
        ctx.region,
        ctx.account
    )
}
fn bus_name(ctx: &Context, value: Option<&Value>) -> Result<String, Error> {
    let raw = value
        .map(|v| v.as_str().ok_or_else(|| invalid("Invalid event bus name")))
        .transpose()?
        .unwrap_or("default");
    let prefix = arn(ctx, "event-bus/");
    let selected = if raw.starts_with("arn:") {
        raw.strip_prefix(&prefix).ok_or_else(missing)?
    } else {
        raw
    };
    if selected.starts_with("aws.partner/") {partners::valid_name(selected)?;} else {name(selected, 256)?;}
    Ok(selected.into())
}
pub(crate) fn default_bus(db: &Connection, ctx: &Context) -> Result<(), Error> {
    let document = json!({"Name":"default","Arn":arn(ctx,"event-bus/default"),"CreationTime":now(),"LastModifiedTime":now()});
    db.execute("INSERT OR IGNORE INTO eventbridge_buses(account,region,name,document,tags) VALUES(?1,?2,'default',?3,'{}')",params![ctx.account,ctx.region,document.to_string()])?;
    Ok(())
}
fn bus(db: &Connection, ctx: &Context, name: &str) -> Result<Value, Error> {
    let doc: String = db
        .query_row(
            "SELECT document FROM eventbridge_buses WHERE account=?1 AND region=?2 AND name=?3",
            params![ctx.account, ctx.region, name],
            |r| r.get(0),
        )
        .optional()?
        .ok_or_else(missing)?;
    Ok(serde_json::from_str(&doc)?)
}
fn rule(db: &Connection, ctx: &Context, bus: &str, name: &str) -> Result<Value, Error> {
    let doc: String = db.query_row("SELECT document FROM eventbridge_rules WHERE account=?1 AND region=?2 AND bus=?3 AND name=?4",params![ctx.account,ctx.region,bus,name],|r|r.get(0)).optional()?.ok_or_else(missing)?;
    Ok(serde_json::from_str(&doc)?)
}
fn tags(input: Option<&Value>) -> Result<BTreeMap<String, String>, Error> {
    let Some(input) = input else {
        return Ok(BTreeMap::new());
    };
    let values = input
        .as_array()
        .filter(|v| v.len() <= 50)
        .ok_or_else(|| invalid("At most 50 tags are allowed"))?;
    let mut result = BTreeMap::new();
    for tag in values {
        let key = required(tag, "Key")?;
        let value = tag["Value"]
            .as_str()
            .ok_or_else(|| invalid("Tag Value is required"))?;
        if key.chars().count() > 128
            || key.to_lowercase().starts_with("aws:")
            || value.chars().count() > 256
            || result.insert(key.into(), value.into()).is_some()
        {
            return Err(invalid("Invalid or duplicate tag"));
        }
    }
    Ok(result)
}
fn page(
    ctx: &Context,
    action: &str,
    input: &Value,
    values: Vec<Value>,
    field: &str,
) -> Result<Value, Error> {
    let limit = input
        .get("Limit")
        .map(|v| {
            v.as_u64()
                .filter(|v| *v > 0 && *v <= 100)
                .map(|v| v as usize)
                .ok_or_else(|| invalid("Limit must be between 1 and 100"))
        })
        .transpose()?
        .unwrap_or(100);
    let mut filters = input.clone();
    filters.as_object_mut().expect("input").remove("NextToken");
    filters.as_object_mut().expect("input").remove("Limit");
    let scope = format!(
        "{:x}",
        Sha256::digest(
            json!([ctx.account, ctx.region, action, filters])
                .to_string()
                .as_bytes()
        )
    );
    let offset = if let Some(token) = input.get("NextToken") {
        let token: Value = serde_json::from_slice(
            &URL_SAFE_NO_PAD
                .decode(token.as_str().ok_or_else(|| invalid("Invalid NextToken"))?)
                .map_err(|_| invalid("Invalid NextToken"))?,
        )
        .map_err(|_| invalid("Invalid NextToken"))?;
        if token["scope"] != scope {
            return Err(invalid("NextToken does not belong to this request"));
        }
        token["offset"]
            .as_u64()
            .and_then(|v| usize::try_from(v).ok())
            .ok_or_else(|| invalid("Invalid NextToken"))?
    } else {
        0
    };
    let more = values.len().saturating_sub(offset) > limit;
    let mut result = json!({field:values.into_iter().skip(offset).take(limit).collect::<Vec<_>>()});
    if more {
        result["NextToken"] =
            json!(URL_SAFE_NO_PAD.encode(json!({"scope":scope,"offset":offset+limit}).to_string()));
    }
    Ok(result)
}
fn description(input: &Value, result: &mut Value) -> Result<(), Error> {
    if let Some(value) = input.get("Description") {
        if !value.as_str().is_some_and(|v| v.len() <= 512) {
            return Err(invalid("Description must be at most 512 bytes"));
        }
        result["Description"] = value.clone();
    }
    Ok(())
}
fn unsupported_bus_fields(input: &Value) -> Result<(), Error> {
    for field in [
        "KmsKeyIdentifier",
        "DeadLetterConfig",
    ] {
        if input.get(field).is_some() {
            return Err(Error::unsupported(&format!("EventBridge bus {field}")));
        }
    }
    Ok(())
}
fn log_config(input: &Value, document: &mut Value) -> Result<(), Error> {
    let mut config = document.get("LogConfig").cloned()
        .unwrap_or_else(|| json!({"Level":"OFF","IncludeDetail":"NONE"}));
    if let Some(value) = input.get("LogConfig") {
        let fields = value.as_object().ok_or_else(|| invalid("LogConfig must be an object"))?;
        for (key, value) in fields {
            let valid = match key.as_str() {
                "Level" => value.as_str().is_some_and(|v| matches!(v, "OFF" | "ERROR" | "INFO" | "TRACE")),
                "IncludeDetail" => value.as_str().is_some_and(|v| matches!(v, "NONE" | "FULL")),
                _ => continue,
            };
            if !valid {
                return Err(invalid(&format!("Invalid LogConfig {key}")));
            }
            config[key] = value.clone();
        }
    }
    document["LogConfig"] = config;
    Ok(())
}
pub fn handle(store: &Store, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    if !input.is_object() {
        return Err(invalid("Input must be an object"));
    }
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let result = dispatch(&tx, ctx, action, input)?;
    tx.commit()?;
    Ok(result)
}
pub(crate) fn dispatch(db: &Connection, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    default_bus(db, ctx)?;
    partners::expire(db, ctx)?;
    match action {
        "CreateConnection" | "UpdateConnection" | "DescribeConnection" | "DeleteConnection" | "DeauthorizeConnection" | "ListConnections" => connections::handle(db,ctx,action,input),
        "CreateApiDestination" | "UpdateApiDestination" | "DescribeApiDestination" | "DeleteApiDestination" | "ListApiDestinations" => destinations::handle(db,ctx,action,input),
        "CreateEndpoint"|"UpdateEndpoint"|"DeleteEndpoint"|"DescribeEndpoint"|"ListEndpoints"=>endpoints::handle(db,ctx,action,input),
        "CreatePartnerEventSource"|"DeletePartnerEventSource"|"DescribePartnerEventSource"|"ListPartnerEventSources"|"ListPartnerEventSourceAccounts"|"DescribeEventSource"|"ListEventSources"|"ActivateEventSource"|"DeactivateEventSource"=>partners::handle(db,ctx,action,input),
        "PutPartnerEvents"=>put_events_inner(db,ctx,input,0,false,true),
        "CreateArchive" | "DescribeArchive" | "ListArchives" | "UpdateArchive" | "DeleteArchive" | "StartReplay" | "DescribeReplay" | "ListReplays" | "CancelReplay" => archives::handle(db,ctx,action,input),
        "CreateEventBus" | "UpdateEventBus" => {
            unsupported_bus_fields(input)?;
            let selected = if action == "CreateEventBus" {
                let n = required(input, "Name")?;
                if input.get("EventSourceName").is_some() {partners::valid_name(n)?;} else {name(n, 256)?;}
                n.to_owned()
            } else {
                bus_name(ctx, input.get("Name"))?
            };
            let mut document = if action == "CreateEventBus" {
                if bus(db, ctx, &selected).is_ok() {
                    return Err(Error::new(
                        "ResourceAlreadyExistsException",
                        "Event bus already exists",
                    ));
                }
                json!({"Name":selected,"Arn":arn(ctx,&format!("event-bus/{selected}")),"CreationTime":now(),"LastModifiedTime":now()})
            } else {
                bus(db, ctx, &selected)?
            };
            if action=="CreateEventBus" && input.get("EventSourceName").is_some() {partners::associate(db,ctx,input)?;}
            description(input, &mut document)?;
            log_config(input, &mut document)?;
            document["LastModifiedTime"] = json!(now());
            let initial_tags = tags(input.get("Tags"))?;
            db.execute("INSERT INTO eventbridge_buses(account,region,name,document,tags) VALUES(?1,?2,?3,?4,?5) ON CONFLICT(account,region,name) DO UPDATE SET document=excluded.document",params![ctx.account,ctx.region,selected,document.to_string(),serde_json::to_string(&initial_tags)?])?;
            if action == "CreateEventBus" {
                let mut result = json!({"EventBusArn":document["Arn"],"LogConfig":document["LogConfig"]});
                if let Some(v) = document.get("Description") {
                    result["Description"] = v.clone();
                }
                Ok(result)
            } else {
                let mut result = json!({"Arn":document["Arn"],"Name":document["Name"],"LogConfig":document["LogConfig"]});
                if let Some(value) = document.get("Description") {
                    result["Description"] = value.clone();
                }
                Ok(result)
            }
        }
        "DescribeEventBus" => {
            let mut document = bus(db, ctx, &bus_name(ctx, input.get("Name"))?)?;
            log_config(&json!({}), &mut document)?;
            Ok(document)
        },
        "DeleteEventBus" => {
            let selected = bus_name(ctx, Some(&json!(required(input, "Name")?)))?;
            if selected == "default" {
                return Err(invalid("The default event bus cannot be deleted"));
            }
            let count: i64 = db.query_row(
                "SELECT count(*) FROM eventbridge_rules WHERE account=?1 AND region=?2 AND bus=?3",
                params![ctx.account, ctx.region, selected],
                |r| r.get(0),
            )?;
            if count > 0 {
                return Err(invalid("Delete all rules before deleting the event bus"));
            }
            if endpoints::referenced(db,ctx,&selected)? {return Err(invalid("Delete endpoints referencing this bus before deleting the bus"));}
            partners::detached(db,ctx,&selected)?;
            db.execute(
                "DELETE FROM eventbridge_buses WHERE account=?1 AND region=?2 AND name=?3",
                params![ctx.account, ctx.region, selected],
            )?;
            Ok(json!({}))
        }
        "ListEventBuses" => {
            let prefix = input
                .get("NamePrefix")
                .map(|v| v.as_str().ok_or_else(|| invalid("Invalid NamePrefix")))
                .transpose()?
                .unwrap_or("");
            let mut stmt=db.prepare("SELECT document FROM eventbridge_buses WHERE account=?1 AND region=?2 ORDER BY name")?;
            let mut values = Vec::new();
            for row in
                stmt.query_map(params![ctx.account, ctx.region], |r| r.get::<_, String>(0))?
            {
                let mut value: Value = serde_json::from_str(&row?)?;
                if value["Name"].as_str().expect("name").starts_with(prefix) {
                    value.as_object_mut().unwrap().remove("LogConfig");
                    values.push(value);
                }
            }
            page(ctx, action, input, values, "EventBuses")
        }
        "PutRule" => {
            let selected = bus_name(ctx, input.get("EventBusName"))?;
            bus(db, ctx, &selected)?;
            let n = required(input, "Name")?;
            name(n, 64)?;
            if input.get("EventPattern").is_none() && input.get("ScheduleExpression").is_none() {
                return Err(invalid(
                    "A rule requires EventPattern or ScheduleExpression",
                ));
            }
            if input.get("EventPattern").is_some() {
                pattern::parse(required(input, "EventPattern")?)?;
            }
            if input.get("ScheduleExpression").is_some() {
                if selected != "default" {
                    return Err(invalid("Scheduled rules require the default event bus"));
                }
                let expression = required(input, "ScheduleExpression")?;
                if expression.len() > 256 {
                    return Err(invalid("Invalid ScheduleExpression"));
                }
                crate::aws_schedule::Schedule::parse(expression)?;
            }
            let state = input
                .get("State")
                .map(|v| {
                    v.as_str()
                        .filter(|v| {
                            matches!(
                                *v,
                                "ENABLED"
                                    | "DISABLED"
                                    | "ENABLED_WITH_ALL_CLOUDTRAIL_MANAGEMENT_EVENTS"
                            )
                        })
                        .ok_or_else(|| invalid("Invalid rule State"))
                })
                .transpose()?
                .unwrap_or("ENABLED");
            let path = if selected == "default" {
                format!("rule/{n}")
            } else {
                format!("rule/{selected}/{n}")
            };
            if input.get("ScheduleExpression").is_some()
                && state == "ENABLED_WITH_ALL_CLOUDTRAIL_MANAGEMENT_EVENTS"
            {
                return Err(invalid("Scheduled rules support only ENABLED or DISABLED"));
            }
            let previous = match rule(db, ctx, &selected, n) {
                Ok(v) => Some(v),
                Err(e) if e.code == "ResourceNotFoundException" => None,
                Err(e) => return Err(e),
            };
            if let Some(previous) = &previous { managed::protected(previous, false)?; }
            let mut document =
                json!({"Name":n,"Arn":arn(ctx,&path),"EventBusName":selected,"State":state});
            for key in ["EventPattern", "ScheduleExpression"] {
                if let Some(value) = input.get(key) {
                    document[key] = value.clone();
                }
            }
            description(input, &mut document)?;
            if let Some(role) = input.get("RoleArn") {
                targets::role(ctx, role)?;
                document["RoleArn"] = role.clone();
            }
            let initial_tags = tags(input.get("Tags"))?;
            db.execute("INSERT INTO eventbridge_rules(account,region,bus,name,document,tags) VALUES(?1,?2,?3,?4,?5,?6) ON CONFLICT(account,region,bus,name) DO UPDATE SET document=excluded.document",params![ctx.account,ctx.region,selected,n,document.to_string(),serde_json::to_string(&initial_tags)?])?;
            schedule::update(db, ctx, &document, previous.as_ref())?;
            Ok(json!({"RuleArn":document["Arn"]}))
        }
        "DescribeRule" | "EnableRule" | "DisableRule" | "DeleteRule" => {
            let selected = bus_name(ctx, input.get("EventBusName"))?;
            bus(db, ctx, &selected)?;
            let n = required(input, "Name")?;
            let mut document = match rule(db, ctx, &selected, n) {
                Ok(v) => v,
                Err(e) if action == "DeleteRule" && e.code == "ResourceNotFoundException" => {
                    return Ok(json!({}));
                }
                Err(e) => return Err(e),
            };
            if action == "DescribeRule" {
                return Ok(document);
            }
            managed::protected(&document, action == "DeleteRule" && input["Force"] == true)?;
            if action == "DeleteRule" {
                let count:i64=db.query_row("SELECT count(*) FROM eventbridge_targets WHERE account=?1 AND region=?2 AND bus=?3 AND rule=?4",params![ctx.account,ctx.region,selected,n],|r|r.get(0))?;
                if count > 0 {
                    return Err(invalid("Remove all targets before deleting the rule"));
                }
                db.execute("DELETE FROM eventbridge_rules WHERE account=?1 AND region=?2 AND bus=?3 AND name=?4",params![ctx.account,ctx.region,selected,n])?;
            } else {
                let previous = document.clone();
                document["State"] = json!(if action == "EnableRule" {
                    "ENABLED"
                } else {
                    "DISABLED"
                });
                db.execute("UPDATE eventbridge_rules SET document=?5 WHERE account=?1 AND region=?2 AND bus=?3 AND name=?4",params![ctx.account,ctx.region,selected,n,document.to_string()])?;
                schedule::update(db, ctx, &document, Some(&previous))?;
            }
            Ok(json!({}))
        }
        "ListRules" | "ListRuleNamesByTarget" => {
            let selected = bus_name(ctx, input.get("EventBusName"))?;
            bus(db, ctx, &selected)?;
            let prefix = input
                .get("NamePrefix")
                .map(|v| v.as_str().ok_or_else(|| invalid("Invalid NamePrefix")))
                .transpose()?
                .unwrap_or("");
            let target = if action == "ListRuleNamesByTarget" {
                Some(required(input, "TargetArn")?)
            } else {
                None
            };
            let mut stmt=db.prepare("SELECT name,document FROM eventbridge_rules r WHERE account=?1 AND region=?2 AND bus=?3 AND (?4 IS NULL OR EXISTS(SELECT 1 FROM eventbridge_targets t WHERE t.account=r.account AND t.region=r.region AND t.bus=r.bus AND t.rule=r.name AND json_extract(t.document,'$.Arn')=?4)) ORDER BY name")?;
            let mut values = Vec::new();
            for row in stmt.query_map(params![ctx.account, ctx.region, selected, target], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
            })? {
                let (n, document) = row?;
                if n.starts_with(prefix) {
                    values.push(if target.is_some() {
                        json!(n)
                    } else {
                        serde_json::from_str(&document)?
                    });
                }
            }
            page(
                ctx,
                action,
                input,
                values,
                if target.is_some() {
                    "RuleNames"
                } else {
                    "Rules"
                },
            )
        }
        "PutTargets" | "RemoveTargets" | "ListTargetsByRule" => {
            targets::handle(db, ctx, action, input)
        }
        "PutEvents" => put_events(db, ctx, input, 0, false),
        "TestEventPattern" => {
            let pattern = pattern::parse(required(input, "EventPattern")?)?;
            let event: Value = serde_json::from_str(required(input, "Event")?)
                .map_err(|_| invalid("Event must be valid JSON"))?;
            if !event.is_object() {
                return Err(invalid("Event must be an object"));
            }
            Ok(json!({"Result":pattern::matches(&pattern,&event)}))
        }
        "TagResource" | "UntagResource" | "ListTagsForResource" => {
            tag_resource(db, ctx, action, input)
        }
        "PutPermission" | "RemovePermission" => permission(db, ctx, action, input),
        _ => Err(Error::unsupported(action)),
    }
}
fn tag_resource(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let resource = required(input, "ResourceARN")?;
    for table in ["eventbridge_buses", "eventbridge_rules"] {
        let saved:Option<(i64,String)>=db.query_row(&format!("SELECT rowid,tags FROM {table} WHERE account=?1 AND region=?2 AND json_extract(document,'$.Arn')=?3"),params![ctx.account,ctx.region,resource],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
        if let Some((id, saved)) = saved {
            let mut values: BTreeMap<String, String> = serde_json::from_str(&saved)?;
            if action == "ListTagsForResource" {
                return Ok(
                    json!({"Tags":values.into_iter().map(|(k,v)|json!({"Key":k,"Value":v})).collect::<Vec<_>>()}),
                );
            }
            if table=="eventbridge_rules" {
                let document:String=db.query_row("SELECT document FROM eventbridge_rules WHERE rowid=?1",[id],|r|r.get(0))?;
                managed::protected(&serde_json::from_str(&document)?,false)?;
            }
            if action == "TagResource" {
                if input.get("Tags").is_none() {
                    return Err(invalid("Tags is required"));
                }
                values.extend(tags(input.get("Tags"))?);
                if values.len() > 50 {
                    return Err(invalid("At most 50 tags are allowed"));
                }
            } else {
                for key in input["TagKeys"]
                    .as_array()
                    .filter(|v| v.len() <= 50)
                    .ok_or_else(|| invalid("Invalid TagKeys"))?
                {
                    values.remove(key.as_str().ok_or_else(|| invalid("Invalid tag key"))?);
                }
            }
            db.execute(
                &format!("UPDATE {table} SET tags=?2 WHERE rowid=?1"),
                params![id, serde_json::to_string(&values)?],
            )?;
            return Ok(json!({}));
        }
    }
    Err(missing())
}
fn permission(db: &Connection, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    let selected = bus_name(ctx, input.get("EventBusName"))?;
    let mut document = bus(db, ctx, &selected)?;
    let mut policy: Value = document["Policy"]
        .as_str()
        .map(serde_json::from_str)
        .transpose()?
        .unwrap_or(json!({"Version":"2012-10-17","Statement":[]}));
    if action == "PutPermission" {
        if let Some(source) = input.get("Policy") {
            if ["StatementId", "Action", "Principal", "Condition"]
                .iter()
                .any(|k| input.get(*k).is_some())
            {
                return Err(invalid(
                    "Policy cannot be combined with individual permission fields",
                ));
            }
            policy = serde_json::from_str(
                source
                    .as_str()
                    .ok_or_else(|| invalid("Policy must be JSON text"))?,
            )
            .map_err(|_| invalid("Invalid policy JSON"))?;
            if !policy["Statement"].is_array() {
                return Err(invalid("Policy Statement must be an array"));
            }
        } else {
            let sid = required(input, "StatementId")?;
            name(sid, 64)?;
            let principal = required(input, "Principal")?;
            if principal != "*"
                && !(principal.len() == 12 && principal.bytes().all(|b| b.is_ascii_digit()))
            {
                return Err(invalid("Principal must be an account ID or *"));
            }
            if required(input, "Action")? != "events:PutEvents" {
                return Err(invalid("Only events:PutEvents is supported"));
            }
            let mut statement = json!({"Sid":sid,"Effect":"Allow","Principal":{"AWS":if principal=="*"{"*".into()}else{format!("arn:{}:iam::{principal}:root",ctx.partition())}},"Action":"events:PutEvents","Resource":document["Arn"]});
            if let Some(condition) = input.get("Condition") {
                if required(condition, "Type")? != "StringEquals"
                    || required(condition, "Key")? != "aws:PrincipalOrgID"
                {
                    return Err(invalid("Unsupported permission condition"));
                }
                statement["Condition"] =
                    json!({"StringEquals":{"aws:PrincipalOrgID":required(condition,"Value")?}});
            }
            let statements = policy["Statement"]
                .as_array_mut()
                .ok_or_else(|| invalid("Invalid saved policy"))?;
            statements.retain(|v| v["Sid"] != sid);
            statements.push(statement);
        }
        if policy.to_string().len() > 10240 {
            return Err(Error::new(
                "PolicyLengthExceededException",
                "Event bus policy exceeds 10 KiB",
            ));
        }
        document["Policy"] = json!(policy.to_string());
    } else {
        let all = input
            .get("RemoveAllPermissions")
            .map(|v| {
                v.as_bool()
                    .ok_or_else(|| invalid("RemoveAllPermissions must be Boolean"))
            })
            .transpose()?
            .unwrap_or(false);
        if all {
            document.as_object_mut().expect("bus").remove("Policy");
        } else {
            let sid = required(input, "StatementId")?;
            let statements = policy["Statement"]
                .as_array_mut()
                .ok_or_else(|| invalid("Invalid policy"))?;
            let before = statements.len();
            statements.retain(|v| v["Sid"] != sid);
            if statements.len() == before {
                return Err(missing());
            }
            if statements.is_empty() {
                document.as_object_mut().expect("bus").remove("Policy");
            } else {
                document["Policy"] = json!(policy.to_string());
            }
        }
    }
    db.execute(
        "UPDATE eventbridge_buses SET document=?4 WHERE account=?1 AND region=?2 AND name=?3",
        params![ctx.account, ctx.region, selected, document.to_string()],
    )?;
    Ok(json!({}))
}
pub(crate) fn put_events(
    db: &Connection,
    ctx: &Context,
    input: &Value,
    chain_depth: u32,
    from_pipes: bool,
) -> Result<Value, Error> {
    put_events_inner(db,ctx,input,chain_depth,from_pipes,false)
}
fn put_events_inner(db:&Connection,ctx:&Context,input:&Value,chain_depth:u32,from_pipes:bool,partner:bool)->Result<Value,Error> {
    if input.get("EndpointId").is_some() {
        return endpoints::publish(db,ctx,input,chain_depth,from_pipes);
    }
    let entries = input["Entries"]
        .as_array()
        .filter(|v| !v.is_empty() && v.len() <= if partner {20} else {10})
        .ok_or_else(|| invalid("Invalid event entry count"))?;
    if partner && !entries.iter().any(|entry| ["Source","DetailType","Detail"].iter().all(|key|entry[*key].as_str().is_some_and(|v|!v.is_empty()))) {
        return Err(invalid("At least one event must include Source, DetailType and Detail"));
    }
    let size: usize = entries
        .iter()
        .map(|e| {
            ["Source", "DetailType", "Detail", "TraceHeader"]
                .iter()
                .filter_map(|k| e[*k].as_str())
                .map(str::len)
                .sum::<usize>()
                + e["Resources"].as_array().map_or(0, |v| {
                    v.iter().filter_map(Value::as_str).map(str::len).sum()
                })
                + if e.get("Time").is_some() { 14 } else { 0 }
        })
        .sum();
    if size > 1024 * 1024 {
        return Err(invalid("Event entries exceed 1 MiB"));
    }
    let mut results = Vec::new();
    let mut failed = 0;
    let request = uuid::Uuid::new_v4().to_string();
    for entry in entries {
        let prepared = (|| {
            let source = required(entry, "Source")
                .map_err(|_| Error::new("InvalidArgument", "Source is required"))?;
            if source.starts_with("aws.") && !partner && !(from_pipes && source == "aws.pipes") {
                return Err(Error::new(
                    "NotAuthorizedForSourceException",
                    "Custom events cannot use AWS service sources",
                ));
            }
            let kind = required(entry, "DetailType")
                .map_err(|_| Error::new("InvalidArgument", "DetailType is required"))?;
            if partner && kind.len()>128 {return Err(Error::new("InvalidArgument","DetailType exceeds 128 characters"));}
            let detail: Value = serde_json::from_str(
                required(entry, "Detail")
                    .map_err(|_| Error::new("InvalidArgument", "Detail is required"))?,
            )
            .map_err(|_| Error::new("MalformedDetail", "Detail must be a JSON object"))?;
            if !detail.is_object() {
                return Err(Error::new(
                    "MalformedDetail",
                    "Detail must be a JSON object",
                ));
            }
            let resources = entry.get("Resources").cloned().unwrap_or(json!([]));
            if !resources
                .as_array()
                .is_some_and(|v| v.iter().all(Value::is_string))
            {
                return Err(Error::new("InvalidArgument", "Resources must be strings"));
            }
            let time = entry
                .get("Time")
                .map(|v| {
                    v.as_f64()
                        .filter(|v| v.is_finite())
                        .ok_or_else(|| Error::new("InvalidArgument", "Invalid Time"))
                })
                .transpose()?
                .unwrap_or(now());
            let time = chrono::DateTime::from_timestamp_millis((time * 1000.0) as i64)
                .ok_or_else(|| Error::new("InvalidArgument", "Invalid Time"))?;
            let (destination, deliver, bus) = if partner {
                let (destination,active)=partners::destination(db,ctx,source)?;
                (destination,active,source.to_owned())
            } else {
                let bus=bus_name(ctx,entry.get("EventBusName"))?;
                if bus.starts_with("aws.partner/") {return Err(Error::new("NotAuthorizedForSourceException","Use PutPartnerEvents for partner buses"));}
                (ctx.clone(),true,bus)
            };
            let id = uuid::Uuid::new_v4().to_string();
            let event = json!({"version":"0","id":id,"source":source,"account":destination.account,"time":time.to_rfc3339_opts(chrono::SecondsFormat::Secs,true),"region":ctx.region,"resources":resources,"detail-type":kind,"detail":detail});
            Ok::<_, Error>((destination, deliver, bus, id, event))
        })();
        match prepared {
            Ok((destination, deliver, selected, id, event)) => {
                if deliver {targets::route_selected(db, &destination, &selected, &event, false, chain_depth,None,Some(&request))?;}
                results.push(json!({"EventId":id}));
            }
            Err(error) => {
                #[cfg(feature="logs")]
                if !partner && let Ok(selected)=bus_name(ctx,entry.get("EventBusName")) {
                    bus_logs::rejected(db,ctx,&selected,entry,&request,&error);
                }
                failed += 1;
                results.push(json!({"ErrorCode":error.code,"ErrorMessage":error.message}));
            }
        }
    }
    Ok(json!({"FailedEntryCount":failed,"Entries":results}))
}

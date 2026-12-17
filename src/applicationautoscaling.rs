//! Persistent Application Auto Scaling for ECS services and MSK broker storage.
mod kafka;
#[cfg(feature = "discovery")]
mod role;
#[cfg(feature = "discovery")]
pub use role::reconcile as reconcile_roles;
mod capacity;
#[cfg(feature="discovery")]
pub use capacity::tick as tick_capacity;
mod policies;
mod predictive;
#[cfg(feature = "cloudwatch")]
pub(crate) use policies::execute_policy;
mod alarms;
pub use alarms::execute as execute_alarm_actions;
#[cfg(feature = "discovery")]
pub use alarms::{
    cleanup as cleanup_alarms, execute_discovered as execute_alarm_actions_discovered,
    handle as handle_discovered, updates as update_alarms,
};
mod schedules;
use crate::{Context, Error, Store};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use rusqlite::{Connection, OptionalExtension, params};
pub use schedules::tick;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

const DIMENSION: &str = "ecs:service:DesiredCount";
const PRINCIPAL: &str = "ecs.application-autoscaling.amazonaws.com";
const ROLE: &str = "AWSServiceRoleForApplicationAutoScaling_ECSService";
fn now() -> f64 {
    chrono::Utc::now().timestamp_millis() as f64 / 1000.0
}
fn invalid(message: impl Into<String>) -> Error {
    Error::new("ValidationException", message)
}
fn missing() -> Error {
    Error::new("ObjectNotFoundException", "Scalable target does not exist")
}
fn required<'a>(input: &'a Value, field: &str) -> Result<&'a str, Error> {
    input[field]
        .as_str()
        .filter(|v| !v.is_empty())
        .ok_or_else(|| invalid(format!("{field} is required")))
}
fn scope(input: &Value, dimension_required: bool) -> Result<(), Error> {
    let dimension = match required(input, "ServiceNamespace")? {
        "ecs" => DIMENSION,
        "kafka" => kafka::DIMENSION,
        _ => {
            return Err(invalid(
                "Only ecs and kafka service namespaces are supported",
            ));
        }
    };
    if (dimension_required || input.get("ScalableDimension").is_some())
        && input["ScalableDimension"] != dimension
    {
        return Err(invalid("ScalableDimension does not match ServiceNamespace"));
    }
    Ok(())
}
fn validate_resource(namespace: &str, resource: &str) -> Result<(), Error> {
    if namespace == "kafka" {
        kafka::name(resource)?;
    } else {
        parts(resource)?;
    }
    Ok(())
}
fn resource_scope(resource: &str) -> (&'static str, &'static str) {
    if resource.starts_with("arn:") {
        ("kafka", kafka::DIMENSION)
    } else {
        ("ecs", DIMENSION)
    }
}
fn parts(resource: &str) -> Result<(&str, &str), Error> {
    let fields: Vec<_> = resource.split('/').collect();
    if fields.len() != 3
        || fields[0] != "service"
        || fields[1..].iter().any(|s| {
            s.is_empty()
                || s.len() > 255
                || !s
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"_-".contains(&b))
        })
    {
        return Err(invalid(
            "ResourceId must identify service/cluster-name/service-name",
        ));
    }
    Ok((fields[1], fields[2]))
}
#[cfg(feature = "ecs")]
fn local_service(db: &Connection, ctx: &Context, resource: &str) -> Result<Value, Error> {
    let (cluster, name) = parts(resource)?;
    let cluster = format!(
        "arn:{}:ecs:{}:{}:cluster/{cluster}",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    let (document, _) = crate::ecs::services::load(db, ctx, &cluster, name).map_err(|error| {
        if error.status.is_server_error() {
            error
        } else {
            invalid("ECS service does not exist in this account and region")
        }
    })?;
    if document["status"] != "ACTIVE" {
        return Err(invalid("ECS service is not active"));
    }
    Ok(document)
}
#[cfg(not(feature = "ecs"))]
fn local_service(_db: &Connection, _ctx: &Context, _resource: &str) -> Result<Value, Error> {
    Err(Error::unsupported("ECS scaling requires the ECS module"))
}
fn service(db: &Connection,ctx: &Context,resource: &str) -> Result<Value,Error> {
    if let Some(service)=capacity::service(db,ctx,resource)? {return Ok(service)};
    local_service(db,ctx,resource)
}
fn load(db: &Connection, ctx: &Context, resource: &str) -> Result<Value, Error> {
    let value:Option<String>=db.query_row("SELECT document FROM application_scaling_targets WHERE account=?1 AND region=?2 AND resource=?3",params![ctx.account,ctx.region,resource],|r|r.get(0)).optional()?;
    Ok(serde_json::from_str(&value.ok_or_else(missing)?)?)
}
fn tags(value: &Value) -> Result<Value, Error> {
    let values = value
        .as_object()
        .filter(|v| v.len() <= 50)
        .ok_or_else(|| invalid("Tags must contain at most 50 key/value pairs"))?;
    if values.iter().any(|(key, value)| {
        key.is_empty()
            || key.chars().count() > 128
            || key.to_ascii_lowercase().starts_with("aws:")
            || value.as_str().is_none_or(|v| v.chars().count() > 256)
    }) {
        return Err(invalid("Invalid tag key or value"));
    }
    Ok(value.clone())
}
fn capacity(value: &Value, field: &str) -> Result<u64, Error> {
    let (min, max) = if value["ServiceNamespace"] == "kafka" {
        (1, 16384)
    } else {
        (0, 10000)
    };
    value[field]
        .as_u64()
        .filter(|v| (min..=max).contains(v))
        .ok_or_else(|| invalid(format!("{field} must be between {min} and {max}")))
}
fn page(
    ctx: &Context,
    action: &str,
    input: &Value,
    field: &str,
    values: Vec<Value>,
) -> Result<Value, Error> {
    let limit = input
        .get("MaxResults")
        .map_or(Some(50), Value::as_u64)
        .filter(|v| (1..=50).contains(v))
        .ok_or_else(|| invalid("MaxResults must be between 1 and 50"))? as usize;
    let mut filters = input.clone();
    filters.as_object_mut().expect("input").remove("MaxResults");
    filters.as_object_mut().expect("input").remove("NextToken");
    let scope = format!(
        "{:x}",
        Sha256::digest(format!("{}:{}:{action}:{filters}", ctx.account, ctx.region))
    );
    let bad = || Error::new("InvalidNextTokenException", "Invalid pagination token");
    let start = if let Some(token) = input.get("NextToken") {
        let token: Value = serde_json::from_slice(
            &URL_SAFE_NO_PAD
                .decode(token.as_str().ok_or_else(bad)?)
                .map_err(|_| bad())?,
        )
        .map_err(|_| bad())?;
        if token["scope"] != scope {
            return Err(bad());
        }
        token["offset"]
            .as_u64()
            .filter(|v| *v <= values.len() as u64)
            .ok_or_else(bad)? as usize
    } else {
        0
    };
    let end = (start + limit).min(values.len());
    let mut result = json!({field:values[start..end]});
    if end < values.len() {
        result["NextToken"] =
            json!(URL_SAFE_NO_PAD.encode(json!({"scope":scope,"offset":end}).to_string()));
    }
    Ok(result)
}

/// Handle the AWS JSON Application Auto Scaling API.
pub fn handle(store: &Store, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    handle_bound(store, ctx, action, input, false, None, None)
}

fn registration(
    db: &Connection,
    ctx: &Context,
    input: &Value,
    observation: Option<&Value>,
    owner: Option<&str>,
) -> Result<(Value, Value, u64, Option<(String, String)>), Error> {
    if !input.is_object() {
        return Err(invalid("Expected a JSON object"));
    }
    scope(input, true)?;
    let resource = required(input, "ResourceId")?;
    let namespace = required(input, "ServiceNamespace")?;
    validate_resource(namespace, resource)?;
    let is_kafka = namespace == "kafka";
    let desired = if let Some(view) = observation {
        (if is_kafka {
            &view["VolumeSize"]
        } else {
            &view["Service"]["desiredCount"]
        })
        .as_u64()
        .ok_or_else(|| Error::internal("Invalid capacity observation"))?
    } else if is_kafka {
        kafka::capacity(db, ctx, resource)?
    } else {
        service(db, ctx, resource)?["desiredCount"]
            .as_u64()
            .expect("service capacity")
    };
    let (principal, role_name) = if is_kafka {
        (kafka::PRINCIPAL, kafka::ROLE)
    } else {
        (PRINCIPAL, ROLE)
    };
    let previous:Option<(String,String)>=db.query_row("SELECT document,tags FROM application_scaling_targets WHERE account=?1 AND region=?2 AND resource=?3",params![ctx.account,ctx.region,resource],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    let exists = previous.is_some();
    let role = format!(
        "arn:{}:iam::{}:role/aws-service-role/{principal}/{role_name}",
        ctx.partition(),
        ctx.account
    );
    let (mut document, mut saved_tags) = match previous.as_ref() {
        Some((document, tags)) => (
            serde_json::from_str::<Value>(document)?,
            serde_json::from_str::<Value>(tags)?,
        ),
        None => (
            json!({"ServiceNamespace":namespace,"ResourceId":resource,"ScalableDimension":input["ScalableDimension"],"RoleARN":role,"CreationTime":now(),"ScalableTargetARN":format!("arn:{}:application-autoscaling:{}:{}:scalable-target/{}",ctx.partition(),ctx.region,ctx.account,uuid::Uuid::new_v4().simple()),"SuspendedState":{"DynamicScalingInSuspended":false,"DynamicScalingOutSuspended":false,"ScheduledScalingSuspended":false}}),
            json!({}),
        ),
    };
    if !exists && let Some(owner) = owner {
        document["ScalableTargetARN"] = json!(owner);
    }
    for field in ["MinCapacity", "MaxCapacity"] {
        if let Some(value) = input.get(field) {
            document[field] = value.clone();
        }
    }
    let min = capacity(&document, "MinCapacity")?;
    let max = capacity(&document, "MaxCapacity")?;
    if min > max {
        return Err(invalid("MinCapacity cannot exceed MaxCapacity"));
    }
    if input.get("RoleARN").is_some_and(|v| v != &role) {
        return Err(invalid(
            "Scaling uses its Application Auto Scaling service-linked role",
        ));
    }
    if let Some(state) = input.get("SuspendedState") {
        let state = state
            .as_object()
            .ok_or_else(|| invalid("Invalid SuspendedState"))?;
        for (key, value) in state {
            if document["SuspendedState"].get(key).is_none() || !value.is_boolean() {
                return Err(invalid("Invalid SuspendedState"));
            }
            document["SuspendedState"][key] = value.clone();
        }
    }
    if let Some(value) = input.get("Tags") {
        let value = tags(value)?;
        if exists && value != saved_tags && !value.as_object().expect("tags").is_empty() {
            return Err(invalid(
                "Use TagResource to update an existing target's tags",
            ));
        }
        if !exists {
            saved_tags = value;
        }
    }
    if is_kafka && max < desired {
        return Err(invalid(
            "MaxCapacity cannot be smaller than the current MSK storage size",
        ));
    }
    Ok((document, saved_tags, desired, previous))
}

fn handle_bound(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
    discovery: bool,
    observation: Option<&Value>,
    role: Option<&(String, Option<(String, String)>)>,
) -> Result<Value, Error> {
    if !input.is_object() {
        return Err(invalid("Expected a JSON object"));
    }
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let result = match action {
        "GetPredictiveScalingForecast" => predictive::handle(&tx,ctx,input)?,
        "PutScalingPolicy" | "DeleteScalingPolicy" | "DescribeScalingPolicies" => {
            policies::handle(&tx, ctx, action, input, discovery)?
        }
        "PutScheduledAction" | "DeleteScheduledAction" | "DescribeScheduledActions" => {
            schedules::handle(&tx, ctx, action, input)?
        }
        "RegisterScalableTarget" => {
            let (document, saved_tags, desired, previous) =
                registration(&tx, ctx, input, observation, role.map(|v| v.0.as_str()))?;
            if let Some((_, expected)) = role
                && &previous != expected
            {
                return Err(Error::new(
                    "ConcurrentUpdateException",
                    "The scaling target changed during IAM admission; retry registration",
                ));
            }
            let exists = previous.is_some();
            let resource = required(input, "ResourceId")?;
            let is_kafka = input["ServiceNamespace"] == "kafka";
            let min = capacity(&document, "MinCapacity")?;
            let max = capacity(&document, "MaxCapacity")?;
            #[cfg(feature = "iam")]
            if !tx.query_row("SELECT EXISTS(SELECT 1 FROM application_scaling_roles WHERE arn=?1)",[required(&document,"ScalableTargetARN")?],|r|r.get::<_,bool>(0))? {
                crate::iam::ensure_service_linked_role(&tx, ctx, if is_kafka {kafka::PRINCIPAL} else {PRINCIPAL}, None)?;
            }
            tx.execute("INSERT INTO application_scaling_targets(account,region,resource,arn,document,tags) VALUES(?1,?2,?3,?4,?5,?6) ON CONFLICT(account,region,resource) DO UPDATE SET document=excluded.document,tags=excluded.tags",params![ctx.account,ctx.region,resource,required(&document,"ScalableTargetARN")?,document.to_string(),saved_tags.to_string()])?;
            if let Some(view)=observation {
                capacity::bind(&tx,ctx,resource,required(&document,"ScalableTargetARN")?,exists,view)?;
            }
            let bounded = desired.clamp(min, max);
            if desired != bounded {
                let cause = "RegisterScalableTarget adjusted the service to its capacity bounds";
                if is_kafka {
                    kafka::resize(&tx, ctx, resource, bounded, cause, 0.0)?;
                } else {
                    scale(&tx, ctx, resource, bounded, cause)?;
                }
            }

            json!({"ScalableTargetARN":document["ScalableTargetARN"]})
        }
        "DeregisterScalableTarget" => {
            scope(input, true)?;
            let resource = required(input, "ResourceId")?;
            validate_resource(required(input, "ServiceNamespace")?, resource)?;
            load(&tx, ctx, resource)?;
            policies::remove_target_actions(&tx, ctx, resource)?;
            capacity::remove(&tx,ctx,resource)?;
            tx.execute("DELETE FROM application_scaling_targets WHERE account=?1 AND region=?2 AND resource=?3",params![ctx.account,ctx.region,resource])?;
            json!({})
        }
        "DescribeScalableTargets" | "DescribeScalingActivities" => {
            scope(input, false)?;
            let mut ids = Vec::new();
            if let Some(values) = input.get("ResourceIds") {
                let values = values
                    .as_array()
                    .filter(|v| !v.is_empty() && v.len() <= 50)
                    .ok_or_else(|| invalid("ResourceIds must contain 1 to 50 IDs"))?;
                for value in values {
                    let id = value
                        .as_str()
                        .ok_or_else(|| invalid("Invalid ResourceId"))?;
                    validate_resource(required(input, "ServiceNamespace")?, id)?;
                    ids.push(id);
                }
            }
            if let Some(value) = input.get("ResourceId") {
                let id = value
                    .as_str()
                    .ok_or_else(|| invalid("Invalid ResourceId"))?;
                validate_resource(required(input, "ServiceNamespace")?, id)?;
                ids.push(id);
            }
            if input
                .get("IncludeNotScaledActivities")
                .is_some_and(|v| !v.is_boolean())
            {
                return Err(invalid("IncludeNotScaledActivities must be a boolean"));
            }
            let targets = action == "DescribeScalableTargets";
            let sql = if targets {
                "SELECT resource,document FROM application_scaling_targets WHERE account=?1 AND region=?2 ORDER BY resource"
            } else {
                "SELECT resource,document FROM application_scaling_activities WHERE account=?1 AND region=?2 ORDER BY json_extract(document,'$.StartTime') DESC,id"
            };
            let mut stmt = tx.prepare(sql)?;
            let mut values = Vec::new();
            for row in stmt.query_map(params![ctx.account, ctx.region], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
            })? {
                let (resource, document) = row?;
                if ids.is_empty() || ids.contains(&resource.as_str()) {
                    let document: Value = serde_json::from_str(&document)?;
                    if document["ServiceNamespace"] != input["ServiceNamespace"] {
                        continue;
                    }
                    if targets
                        || input["IncludeNotScaledActivities"] == true
                        || document.get("NotScaledReasons").is_none()
                    {
                        values.push(document);
                    }
                }
            }
            page(
                ctx,
                action,
                input,
                if targets {
                    "ScalableTargets"
                } else {
                    "ScalingActivities"
                },
                values,
            )?
        }
        "TagResource" | "UntagResource" | "ListTagsForResource" => {
            let arn = required(input, "ResourceARN")?;
            let saved:Option<String>=tx.query_row("SELECT tags FROM application_scaling_targets WHERE account=?1 AND region=?2 AND arn=?3",params![ctx.account,ctx.region,arn],|r|r.get(0)).optional()?;
            let mut saved: Value = serde_json::from_str(&saved.ok_or_else(missing)?)?;
            if action == "ListTagsForResource" {
                json!({"Tags":saved})
            } else {
                if action == "TagResource" {
                    saved
                        .as_object_mut()
                        .expect("tags")
                        .extend(tags(&input["Tags"])?.as_object().expect("tags").clone());
                    tags(&saved)?;
                } else {
                    let keys = input["TagKeys"]
                        .as_array()
                        .filter(|v| v.len() <= 50)
                        .ok_or_else(|| invalid("TagKeys must contain at most 50 keys"))?;
                    for key in keys {
                        saved
                            .as_object_mut()
                            .expect("tags")
                            .remove(key.as_str().ok_or_else(|| invalid("Invalid tag key"))?);
                    }
                }
                tx.execute("UPDATE application_scaling_targets SET tags=?4 WHERE account=?1 AND region=?2 AND arn=?3",params![ctx.account,ctx.region,arn,saved.to_string()])?;
                json!({})
            }
        }
        _ => return Err(Error::unsupported(action)),
    };
    tx.commit()?;
    Ok(result)
}

fn scale(db: &Connection,ctx: &Context,resource: &str,desired: u64,cause: &str) -> Result<(),Error> {
    if capacity::scale(db,ctx,resource,desired,cause,0.0)? {return Ok(())};
    local_scale(db,ctx,resource,desired,cause)
}

#[cfg(feature = "ecs")]
fn local_scale(
    db: &Connection,
    ctx: &Context,
    resource: &str,
    desired: u64,
    cause: &str,
) -> Result<(), Error> {
    let (cluster, name) = parts(resource)?;
    crate::ecs::services::handle(
        db,
        ctx,
        "ScaleService",
        &json!({"cluster":cluster,"service":name,"desiredCount":desired}),
        &[],
        true, // Task admission checks discovery before starting new containers.
        None,
        None,
    )?;
    activity(
        db,
        ctx,
        resource,
        json!({"Description":format!("Setting desired count to {desired}."),"Cause":cause,"StatusCode":"Successful","StatusMessage":"ECS desired count updated"}),
    ).map(|_| ())
}

#[cfg(not(feature = "ecs"))]
fn local_scale(
    _db: &Connection,
    _ctx: &Context,
    _resource: &str,
    _desired: u64,
    _cause: &str,
) -> Result<(), Error> {
    Err(Error::unsupported("ECS scaling requires the ECS module"))
}

fn activity(
    db: &Connection,
    ctx: &Context,
    resource: &str,
    mut document: Value,
) -> Result<String, Error> {
    let id = uuid::Uuid::new_v4().to_string();
    let time = now();
    let (namespace, dimension) = resource_scope(resource);
    document.as_object_mut().expect("activity").extend(json!({"ActivityId":id,"ServiceNamespace":namespace,"ResourceId":resource,"ScalableDimension":dimension,"StartTime":time,"EndTime":time}).as_object().expect("fields").clone());
    if document["StatusCode"]=="InProgress" {document.as_object_mut().expect("activity").remove("EndTime");}
    db.execute("INSERT INTO application_scaling_activities(id,account,region,resource,document) VALUES(?1,?2,?3,?4,?5)",params![id,ctx.account,ctx.region,resource,document.to_string()])?;
    Ok(id)
}

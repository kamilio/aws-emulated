//! Persistent Cloud Map namespaces, service registrations and DNS discovery.
mod dns;
pub mod ecs;
#[cfg(feature = "discovery")]
mod gateway;
#[cfg(feature = "discovery")]
pub use gateway::instances as gateway_instances;
#[cfg(feature = "discovery")]
pub use gateway::registry as ecs_registry;
pub(crate) mod remote;
#[cfg(feature = "discovery")]
pub use remote::{deliver, refresh_health};
pub(crate) mod instances;
pub(crate) mod limits;
mod namespaces;
mod services;
mod wire;
use crate::{Context, Error, Store};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
pub use wire::{http, is_request, respond, router};
#[cfg(feature = "discovery")]
pub use wire::http_discovered;

fn invalid(message: impl Into<String>) -> Error {
    Error::new("InvalidInput", message)
}
fn missing(kind: &str) -> Error {
    let mut error = Error::new(
        &format!("{kind}NotFound"),
        format!("{kind} does not exist in this account and region"),
    );
    error.status = axum::http::StatusCode::NOT_FOUND;
    error
}
fn required<'a>(input: &'a Value, key: &str) -> Result<&'a str, Error> {
    input[key]
        .as_str()
        .filter(|v| !v.is_empty())
        .ok_or_else(|| invalid(format!("{key} is required")))
}
fn now() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_secs_f64()
}
fn identifier(prefix: &str) -> String {
    format!(
        "{prefix}-{}",
        &uuid::Uuid::new_v4().simple().to_string()[..16]
    )
}
fn arn(ctx: &Context, kind: &str, id: &str) -> String {
    format!(
        "arn:{}:servicediscovery:{}:{}:{kind}/{id}",
        ctx.partition(),
        ctx.region,
        ctx.account
    )
}
fn resource_id<'a>(ctx: &Context, kind: &str, value: &'a str) -> Result<&'a str, Error> {
    if value.starts_with("arn:") {
        value
            .strip_prefix(&arn(ctx, kind, ""))
            .filter(|v| !v.is_empty() && !v.contains('/'))
            .ok_or_else(|| {
                missing(if kind == "namespace" {
                    "Namespace"
                } else {
                    "Service"
                })
            })
    } else {
        Ok(value)
    }
}
pub(crate) fn namespace(db: &Connection, ctx: &Context, id: &str) -> Result<Value, Error> {
    let id = resource_id(ctx, "namespace", id)?;
    let saved: Option<String> = db
        .query_row(
            "SELECT document FROM discovery_namespaces WHERE account=?1 AND region=?2 AND id=?3",
            params![ctx.account, ctx.region, id],
            |r| r.get(0),
        )
        .optional()?;
    let mut doc: Value = serde_json::from_str(&saved.ok_or_else(|| missing("Namespace"))?)?;
    doc["ServiceCount"] = json!(db.query_row(
        "SELECT count(*) FROM discovery_services WHERE namespace=?1",
        [id],
        |r| r.get::<_, i64>(0)
    )?);
    Ok(doc)
}
pub(crate) fn service(db: &Connection, ctx: &Context, id: &str) -> Result<Value, Error> {
    let id = resource_id(ctx, "service", id)?;
    let saved:Option<String>=db.query_row("SELECT s.document FROM discovery_services s JOIN discovery_namespaces n ON n.id=s.namespace WHERE n.account=?1 AND n.region=?2 AND s.id=?3",params![ctx.account,ctx.region,id],|r|r.get(0)).optional()?;
    let mut doc: Value = serde_json::from_str(&saved.ok_or_else(|| missing("Service"))?)?;
    doc["InstanceCount"] = json!(db.query_row(
        "SELECT count(*) FROM discovery_instances WHERE service=?1",
        [id],
        |r| r.get::<_, i64>(0)
    )?);
    Ok(doc)
}
fn description(input: &Value, doc: &mut Value) -> Result<(), Error> {
    if let Some(value) = input.get("Description") {
        if value.as_str().is_none_or(|v| v.chars().count() > 1024) {
            return Err(invalid(
                "Description must be a string of at most 1024 characters",
            ));
        }
        doc["Description"] = value.clone();
    }
    Ok(())
}
fn tags(value: &Value) -> Result<Value, Error> {
    let mut result = std::collections::BTreeMap::new();
    let values = if value.is_null() {
        &[][..]
    } else {
        value
            .as_array()
            .ok_or_else(|| invalid("Tags must be an array"))?
            .as_slice()
    };
    for entry in values {
        let key = required(entry, "Key")?;
        let value = entry
            .get("Value")
            .map(|v| v.as_str().ok_or_else(|| invalid("Invalid tag value")))
            .transpose()?
            .unwrap_or("");
        if key.chars().count() > 128
            || value.chars().count() > 256
            || key.to_ascii_lowercase().starts_with("aws:")
            || result.insert(key, value).is_some()
        {
            return Err(invalid("Invalid or duplicate tag"));
        }
    }
    if result.len() > 50 {
        return Err(Error::new(
            "TooManyTagsException",
            "At most 50 tags are supported",
        ));
    }
    Ok(json!(
        result
            .into_iter()
            .map(|(key, value)| json!({"Key":key,"Value":value}))
            .collect::<Vec<_>>()
    ))
}
fn operation(db: &Connection, ctx: &Context, kind: &str, targets: Value) -> Result<Value, Error> {
    let id = identifier("op");
    let time = now();
    let doc = json!({"Id":id,"OwnerAccount":ctx.account,"Type":kind,"Status":"SUCCESS","CreateDate":time,"UpdateDate":time,"Targets":targets});
    db.execute(
        "INSERT INTO discovery_operations(id,account,region,document) VALUES(?1,?2,?3,?4)",
        params![id, ctx.account, ctx.region, doc.to_string()],
    )?;
    Ok(json!({"OperationId":id}))
}
fn page(
    ctx: &Context,
    action: &str,
    input: &Value,
    field: &str,
    values: Vec<Value>,
    max: u64,
) -> Result<Value, Error> {
    let count = input
        .get("MaxResults")
        .map(|v| {
            v.as_u64()
                .filter(|n| *n > 0 && *n <= max)
                .ok_or_else(|| invalid("Invalid MaxResults"))
        })
        .transpose()?
        .unwrap_or(max) as usize;
    let mut query = input.clone();
    let map = query
        .as_object_mut()
        .ok_or_else(|| invalid("Expected request object"))?;
    map.remove("NextToken");
    map.remove("MaxResults");
    let scope = json!([ctx.account, ctx.region, action, query]);
    let after = if let Some(token) = input.get("NextToken") {
        let bytes = URL_SAFE_NO_PAD
            .decode(token.as_str().ok_or_else(|| invalid("Invalid NextToken"))?)
            .map_err(|_| invalid("Invalid NextToken"))?;
        let token: Value =
            serde_json::from_slice(&bytes).map_err(|_| invalid("Invalid NextToken"))?;
        if token["scope"] != scope {
            return Err(invalid("NextToken belongs to another query"));
        }
        required(&token, "after")?.to_owned()
    } else {
        String::new()
    };
    let mut values = values
        .into_iter()
        .filter(|v| v["Id"].as_str().unwrap_or_default() > after.as_str())
        .collect::<Vec<_>>();
    values.sort_by(|a, b| a["Id"].as_str().cmp(&b["Id"].as_str()));
    let more = values.len() > count;
    values.truncate(count);
    let mut output = json!({field:values});
    if more {
        output["NextToken"]=json!(URL_SAFE_NO_PAD.encode(json!({"scope":scope,"after":output[field].as_array().expect("page").last().expect("page")["Id"]}).to_string()));
    }
    Ok(output)
}
fn owner(ctx: &Context, input: &Value) -> Result<(), Error> {
    if input.get("OwnerAccount").is_some_and(|v| v != &ctx.account) {
        return Err(Error::unsupported("Cross-account Cloud Map discovery"));
    }
    Ok(())
}
#[cfg(any(feature = "ec2", feature = "discovery"))]
fn ec2_error(error: Error) -> Error {
    if error.code == "InvalidInstanceID.NotFound" {
        invalid("EC2 instance not found or missing a private IPv4 address")
    } else {
        error
    }
}

/// Handle a Cloud Map action in the selected local account and region.
pub fn handle(store: &Store, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    handle_with_ec2(store, ctx, action, input, None)
}

fn handle_with_ec2(
    store: &Store, ctx: &Context, action: &str, input: &Value, remote_ip: Option<&Value>,
) -> Result<Value, Error> {
    if matches!(action, "DiscoverInstances" | "DiscoverInstancesRevision") {
        store
            .discovery_limits
            .lock()
            .map_err(|_| Error::internal("Cloud Map rate limit lock poisoned"))?
            .check(&ctx.account, &ctx.region, action, std::time::Instant::now())?;
    }
    if !input.is_object() {
        return Err(invalid("Expected request object"));
    }
    owner(ctx, input)?;
    let token = input
        .get("CreatorRequestId")
        .or_else(|| input.get("UpdaterRequestId"));
    let token = token
        .map(|v| {
            v.as_str()
                .filter(|v| !v.is_empty() && v.len() <= 64)
                .ok_or_else(|| invalid("Invalid idempotency request ID"))
        })
        .transpose()?;
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    if let Some(token) = token {
        let saved:Option<(String,String)>=tx.query_row("SELECT input,output FROM discovery_requests WHERE account=?1 AND region=?2 AND action=?3 AND token=?4",params![ctx.account,ctx.region,action,token],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
        if let Some((previous, output)) = saved {
            if serde_json::from_str::<Value>(&previous)? != *input {
                return Err(Error::new(
                    "DuplicateRequest",
                    "Request ID was already used with different parameters",
                ));
            }
            return Ok(serde_json::from_str(&output)?);
        }
    }
    // Resolve only after checking idempotency. Save the original request for retries.
    let output = if action == "RegisterInstance" && input["Attributes"].get("AWS_EC2_INSTANCE_ID").is_some() {
        let attrs = &input["Attributes"];
        let id = required(attrs, "AWS_EC2_INSTANCE_ID")?;
        if attrs.as_object().is_none_or(|values| values.keys().any(|key| {
            !matches!(key.as_str(), "AWS_EC2_INSTANCE_ID" | "AWS_INIT_HEALTH_STATUS")
        })) {
            return Err(invalid("Only AWS_INIT_HEALTH_STATUS can accompany AWS_EC2_INSTANCE_ID"));
        }
        let svc = service(&tx, ctx, required(input, "ServiceId")?)?;
        if namespace(&tx, ctx, required(&svc, "NamespaceId")?)?["Type"] != "HTTP" {
            return Err(invalid("AWS_EC2_INSTANCE_ID requires an HTTP namespace"));
        }
        let mut resolved = input.clone();
        let address = match remote_ip {
            Some(value) => value.clone(),
            #[cfg(feature = "ec2")]
            None => crate::ec2_catalog::instance_private_ip(&tx, ctx, id).map_err(ec2_error)?,
            #[cfg(not(feature = "ec2"))]
            None => return Err(Error::new("ServiceDisabled", format!("EC2 is required to resolve {id}"))),
        };
        resolved["Attributes"]["AWS_INSTANCE_IPV4"] = json!(required(&address, "PrivateIpAddress")?);
        dispatch(&tx, ctx, action, &resolved)?
    } else {
        dispatch(&tx, ctx, action, input)?
    };
    if action == "RegisterInstance" {
        // An explicit API replacement takes ownership from the ECS scheduler.
        let sid = resource_id(ctx, "service", required(input, "ServiceId")?)?;
        tx.execute(
            "DELETE FROM discovery_ecs_instances WHERE service=?1 AND id=?2",
            params![sid, required(input, "InstanceId")?],
        )?;
    }
    if let Some(token) = token {
        tx.execute("INSERT INTO discovery_requests(account,region,action,token,input,output) VALUES(?1,?2,?3,?4,?5,?6)",params![ctx.account,ctx.region,action,token,input.to_string(),output.to_string()])?;
    }
    tx.commit()?;
    Ok(output)
}

pub(crate) fn dispatch(db: &Connection, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    let before = remote::before(db, ctx, action, input)?;
    let output = match action {
        "CreateHttpNamespace"
        | "CreatePrivateDnsNamespace"
        | "CreatePublicDnsNamespace"
        | "GetNamespace"
        | "DeleteNamespace"
        | "ListNamespaces"
        | "UpdateHttpNamespace"
        | "UpdatePrivateDnsNamespace"
        | "UpdatePublicDnsNamespace" => namespaces::handle(db, ctx, action, input)?,
        "CreateService"
        | "GetService"
        | "DeleteService"
        | "UpdateService"
        | "ListServices"
        | "GetServiceAttributes"
        | "UpdateServiceAttributes"
        | "DeleteServiceAttributes" => services::handle(db, ctx, action, input)?,
        "RegisterInstance"
        | "DeregisterInstance"
        | "GetInstance"
        | "ListInstances"
        | "GetInstancesHealthStatus"
        | "UpdateInstanceCustomHealthStatus"
        | "DiscoverInstances"
        | "DiscoverInstancesRevision" => instances::handle(db, ctx, action, input)?,
        "GetOperation" => {
            let value:Option<String>=db.query_row("SELECT document FROM discovery_operations WHERE account=?1 AND region=?2 AND id=?3",params![ctx.account,ctx.region,required(input,"OperationId")?],|r|r.get(0)).optional()?;
            json!({"Operation":serde_json::from_str::<Value>(&value.ok_or_else(||missing("Operation"))?)?})
        }
        "ListOperations" => {
            let mut statement=db.prepare("SELECT document FROM discovery_operations WHERE account=?1 AND region=?2 ORDER BY id")?;
            let values = statement
                .query_map(params![ctx.account, ctx.region], |r| r.get::<_, String>(0))?
                .map(|r| Ok(serde_json::from_str::<Value>(&r?)?))
                .collect::<Result<Vec<_>, Error>>()?;
            page(
                ctx,
                action,
                input,
                "Operations",
                filter(
                    values,
                    input,
                    &[
                        ("NAMESPACE_ID", "/Targets/NAMESPACE"),
                        ("SERVICE_ID", "/Targets/SERVICE"),
                        ("STATUS", "/Status"),
                        ("TYPE", "/Type"),
                        ("UPDATE_DATE", "/UpdateDate"),
                    ],
                )?,
                100,
            )?
        }
        "ListTagsForResource" | "TagResource" | "UntagResource" => {
            let resource = required(input, "ResourceARN")?;
            let (table, doc) = if resource.starts_with(&arn(ctx, "namespace", "")) {
                ("discovery_namespaces", namespace(db, ctx, resource)?)
            } else {
                ("discovery_services", service(db, ctx, resource)?)
            };
            let id = required(&doc, "Id")?;
            let saved: String = db.query_row(
                &format!("SELECT tags FROM {table} WHERE id=?1"),
                [id],
                |r| r.get(0),
            )?;
            let mut current: Vec<Value> = serde_json::from_str(&saved)?;
            if action == "ListTagsForResource" {
                json!({"Tags":current})
            } else {
                if action == "TagResource" {
                    for value in tags(&input["Tags"])?.as_array().expect("tags") {
                        current.retain(|v| v["Key"] != value["Key"]);
                        current.push(value.clone());
                    }
                } else {
                    let keys = input["TagKeys"]
                        .as_array()
                        .filter(|v| v.iter().all(Value::is_string))
                        .ok_or_else(|| invalid("Invalid TagKeys"))?;
                    current.retain(|v| !keys.contains(&v["Key"]));
                }
                let tags = tags(&json!(current))?;
                db.execute(
                    &format!("UPDATE {table} SET tags=?2 WHERE id=?1"),
                    params![id, tags.to_string()],
                )?;
                json!({})
            }
        }
        _ => return Err(Error::unsupported(action)),
    };
    remote::after(db, ctx, action, &output, before)?;
    Ok(output)
}

fn filter(
    mut values: Vec<Value>,
    input: &Value,
    fields: &[(&str, &str)],
) -> Result<Vec<Value>, Error> {
    if let Some(filters) = input.get("Filters") {
        for filter in filters
            .as_array()
            .ok_or_else(|| invalid("Filters must be an array"))?
        {
            let name = required(filter, "Name")?;
            let path = fields
                .iter()
                .find(|(n, _)| *n == name)
                .map(|(_, p)| *p)
                .ok_or_else(|| invalid("Unsupported filter name"))?;
            let options = filter["Values"]
                .as_array()
                .filter(|v| !v.is_empty() && v.iter().all(Value::is_string))
                .ok_or_else(|| invalid("Invalid filter values"))?;
            let condition = filter
                .get("Condition")
                .map(|v| {
                    v.as_str()
                        .ok_or_else(|| invalid("Invalid filter condition"))
                })
                .transpose()?
                .unwrap_or("EQ");
            let allowed = match condition {
                "EQ" => name != "UPDATE_DATE" && options.len() == 1,
                "IN" => {
                    matches!(name, "STATUS" | "TYPE")
                        && fields.iter().any(|(n, _)| *n == "UPDATE_DATE")
                }
                "BEGINS_WITH" => {
                    matches!(name, "TYPE" | "NAME" | "HTTP_NAME")
                        && fields.iter().any(|(n, _)| *n == "HTTP_NAME")
                        && options.len() == 1
                }
                "BETWEEN" => name == "UPDATE_DATE" && options.len() == 2,
                _ => false,
            };
            if !allowed {
                return Err(invalid("Invalid filter condition"));
            }
            if name == "RESOURCE_OWNER" {
                match options[0].as_str() {
                    Some("SELF") => {}
                    Some("OTHER_ACCOUNTS") => values.clear(),
                    _ => return Err(invalid("RESOURCE_OWNER must be SELF or OTHER_ACCOUNTS")),
                }
                continue;
            }
            if name == "UPDATE_DATE" {
                let dates = options
                    .iter()
                    .map(|v| {
                        v.as_str()
                            .expect("filter")
                            .parse::<f64>()
                            .ok()
                            .filter(|n| n.is_finite() && *n >= 0.0)
                    })
                    .collect::<Option<Vec<_>>>()
                    .ok_or_else(|| invalid("Invalid UPDATE_DATE range"))?;
                if dates[0] > dates[1] {
                    return Err(invalid("UPDATE_DATE start must precede end"));
                }
                values.retain(|doc| {
                    doc.pointer(path)
                        .and_then(Value::as_f64)
                        .is_some_and(|v| v >= dates[0] && v <= dates[1])
                });
                continue;
            }
            values.retain(|doc| {
                let value = doc.pointer(path).cloned().unwrap_or(Value::Null);
                let text = value
                    .as_str()
                    .map(str::to_owned)
                    .unwrap_or_else(|| value.to_string());
                match condition {
                    "BEGINS_WITH" => text.starts_with(options[0].as_str().expect("filter")),
                    _ => options.iter().any(|v| v == &text),
                }
            });
        }
    }
    Ok(values)
}

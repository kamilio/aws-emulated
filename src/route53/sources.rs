//! Private health-check source lifecycle.
use super::*;

const DELETE_MS: i64 = 400;

pub(super) fn reap_deleted(db: &Connection, ctx: &Context) -> Result<(), Error> {
    db.execute(
        "DELETE FROM route53_health_sources WHERE account=?1
         AND json_extract(document,'$.HealthCheckSourceStatus') IN ('DELETE_PENDING','DELETE_IN_PROGRESS')
         AND json_extract(internal,'$.Started') <= ?2",
        params![ctx.account, chrono::Utc::now().timestamp_millis() - DELETE_MS],
    )?;
    Ok(())
}

fn missing() -> Error {
    let mut error = Error::new(
        "NoSuchHealthCheckSource",
        "Health check source does not exist",
    );
    error.status = StatusCode::NOT_FOUND;
    error
}
fn save(db: &Connection, ctx: &Context, doc: &Value, internal: &Value) -> Result<(), Error> {
    db.execute(
        "UPDATE route53_health_sources SET document=?3,internal=?4 WHERE account=?1 AND id=?2",
        params![
            ctx.account,
            required(doc, "HealthCheckSourceId")?,
            doc.to_string(),
            internal.to_string()
        ],
    )?;
    Ok(())
}
pub(super) fn load(
    db: &Connection,
    ctx: &Context,
    identifier: &str,
) -> Result<(Value, Value), Error> {
    let row: Option<(String, String)> = db
        .query_row(
            "SELECT document,internal FROM route53_health_sources WHERE account=?1 AND id=?2",
            params![ctx.account, id(identifier)],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let (doc, internal) = row.ok_or_else(missing)?;
    let mut doc: Value = serde_json::from_str(&doc)?;
    let internal: Value = serde_json::from_str(&internal)?;
    let status = text(&doc, "HealthCheckSourceStatus");
    if matches!(
        status,
        "CREATE_PENDING" | "CREATE_IN_PROGRESS" | "DELETE_PENDING" | "DELETE_IN_PROGRESS"
    ) {
        let elapsed =
            chrono::Utc::now().timestamp_millis() - internal["Started"].as_i64().unwrap_or(0);
        let deleting = status.starts_with("DELETE");
        if deleting && elapsed >= DELETE_MS {
            db.execute(
                "DELETE FROM route53_health_sources WHERE account=?1 AND id=?2",
                params![ctx.account, id(identifier)],
            )?;
            return Err(missing());
        }
        if elapsed >= 200 {
            doc["HealthCheckSourceStatus"] = json!(if deleting {
                "DELETE_IN_PROGRESS"
            } else if elapsed < 400 {
                "CREATE_IN_PROGRESS"
            } else if internal.get("Failure").is_some() {
                "CREATE_FAILED"
            } else {
                "CREATE_COMPLETED"
            });
            if doc["HealthCheckSourceStatus"] == "CREATE_FAILED" {
                doc["StatusReasonCode"] = internal["Failure"].clone();
                doc["StatusReason"] = json!(format!(
                    "Health check source provisioning failed: {}",
                    text(&internal, "Failure")
                ));
            }
            save(db, ctx, &doc, &internal)?;
        }
    }
    Ok((doc, internal))
}
pub(super) fn get(db: &Connection, ctx: &Context, identifier: &str) -> Result<Value, Error> {
    Ok(load(db, ctx, identifier)?.0)
}
pub(super) fn ready(db: &Connection, ctx: &Context, identifier: &str) -> Result<(), Error> {
    let doc = get(db, ctx, identifier).map_err(|error| {
        if error.code == "NoSuchHealthCheckSource" {
            invalid("Health check source does not exist")
        } else {
            error
        }
    })?;
    if doc["HealthCheckSourceStatus"] != "CREATE_COMPLETED" {
        return Err(invalid("Health check source must be CREATE_COMPLETED"));
    }
    Ok(())
}
fn config(input: &Value) -> Result<Value, Error> {
    let fields = input
        .as_object()
        .ok_or_else(|| invalid("HealthCheckSourceConfig must be an object"))?;
    if fields
        .keys()
        .any(|k| !matches!(k.as_str(), "VpcId" | "SubnetConfigurationList"))
    {
        return Err(invalid("Unknown health check source configuration field"));
    }
    if required(input, "VpcId")?.len() > 1024 {
        return Err(invalid("Invalid VpcId"));
    }
    let subnets = input["SubnetConfigurationList"]
        .as_array()
        .filter(|s| (2..=3).contains(&s.len()))
        .ok_or_else(|| invalid("SubnetConfigurationList requires 2 or 3 subnets"))?;
    let mut subnet_ids = std::collections::BTreeSet::new();
    let mut zones = std::collections::BTreeSet::new();
    for subnet in subnets {
        let fields = subnet
            .as_object()
            .ok_or_else(|| invalid("Invalid subnet configuration"))?;
        if fields.keys().any(|k| {
            !matches!(
                k.as_str(),
                "SubnetId" | "AvailabilityZoneId" | "SecurityGroupIdList"
            )
        }) {
            return Err(invalid("Unknown subnet configuration field"));
        }
        let subnet_id = required(subnet, "SubnetId")?;
        let zone = required(subnet, "AvailabilityZoneId")?;
        if subnet_id.len() > 64
            || zone.len() > 64
            || !subnet_ids.insert(subnet_id)
            || !zones.insert(zone)
        {
            return Err(invalid(
                "Subnets and Availability Zones must be distinct valid identifiers",
            ));
        }
        let groups = subnet["SecurityGroupIdList"]
            .as_array()
            .filter(|g| (1..=10).contains(&g.len()))
            .ok_or_else(|| invalid("SecurityGroupIdList requires 1 to 10 IDs"))?;
        let mut seen = std::collections::BTreeSet::new();
        for group in groups {
            let group = group
                .as_str()
                .filter(|g| !g.is_empty() && g.len() <= 64)
                .ok_or_else(|| invalid("Invalid security group ID"))?;
            if !seen.insert(group) {
                return Err(invalid("Security group IDs must be distinct"));
            }
        }
    }
    Ok(input.clone())
}
fn tags(input: &Value) -> Result<Value, Error> {
    let Some(tags) = input.get("Tags") else {
        return Ok(json!([]));
    };
    let tags = tags
        .as_array()
        .filter(|t| (1..=10).contains(&t.len()))
        .ok_or_else(|| invalid("Tags requires 1 to 10 tags"))?;
    let mut seen = std::collections::BTreeSet::new();
    for tag in tags {
        let key = required(tag, "Key")?;
        let value = match tag.get("Value") {
            None => "",
            Some(v) => v.as_str().ok_or_else(|| invalid("Invalid tag value"))?,
        };
        if key.chars().count() > 128
            || value.chars().count() > 256
            || key.to_ascii_lowercase().starts_with("aws:")
            || !seen.insert(key)
        {
            return Err(invalid("Invalid or duplicate tag"));
        }
    }
    Ok(json!(tags))
}
fn created(doc: &Value) -> Value {
    json!({"HealthCheckSourceId":doc["HealthCheckSourceId"],"HealthCheckSourceStatus":doc["HealthCheckSourceStatus"]})
}
pub(super) fn dispatch(
    db: &Connection,
    ctx: &Context,
    method: &Method,
    parts: &[&str],
    query: &Value,
    input: &Value,
    validated: Option<&Value>,
) -> Result<(StatusCode, &'static str, Value), Error> {
    let (action, result) = match (method.as_str(), parts) {
        ("POST", ["healthchecksource"]) => {
            let generated = uuid::Uuid::new_v4().to_string();
            let reference = if input.get("CallerReference").is_some() {
                required(input, "CallerReference")?
            } else {
                &generated
            };
            if reference.len() > 64 {
                return Err(invalid("CallerReference exceeds 64 characters"));
            }
            let config = config(&input["HealthCheckSourceConfig"])?;
            let tags = tags(input)?;
            let provision = |tags: &Value| -> Result<Value, Error> {
                let mut state =
                    json!({"Tags":tags,"Started":chrono::Utc::now().timestamp_millis()});
                let local;
                let network = if let Some(remote) = validated {
                    state["RemoteRegion"] = json!(required(remote, "Region")?);
                    remote
                } else {
                    local = crate::health_source_network::validate(db, ctx, &config)?;
                    &local
                };
                if let Some(failure) = network.get("Failure") {
                    state["Failure"] = failure.clone();
                }
                Ok(state)
            };
            let existing: Option<String> = db
                .query_row(
                    "SELECT id FROM route53_health_sources WHERE account=?1 AND reference=?2",
                    params![ctx.account, reference],
                    |r| r.get(0),
                )
                .optional()?;
            if let Some(identifier) = existing {
                match load(db, ctx, &identifier) {
                    Ok((mut doc, mut internal)) => {
                        if doc["HealthCheckSourceConfig"] != config {
                            return Err(Error::new(
                                "HealthCheckSourceAlreadyExists",
                                "CallerReference was already used with different settings",
                            ));
                        }
                        if doc["HealthCheckSourceStatus"] == "CREATE_FAILED" {
                            internal = provision(&internal["Tags"])?;
                            doc["HealthCheckSourceStatus"] = json!("CREATE_PENDING");
                            doc.as_object_mut().unwrap().remove("StatusReasonCode");
                            doc.as_object_mut().unwrap().remove("StatusReason");
                            save(db, ctx, &doc, &internal)?;
                        }
                        return Ok((
                            StatusCode::CREATED,
                            "CreateHealthCheckSource",
                            created(&doc),
                        ));
                    }
                    Err(e) if e.code == "NoSuchHealthCheckSource" => {}
                    Err(e) => return Err(e),
                }
            }
            delegation::check_limit(db, ctx, "MAX_HEALTH_CHECK_SOURCES_BY_OWNER")?;
            let internal = provision(&tags)?;
            let identifier = uuid::Uuid::new_v4().to_string();
            let doc = json!({"HealthCheckSourceId":identifier,"HealthCheckSourceStatus":"CREATE_PENDING","HealthCheckSourceConfig":config});
            db.execute("INSERT INTO route53_health_sources(account,id,reference,document,internal) VALUES(?1,?2,?3,?4,?5)", params![ctx.account,identifier,reference,doc.to_string(),internal.to_string()])?;
            return Ok((
                StatusCode::CREATED,
                "CreateHealthCheckSource",
                created(&doc),
            ));
        }
        ("GET", ["healthchecksource", identifier]) => (
            "GetHealthCheckSource",
            json!({"HealthCheckSource":get(db, ctx, identifier)?}),
        ),
        ("DELETE", ["healthchecksource", identifier]) => {
            let (mut doc, mut internal) = load(db, ctx, identifier)?;
            match text(&doc, "HealthCheckSourceStatus") {
                "CREATE_PENDING" | "CREATE_IN_PROGRESS" => {
                    return Err(invalid("Health check source creation has not completed"));
                }
                "DELETE_PENDING" | "DELETE_IN_PROGRESS" => {
                    return Err(Error::new(
                        "PriorRequestNotComplete",
                        "Health check source deletion is in progress",
                    ));
                }
                _ => {}
            }
            let used: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM route53_health_checks WHERE account=?1 AND json_extract(document,'$.HealthCheckConfig.HealthCheckSourceId')=?2)", params![ctx.account,id(identifier)], |r| r.get(0))?;
            if used {
                return Err(invalid(
                    "Health check source is referenced by a health check",
                ));
            }
            doc["HealthCheckSourceStatus"] = json!("DELETE_PENDING");
            doc.as_object_mut().unwrap().remove("StatusReasonCode");
            doc.as_object_mut().unwrap().remove("StatusReason");
            internal["Started"] = json!(chrono::Utc::now().timestamp_millis());
            save(db, ctx, &doc, &internal)?;
            (
                "DeleteHealthCheckSource",
                json!({"HealthCheckSourceId":doc["HealthCheckSourceId"],"HealthCheckSourceStatus":doc["HealthCheckSourceStatus"]}),
            )
        }
        ("GET", ["healthchecksource"]) => {
            let max = integer(query, "maxresults", 100, u64::MAX)?.min(100) as usize;
            if max == 0 {
                return Err(invalid("MaxResults must be positive"));
            }
            let marker = text(query, "nexttoken");
            if marker.len() > 64 {
                return Err(invalid("Invalid NextToken"));
            }
            let mut statement = db.prepare(
                "SELECT id FROM route53_health_sources WHERE account=?1 AND id>=?2 ORDER BY id",
            )?;
            let identifiers = statement
                .query_map(params![ctx.account, marker], |r| r.get::<_, String>(0))?
                .collect::<Result<Vec<_>, _>>()?;
            let mut sources = Vec::new();
            for identifier in identifiers {
                match get(db, ctx, &identifier) {
                    Ok(doc) => sources.push(doc),
                    Err(e) if e.code == "NoSuchHealthCheckSource" => continue,
                    Err(e) => return Err(e),
                }
                if sources.len() > max {
                    break;
                }
            }
            let next =
                (sources.len() > max).then(|| sources.pop().unwrap()["HealthCheckSourceId"].take());
            let mut result = json!({"HealthCheckSources":sources});
            if let Some(next) = next {
                result["NextToken"] = next;
            }
            ("ListHealthCheckSources", result)
        }
        _ => return Err(Error::unsupported("Route53 health check source operation")),
    };
    Ok((StatusCode::OK, action, result))
}

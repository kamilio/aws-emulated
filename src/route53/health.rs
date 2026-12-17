//! Local CloudWatch metric health checks; no network health probes.
use super::*;

fn missing() -> Error {
    let mut error = Error::new("NoSuchHealthCheck", "Health check does not exist");
    error.status = StatusCode::NOT_FOUND;
    error
}
pub(super) fn exists(db: &Connection, account: &str, identifier: &str) -> Result<bool, Error> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM route53_health_checks WHERE account=?1 AND id=?2)",
        params![account, identifier],
        |row| row.get(0),
    )?)
}

fn load(db: &Connection, ctx: &Context, identifier: &str) -> Result<(Value, Value), Error> {
    let row: Option<(String, String)> = db
        .query_row(
            "SELECT document,internal FROM route53_health_checks WHERE account=?1 AND id=?2",
            params![ctx.account, id(identifier)],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let (document, internal) = row.ok_or_else(missing)?;
    Ok((
        serde_json::from_str(&document)?,
        serde_json::from_str(&internal)?,
    ))
}
fn save(db: &Connection, ctx: &Context, doc: &Value, internal: &Value) -> Result<(), Error> {
    db.execute(
        "UPDATE route53_health_checks SET document=?3,internal=?4 WHERE account=?1 AND id=?2",
        params![
            ctx.account,
            required(doc, "Id")?,
            doc.to_string(),
            internal.to_string()
        ],
    )?;
    Ok(())
}
fn config(input: &Value) -> Result<Value, Error> {
    if required(input, "Type")? != "CLOUDWATCH_METRIC" {
        return Err(Error::unsupported(
            "Route53 supports local CLOUDWATCH_METRIC health checks; network probes and calculated checks are not implemented",
        ));
    }
    for key in input
        .as_object()
        .ok_or_else(|| invalid("HealthCheckConfig must be an object"))?
        .keys()
    {
        if !matches!(
            key.as_str(),
            "Type" | "AlarmIdentifier" | "InsufficientDataHealthStatus" | "Inverted" | "Disabled"
        ) {
            return Err(Error::unsupported(&format!(
                "CloudWatch health-check field {key}"
            )));
        }
    }
    let alarm = &input["AlarmIdentifier"];
    let name = required(alarm, "Name")?;
    let region = required(alarm, "Region")?;
    if name.len() > 255 || region.len() > 64 {
        return Err(invalid("Invalid alarm identifier"));
    }
    let insufficient = input["InsufficientDataHealthStatus"]
        .as_str()
        .unwrap_or("LastKnownStatus");
    if !matches!(insufficient, "Healthy" | "Unhealthy" | "LastKnownStatus") {
        return Err(invalid("Invalid InsufficientDataHealthStatus"));
    }
    Ok(
        json!({"Type":"CLOUDWATCH_METRIC","AlarmIdentifier":{"Name":name,"Region":region},"InsufficientDataHealthStatus":insufficient,"Inverted":boolean(input,"Inverted",false)?,"Disabled":boolean(input,"Disabled",false)?}),
    )
}
#[cfg(feature = "cloudwatch")]
fn alarm(db: &Connection, ctx: &Context, config: &Value) -> Result<Value, Error> {
    let identifier = &config["AlarmIdentifier"];
    let raw: Option<String> = db
        .query_row(
            "SELECT document FROM cloudwatch_alarms WHERE account=?1 AND region=?2 AND name=?3",
            params![
                ctx.account,
                required(identifier, "Region")?,
                required(identifier, "Name")?
            ],
            |r| r.get(0),
        )
        .optional()?;
    let alarm: Value = serde_json::from_str(&raw.ok_or_else(|| {
        invalid("The CloudWatch alarm does not exist in this account and region")
    })?)?;
    if alarm.get("AlarmRule").is_some()
        || alarm.get("Metrics").is_some()
        || alarm.get("ExtendedStatistic").is_some()
        || alarm["Period"].as_u64().is_none_or(|p| p < 60)
        || alarm
            .get("DatapointsToAlarm")
            .is_some_and(|m| m != &alarm["EvaluationPeriods"])
        || alarm.get("EvaluationWindow").is_some()
    {
        return Err(Error::unsupported(
            "Route53 requires a standard-resolution single-metric alarm with a basic statistic and all evaluation periods breaching",
        ));
    }
    if !matches!(
        text(&alarm, "Statistic"),
        "Average" | "Minimum" | "Maximum" | "Sum" | "SampleCount"
    ) {
        return Err(Error::unsupported("Route53 alarm statistic"));
    }
    let mut snapshot = json!({});
    for field in [
        "EvaluationPeriods",
        "Threshold",
        "ComparisonOperator",
        "Period",
        "MetricName",
        "Namespace",
        "Statistic",
        "Dimensions",
    ] {
        if let Some(value) = alarm.get(field) {
            snapshot[field] = value.clone();
        }
    }
    Ok(snapshot)
}
#[cfg(not(feature = "cloudwatch"))]
fn alarm(_db: &Connection, _ctx: &Context, _config: &Value) -> Result<Value, Error> {
    Err(Error::unsupported(
        "CloudWatch metric health checks require the cloudwatch feature in this process",
    ))
}

/// Evaluate stored metric data at most once per second per health check. No alarm mutation.
pub(crate) fn healthy(db: &Connection, ctx: &Context, identifier: &str) -> Result<bool, Error> {
    let (doc, mut internal) = load(db, ctx, identifier)?;
    let config = &doc["HealthCheckConfig"];
    let now = chrono::Utc::now();
    if internal["CheckedSecond"] == now.timestamp() {
        return Ok(internal["Healthy"] == true);
    }
    let disabled = config["Disabled"] == true;
    let mut base = true;
    if !disabled {
        #[cfg(feature = "cloudwatch")]
        {
            let mut alarm = doc["CloudWatchAlarmConfiguration"].clone();
            alarm["TreatMissingData"] = json!("missing");
            let mut alarm_ctx = ctx.clone();
            alarm_ctx.region = required(&config["AlarmIdentifier"], "Region")?.into();
            let state = crate::cloudwatch::alarms::metric_health(db, &alarm_ctx, &alarm)?;
            base = match state {
                "OK" => true,
                "ALARM" => false,
                _ => match text(config, "InsufficientDataHealthStatus") {
                    "Healthy" => true,
                    "Unhealthy" => false,
                    _ => internal["LastKnownHealthy"].as_bool().unwrap_or(true),
                },
            };
            if state != "INSUFFICIENT_DATA" {
                internal["LastKnownHealthy"] = json!(base);
            }
        }
        #[cfg(not(feature = "cloudwatch"))]
        return Err(Error::unsupported(
            "CloudWatch metric health checks require the cloudwatch feature in this process",
        ));
    }
    let result = base ^ (config["Inverted"] == true);
    internal["Healthy"] = json!(result);
    internal["CheckedSecond"] = json!(now.timestamp());
    internal["CheckedTime"] = json!(now.to_rfc3339());
    if !result {
        internal["LastFailureTime"] = internal["CheckedTime"].clone();
    }
    save(db, ctx, &doc, &internal)?;
    Ok(result)
}
fn tagset(doc: &Value, internal: &Value) -> Value {
    json!({"ResourceType":"healthcheck","ResourceId":doc["Id"],"Tags":internal["Tags"]})
}
pub(super) fn dispatch(
    db: &Connection,
    ctx: &Context,
    method: &Method,
    parts: &[&str],
    query: &Value,
    input: &Value,
) -> Result<(StatusCode, &'static str, Value), Error> {
    let mut status = StatusCode::OK;
    let (action, result) = match (method.as_str(), parts) {
        ("POST", ["healthcheck"]) => {
            let reference = required(input, "CallerReference")?;
            if reference.len() > 64 {
                return Err(invalid("CallerReference exceeds 64 characters"));
            }
            let config = config(&input["HealthCheckConfig"])?;
            let existing: Option<String> = db
                .query_row(
                    "SELECT document FROM route53_health_checks WHERE account=?1 AND reference=?2",
                    params![ctx.account, reference],
                    |r| r.get(0),
                )
                .optional()?;
            if let Some(raw) = existing {
                let doc: Value = serde_json::from_str(&raw)?;
                if doc["HealthCheckConfig"] != config {
                    return Err(Error::new(
                        "HealthCheckAlreadyExists",
                        "CallerReference was already used for another health check configuration",
                    ));
                }
                return Ok((
                    StatusCode::CREATED,
                    "CreateHealthCheck",
                    json!({"HealthCheck":doc}),
                ));
            }
            let snapshot = alarm(db, ctx, &config)?;
            let doc = json!({"Id":uuid::Uuid::new_v4().to_string(),"CallerReference":reference,"HealthCheckConfig":config,"HealthCheckVersion":1,"CloudWatchAlarmConfiguration":snapshot});
            db.execute("INSERT INTO route53_health_checks(account,id,reference,document,internal) VALUES(?1,?2,?3,?4,?5)",params![ctx.account,required(&doc,"Id")?,reference,doc.to_string(),json!({"Tags":[]}).to_string()])?;
            status = StatusCode::CREATED;
            ("CreateHealthCheck", json!({"HealthCheck":doc}))
        }
        ("GET", ["healthcheckcount"]) => {
            let count: i64 = db.query_row(
                "SELECT count(*) FROM route53_health_checks WHERE account=?1",
                [&ctx.account],
                |r| r.get(0),
            )?;
            ("GetHealthCheckCount", json!({"HealthCheckCount":count}))
        }
        ("GET", ["healthcheck"]) => {
            let max = integer(query, "maxitems", 100, 100)?;
            if max == 0 {
                return Err(invalid("MaxItems must be positive"));
            }
            let marker = text(query, "marker");
            let mut statement=db.prepare("SELECT document FROM route53_health_checks WHERE account=?1 AND id>?2 ORDER BY id LIMIT ?3")?;
            let mut rows = statement
                .query_map(params![ctx.account, marker, (max + 1) as i64], |r| {
                    r.get::<_, String>(0)
                })?
                .map(|r| Ok(serde_json::from_str::<Value>(&r?)?))
                .collect::<Result<Vec<_>, Error>>()?;
            let truncated = rows.len() > max as usize;
            rows.truncate(max as usize);
            let mut out = json!({"HealthChecks":rows,"Marker":marker,"IsTruncated":truncated,"MaxItems":max.to_string()});
            if truncated {
                out["NextMarker"] =
                    out["HealthChecks"].as_array().unwrap().last().unwrap()["Id"].clone();
            }
            ("ListHealthChecks", out)
        }
        ("GET", ["healthcheck", identifier]) => {
            let (doc, _) = load(db, ctx, identifier)?;
            ("GetHealthCheck", json!({"HealthCheck":doc}))
        }
        ("DELETE", ["healthcheck", identifier]) => {
            load(db, ctx, identifier)?;
            db.execute(
                "DELETE FROM route53_health_checks WHERE account=?1 AND id=?2",
                params![ctx.account, id(identifier)],
            )?;
            ("DeleteHealthCheck", json!({}))
        }
        ("POST", ["healthcheck", identifier]) => {
            let (mut doc, mut internal) = load(db, ctx, identifier)?;
            let version = doc["HealthCheckVersion"].as_u64().unwrap();
            if input.get("HealthCheckVersion").is_some()
                && integer(input, "HealthCheckVersion", 0, u64::MAX)? != version
            {
                return Err(Error::new(
                    "HealthCheckVersionMismatch",
                    "HealthCheckVersion does not match the current version",
                ));
            }
            let mut next = doc["HealthCheckConfig"].clone();
            for (key, value) in input
                .as_object()
                .ok_or_else(|| invalid("Expected health-check update"))?
            {
                if key == "HealthCheckVersion" {
                    continue;
                }
                if !matches!(
                    key.as_str(),
                    "AlarmIdentifier" | "InsufficientDataHealthStatus" | "Inverted" | "Disabled"
                ) {
                    return Err(Error::unsupported(&format!(
                        "CloudWatch health-check update field {key}"
                    )));
                }
                next[key] = value.clone();
            }
            next = config(&next)?;
            if input.get("AlarmIdentifier").is_some() {
                doc["CloudWatchAlarmConfiguration"] = alarm(db, ctx, &next)?;
                internal.as_object_mut().unwrap().remove("LastKnownHealthy");
            }
            doc["HealthCheckConfig"] = next;
            doc["HealthCheckVersion"] = json!(version + 1);
            internal.as_object_mut().unwrap().remove("CheckedSecond");
            save(db, ctx, &doc, &internal)?;
            ("UpdateHealthCheck", json!({"HealthCheck":doc}))
        }
        (
            "GET",
            [
                "healthcheck",
                identifier,
                operation @ ("status" | "lastfailurereason"),
            ],
        ) => {
            let ok = healthy(db, ctx, identifier)?;
            let (doc, internal) = load(db, ctx, identifier)?;
            let failure = *operation == "lastfailurereason";
            let observations = if failure && internal.get("LastFailureTime").is_none() {
                vec![]
            } else {
                vec![
                    json!({"Region":doc["HealthCheckConfig"]["AlarmIdentifier"]["Region"],"StatusReport":{"Status":if !failure && ok {"Success: local CloudWatch metric is healthy"}else{"Failure: local CloudWatch metric health check is unhealthy"},"CheckedTime":internal[if failure{"LastFailureTime"}else{"CheckedTime"}]}}),
                ]
            };
            (
                if failure {
                    "GetHealthCheckLastFailureReason"
                } else {
                    "GetHealthCheckStatus"
                },
                json!({"HealthCheckObservations":observations}),
            )
        }
        ("POST", ["tags", "healthcheck"]) => {
            let ids = list(input, "ResourceIds");
            if !(1..=10).contains(&ids.len()) {
                return Err(invalid("ResourceIds requires 1 to 10 IDs"));
            }
            let mut sets = Vec::new();
            for identifier in ids {
                let (doc, internal) = load(
                    db,
                    ctx,
                    identifier
                        .as_str()
                        .ok_or_else(|| invalid("Invalid resource ID"))?,
                )?;
                sets.push(tagset(&doc, &internal));
            }
            ("ListTagsForResources", json!({"ResourceTagSets":sets}))
        }
        ("GET" | "POST", ["tags", "healthcheck", identifier]) => {
            let (doc, mut internal) = load(db, ctx, identifier)?;
            if method == Method::GET {
                (
                    "ListTagsForResource",
                    json!({"ResourceTagSet":tagset(&doc,&internal)}),
                )
            } else {
                let mut tags = list(&internal, "Tags")
                    .into_iter()
                    .map(|t| (text(&t, "Key").to_owned(), text(&t, "Value").to_owned()))
                    .collect::<BTreeMap<_, _>>();
                for key in list(input, "RemoveTagKeys") {
                    tags.remove(key.as_str().ok_or_else(|| invalid("Invalid tag key"))?);
                }
                for tag in list(input, "AddTags") {
                    let key = required(&tag, "Key")?;
                    let value = text(&tag, "Value");
                    if key.chars().count() > 128
                        || value.chars().count() > 256
                        || key.to_ascii_lowercase().starts_with("aws:")
                    {
                        return Err(invalid("Invalid tag"));
                    }
                    tags.insert(key.to_owned(), value.to_owned());
                }
                if tags.len() > 50 {
                    return Err(invalid("At most 50 tags are supported"));
                }
                internal["Tags"] = json!(
                    tags.into_iter()
                        .map(|(k, v)| json!({"Key":k,"Value":v}))
                        .collect::<Vec<_>>()
                );
                save(db, ctx, &doc, &internal)?;
                ("ChangeTagsForResource", json!({}))
            }
        }
        _ => return Err(Error::unsupported("Route53 health-check operation")),
    };
    Ok((status, action, result))
}

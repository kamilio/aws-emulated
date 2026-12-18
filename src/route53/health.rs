//! CloudWatch, calculated and local endpoint health checks.
use super::*;

pub(super) const CHECKER_REGIONS: [&str; 8] = [
    "us-east-1", "us-west-1", "us-west-2", "eu-west-1",
    "ap-southeast-1", "ap-southeast-2", "ap-northeast-1", "sa-east-1",
];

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
pub(super) fn update_config(
    db: &Connection, ctx: &Context, doc: &mut Value, mut internal: Value, next: Value,
) -> Result<(), Error> {
    let state = internal.as_object_mut().expect("health check state");
    if next.get("Port").is_some() {
        for key in ["Healthy", "Streak", "Checkers", "CheckedTime", "NextCheck"] {
            state.remove(key);
        }
    }
    state.remove("CheckedSecond");
    doc["HealthCheckConfig"] = next;
    doc["HealthCheckVersion"] = json!(doc["HealthCheckVersion"].as_u64().unwrap() + 1);
    save(db, ctx, doc, &internal)
}

pub(super) fn config(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let kind = required(input, "Type")?;
    let tls = matches!(kind, "HTTPS" | "HTTPS_STR_MATCH");
    let matching = matches!(kind, "HTTP_STR_MATCH" | "HTTPS_STR_MATCH");
    let network = tls || matches!(kind, "TCP" | "HTTP" | "HTTP_STR_MATCH");
    if !network && !matches!(kind, "CLOUDWATCH_METRIC" | "CALCULATED") {
        return Err(Error::unsupported(
            "Route53 supports local TCP, HTTP(S) with optional string matching, CLOUDWATCH_METRIC and CALCULATED health checks",
        ));
    }
    if !network
        && (input.get("HealthCheckSourceId").is_some() || input["EndpointType"] == "PRIVATE")
    {
        return Err(invalid(
            "Only endpoint health checks support a private source",
        ));
    }
    for key in input
        .as_object()
        .ok_or_else(|| invalid("HealthCheckConfig must be an object"))?
        .keys()
    {
        if !matches!(key.as_str(), "Type" | "Inverted" | "Disabled")
            && !(network
                && matches!(
                    key.as_str(),
                    "IPAddress"
                        | "Port"
                        | "Regions"
                        | "MeasureLatency"
                        | "RequestInterval"
                        | "FailureThreshold"
                        | "FullyQualifiedDomainName"
                ))
            && !(network && matches!(key.as_str(), "EndpointType" | "HealthCheckSourceId"))
            && !(network && kind != "TCP" && key == "ResourcePath")
            && !(matching && key == "SearchString")
            && !(tls && key == "EnableSNI")
            && !(kind == "CALCULATED"
                && matches!(key.as_str(), "HealthThreshold" | "ChildHealthChecks"))
            && !(kind == "CLOUDWATCH_METRIC"
                && matches!(
                    key.as_str(),
                    "AlarmIdentifier" | "InsufficientDataHealthStatus"
                ))
        {
            return Err(Error::unsupported(&format!(
                "{kind} health-check field {key}"
            )));
        }
    }
    if network {
        let port = integer(input, "Port", if tls { 443 } else { 80 }, 65535)?;
        let interval = integer(input, "RequestInterval", 30, 30)?;
        let threshold = integer(input, "FailureThreshold", 3, 10)?;
        if port == 0 || threshold == 0 || !matches!(interval, 10 | 30) {
            return Err(invalid(
                "Port must be 1-65535, FailureThreshold 1-10, and RequestInterval 10 or 30",
            ));
        }
        let mut out = json!({"Type":kind,"Port":port,"RequestInterval":interval,"FailureThreshold":threshold,"Inverted":boolean(input,"Inverted",false)?,"Disabled":boolean(input,"Disabled",false)?});
        if input.get("MeasureLatency").is_some() {
            out["MeasureLatency"] = json!(boolean(input, "MeasureLatency", false)?);
        }
        if let Some(value) = input.get("Regions") {
            let regions = value
                .as_array()
                .filter(|r| (3..=CHECKER_REGIONS.len()).contains(&r.len()))
                .ok_or_else(|| invalid("Specify at least three distinct health checker regions"))?;
            for (index, region) in regions.iter().enumerate() {
                if !region.as_str().is_some_and(|r| CHECKER_REGIONS.contains(&r))
                    || regions[..index].contains(region)
                {
                    return Err(invalid("Invalid or duplicate health checker region"));
                }
            }
            out["Regions"] = value.clone();
        }
        let private = input["EndpointType"] == "PRIVATE";
        if private {
            let source = required(input, "HealthCheckSourceId")?;
            sources::ready(db, ctx, source)?;
            out["HealthCheckSourceId"] = json!(source);
        } else if input.get("HealthCheckSourceId").is_some() {
            return Err(invalid("HealthCheckSourceId requires a PRIVATE endpoint"));
        }
        if let Some(endpoint) = input.get("EndpointType") {
            if !private && endpoint != "PUBLIC" {
                return Err(invalid("Invalid EndpointType"));
            }
            out["EndpointType"] = endpoint.clone();
        }
        if input.get("IPAddress").is_none() {
            let name = required(input, "FullyQualifiedDomainName")?;
            Name::from_ascii(name).map_err(|_| invalid("Invalid FullyQualifiedDomainName"))?;
        } else {
            let address = required(input, "IPAddress")?;
            address
                .parse::<std::net::IpAddr>()
                .map_err(|_| invalid("Invalid IPAddress"))?;
            if !matches!(address, "127.0.0.1" | "::1") {
                return Err(Error::unsupported(
                    "Network health checks support only 127.0.0.1 and ::1",
                ));
            }
            out["IPAddress"] = json!(address);
        }
        for key in ["FullyQualifiedDomainName", "ResourcePath", "SearchString"] {
            if let Some(value) = input.get(key) {
                let value = value
                    .as_str()
                    .filter(|value| value.chars().count() <= 255)
                    .ok_or_else(|| invalid(&format!("Invalid {key}")))?;
                if key != "SearchString"
                    && value.chars().any(|c| c.is_control() || c.is_whitespace())
                {
                    return Err(invalid(&format!("Invalid {key}")));
                }
                out[key] = json!(value);
            }
        }
        if tls {
            out["EnableSNI"] = json!(boolean(input, "EnableSNI", false)?);
        }
        if matching {
            required(&out, "SearchString")?;
        }
        return Ok(out);
    }
    if kind == "CALCULATED" {
        let children = match input.get("ChildHealthChecks") {
            None => Vec::new(),
            Some(Value::Array(children)) if children.len() <= 256 => children.clone(),
            _ => {
                return Err(invalid(
                    "ChildHealthChecks must contain at most 256 health check IDs",
                ));
            }
        };
        let mut seen = std::collections::BTreeSet::new();
        for child in &children {
            let child = child
                .as_str()
                .filter(|s| !s.is_empty() && s.len() <= 64)
                .ok_or_else(|| invalid("Invalid child health check ID"))?;
            if !seen.insert(child) {
                return Err(invalid("ChildHealthChecks must contain distinct IDs"));
            }
        }
        return Ok(
            json!({"Type":kind,"HealthThreshold":integer(input,"HealthThreshold",1,256)?,"ChildHealthChecks":children,"Inverted":boolean(input,"Inverted",false)?,"Disabled":boolean(input,"Disabled",false)?}),
        );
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
fn validate_children(
    db: &Connection,
    ctx: &Context,
    config: &Value,
    parent: &str,
) -> Result<(), Error> {
    let mut pending = Vec::new();
    for child in list(config, "ChildHealthChecks") {
        let child = child.as_str().unwrap();
        if !exists(db, &ctx.account, child)? {
            return Err(invalid("Child health check does not exist in this account"));
        }
        pending.push(child.to_owned());
    }
    let mut visited = std::collections::BTreeSet::new();
    while let Some(child) = pending.pop() {
        if child == parent {
            return Err(invalid("Calculated health checks cannot contain cycles"));
        }
        if !visited.insert(child.clone()) || !exists(db, &ctx.account, &child)? {
            continue;
        }
        let (doc, _) = load(db, ctx, &child)?;
        pending.extend(
            list(&doc["HealthCheckConfig"], "ChildHealthChecks")
                .iter()
                .filter_map(|v| v.as_str().map(str::to_owned)),
        );
    }
    Ok(())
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
    evaluate_tree(db, ctx, id(identifier), &mut BTreeMap::new())
}

fn evaluate_tree(
    db: &Connection,
    ctx: &Context,
    root: &str,
    evaluated: &mut BTreeMap<String, bool>,
) -> Result<bool, Error> {
    let mut pending = vec![(root.to_owned(), None)];
    while let Some((current, saved)) = pending.pop() {
        if evaluated.contains_key(&current) {
            continue;
        }
        let ready = saved.is_some();
        let (doc, internal) = match saved {
            Some(row) => row,
            None => match load(db, ctx, &current) {
                Ok(row) => row,
                Err(err) if err.code == "NoSuchHealthCheck" && current != root => {
                    // Locally, a deleted child no longer contributes to the threshold.
                    evaluated.insert(current, false);
                    continue;
                }
                Err(err) => return Err(err),
            },
        };
        let config = &doc["HealthCheckConfig"];
        if !ready && config["Type"] == "CALCULATED" && config["Disabled"] != true {
            let children = list(config, "ChildHealthChecks");
            let threshold = config["HealthThreshold"].as_u64().unwrap();
            if threshold > 0 && threshold <= children.len() as u64 {
                pending.push((current, Some((doc, internal))));
                for child in children {
                    pending.push((child.as_str().unwrap().to_owned(), None));
                }
                continue;
            }
        }
        let result = evaluate(db, ctx, &doc, internal, evaluated)?;
        evaluated.insert(current, result);
    }
    Ok(evaluated[root])
}
// A calculated check can have a constant result (threshold zero or above
// its child count). Its CloudWatch count still needs every direct child.
pub(super) fn publish_metrics(store: &Store) -> Result<(), Error> {
    let mut connection = store.lock()?;
    let db = connection.transaction()?;
    let now = chrono::Utc::now().timestamp();
    let due = {
        let mut stmt = db.prepare(
            "SELECT account,id,json_extract(document,'$.HealthCheckConfig.ChildHealthChecks')
             FROM route53_health_checks
             WHERE (json_extract(document,'$.HealthCheckConfig.Port') IS NULL
                    OR json_extract(document,'$.HealthCheckConfig.Disabled'))
               AND coalesce(json_extract(internal,'$.NextMetric'),0) <= ?1
             ORDER BY account,id LIMIT 100",
        )?;
        stmt.query_map([now], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, Option<String>>(2)?))
        })?.collect::<Result<Vec<_>, _>>()?
    };
    let mut evaluated = BTreeMap::new();
    let mut ctx = super::probes::metric_context(String::new());
    for (account, identifier, raw) in due {
        if account != ctx.account {
            evaluated.clear();
            ctx.account = account;
        }
        let children = raw.as_deref().map(serde_json::from_str::<Vec<String>>).transpose()?;
        let sample = || -> Result<_, Error> {
            let healthy = evaluate_tree(&db, &ctx, &identifier, &mut evaluated)?;
            let dimensions = json!([{"Name":"HealthCheckId","Value":identifier}]);
            let mut metrics = vec![json!({"MetricName":"HealthCheckStatus","Unit":"None",
                "Value":u8::from(healthy),"Dimensions":dimensions,"Timestamp":now})];
            if let Some(children) = children {
                let mut count = 0;
                for child in children {
                    match evaluate_tree(&db, &ctx, &child, &mut evaluated) {
                        Ok(healthy) => count += usize::from(healthy),
                        Err(error) if error.code == "NoSuchHealthCheck" => {}
                        Err(error) => return Err(error),
                    }
                }
                metrics.push(json!({"MetricName":"ChildHealthCheckHealthyCount","Unit":"Count",
                    "Value":count,"Dimensions":dimensions,"Timestamp":now}));
            }
            Ok(metrics)
        };
        let delay = match sample() {
            Ok(metrics) => {
                crate::service_metrics::enqueue(&db, &ctx,
                    &json!({"Namespace":"AWS/Route53","MetricData":metrics}))?;
                60
            }
            Err(error) => {
                // A snapshot may refer to an alarm unavailable in this build.
                tracing::warn!(%error, %identifier, "Health check metric sample will retry");
                10
            }
        };
        db.execute("UPDATE route53_health_checks SET internal=json_set(internal,'$.NextMetric',?3) WHERE account=?1 AND id=?2",
            params![ctx.account,identifier,now+delay])?;
    }
    db.commit()?;
    Ok(())
}

fn evaluate(
    db: &Connection,
    ctx: &Context,
    doc: &Value,
    mut internal: Value,
    evaluated: &BTreeMap<String, bool>,
) -> Result<bool, Error> {
    let config = &doc["HealthCheckConfig"];
    if config.get("Port").is_some() && config["Disabled"] != true {
        return Ok(internal["Healthy"].as_bool().unwrap_or(true) ^ (config["Inverted"] == true));
    }
    let calculated = config["Type"] == "CALCULATED";
    let now = chrono::Utc::now();
    if !calculated && internal["CheckedSecond"] == now.timestamp() {
        return Ok(internal["Healthy"] == true);
    }
    let disabled = config["Disabled"] == true;
    let mut base = true;
    if !disabled && calculated {
        let threshold = config["HealthThreshold"].as_u64().unwrap();
        let count = list(config, "ChildHealthChecks")
            .iter()
            .filter(|child| evaluated.get(child.as_str().unwrap()) == Some(&true))
            .count();
        base = count as u64 >= threshold;
    } else if !disabled {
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
    save(db, ctx, doc, &internal)?;
    Ok(result)
}
fn tagset(db: &Connection, ctx: &Context, kind: &str, identifier: &str) -> Result<Value, Error> {
    let internal = if kind == "healthchecksource" {
        sources::load(db, ctx, identifier)?.1
    } else {
        load(db, ctx, identifier)?.1
    };
    Ok(json!({"ResourceType":kind,"ResourceId":identifier,"Tags":internal["Tags"]}))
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
        ("GET", ["checkeripranges"]) => (
            "GetCheckerIpRanges",
            json!({"CheckerIpRanges":["127.0.0.1/32"]}),
        ),
        ("POST", ["healthcheck"]) => {
            let reference = required(input, "CallerReference")?;
            if reference.len() > 64 {
                return Err(invalid("CallerReference exceeds 64 characters"));
            }
            let config = config(db, ctx, &input["HealthCheckConfig"])?;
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
            delegation::check_limit(db, ctx, "MAX_HEALTH_CHECKS_BY_OWNER")?;
            let identifier = uuid::Uuid::new_v4().to_string();
            validate_children(db, ctx, &config, &identifier)?;
            let mut doc = json!({"Id":identifier,"CallerReference":reference,"HealthCheckConfig":config,"HealthCheckVersion":1});
            if config["Type"] == "CLOUDWATCH_METRIC" {
                doc["CloudWatchAlarmConfiguration"] = alarm(db, ctx, &config)?;
            }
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
        ("GET", ["healthcheck"] | ["healthchecks", "source", _]) => {
            let source = parts.get(2).copied();
            if let Some(identifier) = source {
                sources::get(db, ctx, identifier)?;
            }
            let max = integer(query, "maxitems", 1000, u64::MAX)?.min(1000);
            if max == 0 {
                return Err(invalid("MaxItems must be positive"));
            }
            let marker = text(query, "marker");
            let mut statement=db.prepare("SELECT document FROM route53_health_checks WHERE account=?1 AND id>=?2
                AND (?4 IS NULL OR json_extract(document,'$.HealthCheckConfig.HealthCheckSourceId')=?4)
                ORDER BY id LIMIT ?3")?;
            let mut rows = statement
                .query_map(
                    params![ctx.account, marker, (max + 1) as i64, source],
                    |r| r.get::<_, String>(0),
                )?
                .map(|r| Ok(serde_json::from_str::<Value>(&r?)?))
                .collect::<Result<Vec<_>, Error>>()?;
            let next = (rows.len() > max as usize).then(|| rows.pop().unwrap()["Id"].take());
            let mut out = json!({"HealthChecks":rows,"Marker":marker,"IsTruncated":next.is_some(),"MaxItems":max.to_string()});
            if let Some(marker) = next {
                out["NextMarker"] = marker;
            }
            (
                if source.is_some() {
                    "ListHealthChecksBySource"
                } else {
                    "ListHealthChecks"
                },
                out,
            )
        }
        ("GET", ["healthcheck", identifier]) => {
            let (doc, _) = load(db, ctx, identifier)?;
            ("GetHealthCheck", json!({"HealthCheck":doc}))
        }
        ("DELETE", ["healthcheck", identifier]) => {
            let (doc, _) = load(db, ctx, identifier)?;
            if doc.get("LinkedService").is_some() {
                return Err(Error::new(
                    "HealthCheckInUse",
                    "This health check is managed by another AWS service",
                ));
            }
            db.execute(
                "DELETE FROM route53_health_checks WHERE account=?1 AND id=?2",
                params![ctx.account, id(identifier)],
            )?;
            ("DeleteHealthCheck", json!({}))
        }
        ("POST", ["healthcheck", identifier]) => {
            let (mut doc, mut internal) = load(db, ctx, identifier)?;
            if doc.get("LinkedService").is_some() {
                return Err(invalid("This health check is managed by another AWS service"));
            }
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
                if key == "HealthCheckVersion" || key == "ResetElements" {
                    continue;
                }
                if !matches!(
                    key.as_str(),
                    "AlarmIdentifier"
                        | "InsufficientDataHealthStatus"
                        | "Inverted"
                        | "Disabled"
                        | "HealthThreshold"
                        | "ChildHealthChecks"
                        | "Regions"
                        | "IPAddress"
                        | "Port"
                        | "ResourcePath"
                        | "FullyQualifiedDomainName"
                        | "SearchString"
                        | "HealthCheckSourceId"
                        | "EnableSNI"
                        | "FailureThreshold"
                ) {
                    return Err(Error::unsupported(&format!(
                        "Health-check update field {key}"
                    )));
                }
                next[key] = value.clone();
            }
            if let Some(reset) = input.get("ResetElements") {
                let reset = reset
                    .as_array()
                    .filter(|r| r.len() <= 64)
                    .ok_or_else(|| invalid("Invalid ResetElements"))?;
                for element in reset {
                    let key = element
                        .as_str()
                        .ok_or_else(|| invalid("Invalid ResetElements"))?;
                    let network = next.get("Port").is_some();
                    if !((key == "ChildHealthChecks" && next["Type"] == "CALCULATED")
                        || (matches!(key, "FullyQualifiedDomainName" | "Regions") && network)
                        || (key == "ResourcePath" && network && next["Type"] != "TCP"))
                    {
                        return Err(invalid(
                            "Unsupported ResetElements value for this health check",
                        ));
                    }
                    if input.get(key).is_some() {
                        return Err(invalid(&format!("Cannot set and reset {key} together")));
                    }
                    next.as_object_mut().unwrap().remove(key);
                }
            }
            next = config(db, ctx, &next)?;
            if input.get("ChildHealthChecks").is_some() {
                validate_children(db, ctx, &next, required(&doc, "Id")?)?;
            }
            if input.get("AlarmIdentifier").is_some() {
                doc["CloudWatchAlarmConfiguration"] = alarm(db, ctx, &next)?;
                internal.as_object_mut().unwrap().remove("LastKnownHealthy");
            }
            update_config(db, ctx, &mut doc, internal, next)?;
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
            let time = &internal[if failure { "LastFailureTime" } else { "CheckedTime" }];
            let observations = if let Some(checkers) = internal[if failure { "Failures" } else { "Checkers" }].as_object() {
                CHECKER_REGIONS.into_iter().filter_map(|region| {
                    let checker = checkers.get(region)?;
                    let report = if failure { checker } else { &checker["Report"] };
                    Some(json!({"IPAddress":"127.0.0.1","Region":region,"StatusReport":report}))
                }).collect()
            } else if time.is_null() {
                vec![]
            } else {
                let status = if !failure && ok {
                    "Success: local health check is healthy"
                } else if failure || internal["LastFailureTime"] == *time {
                    internal["LastFailureReason"].as_str().unwrap_or("Failure: local health check is unhealthy")
                } else {
                    "Failure: local health check is unhealthy"
                };
                let config = &doc["HealthCheckConfig"];
                let report = json!({"Status": status, "CheckedTime": time});
                if config.get("Port").is_some() {
                    // Disabled checks and snapshots predating regional observations.
                    let regions = if failure {
                        &internal["LastFailureRegions"]
                    } else {
                        &config["Regions"]
                    };
                    let observation = |region: &str| {
                        json!({"IPAddress":"127.0.0.1","Region":region,"StatusReport":report})
                    };
                    match regions.as_array() {
                        Some(selected) => selected.iter().filter_map(Value::as_str).map(observation).collect(),
                        None => CHECKER_REGIONS.into_iter().map(observation).collect(),
                    }
                } else {
                    vec![json!({"Region":config["AlarmIdentifier"]["Region"],"StatusReport":report})]
                }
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
        ("POST", ["tags", kind]) => {
            let ids = list(input, "ResourceIds");
            if !(1..=10).contains(&ids.len()) {
                return Err(invalid("ResourceIds requires 1 to 10 IDs"));
            }
            let mut sets = Vec::new();
            for identifier in ids {
                sets.push(tagset(
                    db,
                    ctx,
                    kind,
                    identifier
                        .as_str()
                        .ok_or_else(|| invalid("Invalid resource ID"))?,
                )?);
            }
            ("ListTagsForResources", json!({"ResourceTagSets":sets}))
        }
        ("GET" | "POST", ["tags", kind, identifier]) => {
            let set = tagset(db, ctx, kind, identifier)?;
            if method == Method::GET {
                ("ListTagsForResource", json!({"ResourceTagSet":set}))
            } else {
                let mut tags = list(&set, "Tags")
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
                let tags = json!(
                    tags.into_iter()
                        .map(|(k, v)| json!({"Key":k,"Value":v}))
                        .collect::<Vec<_>>()
                );
                let table = if *kind == "healthchecksource" {
                    "route53_health_sources"
                } else {
                    "route53_health_checks"
                };
                db.execute(&format!("UPDATE {table} SET internal=json_set(internal,'$.Tags',json(?3)) WHERE account=?1 AND id=?2"),params![ctx.account,identifier,tags.to_string()])?;
                ("ChangeTagsForResource", json!({}))
            }
        }
        _ => return Err(Error::unsupported("Route53 health-check operation")),
    };
    Ok((status, action, result))
}

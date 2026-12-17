//! Deterministic local novelty detection, not the managed CloudWatch training model.
use super::*;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
fn missing() -> Error {
    Error::new(
        "ResourceNotFoundException",
        "Log anomaly detector or anomaly does not exist",
    )
}
fn load(db: &Connection, ctx: &Context, arn: &str) -> Result<(String, Value), Error> {
    let row:Option<(String,String)>=db.query_row("SELECT group_id,document FROM logs_anomaly_detectors WHERE account=?1 AND region=?2 AND arn=?3",params![ctx.account,ctx.region,arn],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    let (group, raw) = row.ok_or_else(missing)?;
    Ok((group, serde_json::from_str(&raw)?))
}
fn save(db: &Connection, arn: &str, document: &Value) -> Result<(), Error> {
    db.execute(
        "UPDATE logs_anomaly_detectors SET document=?2 WHERE arn=?1",
        params![arn, document.to_string()],
    )?;
    Ok(())
}
fn frequency(value: &str) -> Result<i64, Error> {
    Ok(match value {
        "ONE_MIN" => 60,
        "FIVE_MIN" => 300,
        "TEN_MIN" => 600,
        "FIFTEEN_MIN" => 900,
        "THIRTY_MIN" => 1800,
        "ONE_HOUR" => 3600,
        _ => return Err(invalid("Invalid evaluationFrequency")),
    })
}
fn validate(input: &Value) -> Result<(), Error> {
    if let Some(value) = optional(input, "evaluationFrequency")? {
        frequency(value)?;
    }
    if let Some(value) = optional(input, "filterPattern")? {
        filter::Pattern::parse(value)?;
    }
    if input
        .get("anomalyVisibilityTime")
        .is_some_and(|v| !v.as_i64().is_some_and(|n| (7..=90).contains(&n)))
    {
        return Err(invalid("anomalyVisibilityTime must be 7 to 90 days"));
    }
    if input.get("kmsKeyId").is_some() {
        return Err(Error::unsupported(
            "KMS encryption for local log anomaly detectors",
        ));
    }
    if let Some(tags) = input.get("tags") {
        valid_tags(tags)?;
    }
    Ok(())
}
fn plaintext(db: &Connection, group_id: &str, group: &Value) -> Result<(), Error> {
    if group.get("kmsKeyId").is_some() || db.query_row("SELECT EXISTS(SELECT 1 FROM logs_events e JOIN logs_streams s ON e.stream_id=s.id WHERE s.group_id=?1 AND e.kms_key IS NOT NULL)",[group_id],|r|r.get::<_,bool>(0))? {return Err(Error::unsupported("Local log anomaly analysis of encrypted log groups"));}
    Ok(())
}
fn normalizer() -> &'static regex::Regex {
    static NORMALIZER: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
        regex::Regex::new(r"(?i)\b[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}\b|\b(?:[0-9]{1,3}\.){3}[0-9]{1,3}\b|\b[0-9]+(?:\.[0-9]+)?\b").expect("log token pattern")
    });
    &NORMALIZER
}
fn supported<'a>(mut events: impl Iterator<Item = &'a str>) -> bool {
    events.all(|message| {
        message.len() <= 65536 && normalizer().find_iter(message).take(2049).count() <= 2048
    })
}
fn fail(db: &Connection, arn: &str, doc: &mut Value, reason: &str) -> Result<(), Error> {
    doc["anomalyDetectorStatus"] = json!("FAILED");
    doc["localFailureReason"] = json!(reason);
    tracing::warn!(detector=%arn,%reason,"Local log anomaly analysis paused; UpdateLogAnomalyDetector can re-enable it");
    save(db, arn, doc)
}
fn public(mut doc: Value) -> Value {
    doc.as_object_mut().unwrap().remove("localFailureReason");
    doc
}
fn pattern(message: &str, regex: &regex::Regex) -> (String, String, Vec<Value>) {
    let message = message.split_whitespace().collect::<Vec<_>>().join(" ");
    let mut template = String::new();
    let mut tokens = Vec::new();
    let mut start = 0;
    let mut dynamic = 0;
    for matched in regex.find_iter(&message) {
        if start < matched.start() {
            let literal = &message[start..matched.start()];
            template.push_str(literal);
            tokens.push(json!({"isDynamic":false,"tokenString":literal}));
        }
        template.push_str("<*>");
        dynamic += 1;
        tokens.push(json!({"isDynamic":true,"tokenString":"<*>","dynamicTokenPosition":dynamic,"enumerations":{matched.as_str():1}}));
        start = matched.end();
    }
    if start < message.len() {
        template.push_str(&message[start..]);
        tokens.push(json!({"isDynamic":false,"tokenString":&message[start..]}));
    }
    if template.is_empty() {
        template = "<empty>".into();
        tokens.push(json!({"isDynamic":false,"tokenString":"<empty>"}));
    }
    let digest = format!("{:x}", Sha256::digest(template.as_bytes()));
    (digest[..32].into(), template, tokens)
}
fn merge_tokens(target: &mut Value, tokens: &[Value]) {
    for (old, new) in target.as_array_mut().unwrap().iter_mut().zip(tokens) {
        if new["isDynamic"] != true {
            continue;
        }
        for (key, count) in new["enumerations"].as_object().unwrap() {
            let values = old["enumerations"].as_object_mut().unwrap();
            if values.len() < 20 || values.contains_key(key) {
                let n = values.get(key).and_then(Value::as_u64).unwrap_or(0);
                values.insert(
                    key.clone(),
                    json!(n.saturating_add(count.as_u64().unwrap())),
                );
            }
        }
    }
}
fn analyze<'a>(
    db: &Connection,
    arn: &str,
    detector: &Value,
    events: impl Iterator<Item = (i64, &'a str)>,
    baseline: bool,
) -> Result<(), Error> {
    let regex = normalizer();
    let filter = filter::Pattern::parse(detector["filterPattern"].as_str().unwrap_or(""))?;
    let seconds = frequency(required(detector, "evaluationFrequency")?)?;
    let mut patterns: BTreeMap<String, Value> = BTreeMap::new();
    for (timestamp, message) in events {
        if !filter.matches(message) {
            continue;
        }
        let (id, template, tokens) = pattern(message, &regex);
        let timestamp = timestamp / 1000;
        if !patterns.contains_key(&id) {
            let stored:Option<String>=db.query_row("SELECT document FROM logs_anomaly_patterns WHERE detector=?1 AND pattern_id=?2",params![arn,id],|r|r.get(0)).optional()?;
            patterns.insert(id.clone(),stored.map(|s|serde_json::from_str::<Value>(&s)).transpose()?.unwrap_or_else(||json!({"patternString":template,"patternTokens":tokens,"baseline":baseline,"firstSeen":timestamp,"lastSeen":timestamp,"histogram":{},"logSamples":[],"count":0})));
        }
        let record = patterns.get_mut(&id).unwrap();
        // Newly allocated token counts already include this first occurrence.
        if record["count"].as_u64().unwrap_or(0) > 0 {
            merge_tokens(&mut record["patternTokens"], &tokens);
        }
        record["count"] = json!(record["count"].as_u64().unwrap_or(0).saturating_add(1));
        record["firstSeen"] = json!(record["firstSeen"].as_i64().unwrap().min(timestamp));
        record["lastSeen"] = json!(record["lastSeen"].as_i64().unwrap().max(timestamp));
        let bucket = (timestamp / seconds * seconds).to_string();
        let count = record["histogram"][&bucket].as_u64().unwrap_or(0);
        record["histogram"][&bucket] = json!(count + 1);
        let histogram = record["histogram"].as_object_mut().unwrap();
        while histogram.len() > 100 {
            let key = histogram
                .keys()
                .min_by_key(|k| k.parse::<i64>().unwrap_or(0))
                .unwrap()
                .clone();
            histogram.remove(&key);
        }
        let samples = record["logSamples"].as_array_mut().unwrap();
        if samples.len() < 10 {
            samples.push(json!({"timestamp":timestamp*1000,"message":message}));
        }
    }
    for (id, mut record) in patterns {
        if now() / 1000 - record["firstSeen"].as_i64().unwrap()
            > detector["anomalyVisibilityTime"].as_i64().unwrap() * 86400
        {
            record["baseline"] = json!(true);
        }
        db.execute("INSERT INTO logs_anomaly_patterns(detector,pattern_id,document) VALUES(?1,?2,?3) ON CONFLICT(detector,pattern_id) DO UPDATE SET document=excluded.document",params![arn,id,record.to_string()])?;
        let previous: Option<String> = db
            .query_row(
                "SELECT document FROM logs_anomalies WHERE detector=?1 AND pattern_id=?2",
                params![arn, id],
                |r| r.get(0),
            )
            .optional()?;
        if record["baseline"] == true && previous.is_none() {
            continue;
        }
        let mut anomaly=previous.map(|s|serde_json::from_str::<Value>(&s)).transpose()?.unwrap_or_else(|| {
            let upper=record["patternString"].as_str().unwrap().to_uppercase();
            json!({"anomalyId":uuid::Uuid::new_v4().to_string(),"patternId":id,"anomalyDetectorArn":arn,"description":"New local log pattern absent from the detector's initial baseline","priority":if upper.contains("FATAL")||upper.contains("ERROR"){"HIGH"}else if upper.contains("WARN"){"MEDIUM"}else{"LOW"},"logGroupArnList":detector["logGroupArnList"],"suppressed":false})
        });
        for key in [
            "patternString",
            "patternTokens",
            "firstSeen",
            "lastSeen",
            "histogram",
            "logSamples",
        ] {
            anomaly[key] = record[key].clone();
        }
        refresh(&mut anomaly, detector, record["baseline"] == true);
        db.execute("INSERT INTO logs_anomalies(detector,id,pattern_id,document) VALUES(?1,?2,?3,?4) ON CONFLICT(detector,id) DO UPDATE SET document=excluded.document",params![arn,required(&anomaly,"anomalyId")?,id,anomaly.to_string()])?;
    }
    Ok(())
}
fn refresh(anomaly: &mut Value, detector: &Value, baseline: bool) {
    let now = now() / 1000;
    let expired = now - anomaly["firstSeen"].as_i64().unwrap()
        > detector["anomalyVisibilityTime"].as_i64().unwrap() * 86400;
    if anomaly["suppressed"] == true
        && anomaly["suppressedUntil"]
            .as_i64()
            .is_some_and(|end| end != 0 && end <= now)
    {
        anomaly["suppressed"] = json!(false);
    }
    anomaly["state"] = json!(if baseline || expired {
        "Baseline"
    } else if anomaly["suppressed"] == true {
        "Suppressed"
    } else {
        "Active"
    });
    anomaly["active"] = json!(
        !baseline
            && !expired
            && anomaly["suppressed"] != true
            && detector["anomalyDetectorStatus"] == "ANALYZING"
            && now - anomaly["lastSeen"].as_i64().unwrap()
                <= frequency(detector["evaluationFrequency"].as_str().unwrap()).unwrap()
    );
}
pub(super) fn ingest(
    db: &Connection,
    ctx: &Context,
    group_id: &str,
    group: &Value,
    events: &[(i64, &str)],
) -> Result<(), Error> {
    let mut stmt =
        db.prepare("SELECT arn,document FROM logs_anomaly_detectors WHERE group_id=?1")?;
    let rows = stmt
        .query_map([group_id], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    for (arn, raw) in rows {
        let mut doc: Value = serde_json::from_str(&raw)?;
        if doc["anomalyDetectorStatus"] != "ANALYZING" {
            continue;
        }
        if group.get("kmsKeyId").is_some() {
            fail(
                db,
                &arn,
                &mut doc,
                "Encrypted log group analysis is unsupported locally",
            )?;
            continue;
        }
        if !supported(events.iter().map(|(_, message)| *message)) {
            fail(
                db,
                &arn,
                &mut doc,
                "Local analysis accepts events up to 64 KiB and 2048 dynamic tokens; raw events remain stored",
            )?;
            continue;
        }
        analyze(
            db,
            &arn,
            &doc,
            events.iter().map(|(time, message)| (*time, *message)),
            false,
        )?;
    }
    let _ = ctx;
    Ok(())
}

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if action == "CreateLogAnomalyDetector" {
        validate(input)?;
        let groups = input["logGroupArnList"]
            .as_array()
            .filter(|v| v.len() == 1)
            .ok_or_else(|| invalid("Exactly one log group ARN is required"))?;
        let requested = groups[0]
            .as_str()
            .filter(|s| s.starts_with("arn:"))
            .ok_or_else(|| invalid("A log group ARN is required"))?;
        let (group_id, group) = group(db, ctx, requested)?;
        if group["logGroupClass"] != "STANDARD" {
            return Err(invalid("Anomaly detection requires a STANDARD log group"));
        }
        plaintext(db, &group_id, &group)?;
        if input.get("detectorName").is_some() {
            required(input, "detectorName")?;
        }
        let arn = format!(
            "arn:{}:logs:{}:{}:anomaly-detector:{}",
            ctx.partition(),
            ctx.region,
            ctx.account,
            uuid::Uuid::new_v4()
        );
        let mut doc = json!({"anomalyDetectorArn":arn,"logGroupArnList":[group["logGroupArn"]],"evaluationFrequency":"FIVE_MIN","filterPattern":"","anomalyVisibilityTime":21,"anomalyDetectorStatus":"ANALYZING","creationTimeStamp":now(),"lastModifiedTimeStamp":now()});
        for field in [
            "detectorName",
            "evaluationFrequency",
            "filterPattern",
            "anomalyVisibilityTime",
        ] {
            if let Some(value) = input.get(field) {
                doc[field] = value.clone();
            }
        }
        db.execute("INSERT INTO logs_anomaly_detectors(arn,account,region,group_id,document,tags) VALUES(?1,?2,?3,?4,?5,?6)",params![arn,ctx.account,ctx.region,group_id,doc.to_string(),input.get("tags").cloned().unwrap_or(json!({})).to_string()])?;
        let mut cursor = 0;
        loop {
            let mut statement=db.prepare("SELECT e.id,e.timestamp,e.message FROM logs_events e JOIN logs_streams s ON e.stream_id=s.id WHERE s.group_id=?1 AND e.id>?2 ORDER BY e.id LIMIT 128")?;
            let rows = statement
                .query_map(params![group_id, cursor], |r| {
                    Ok((
                        r.get::<_, i64>(0)?,
                        r.get::<_, i64>(1)?,
                        r.get::<_, String>(2)?,
                    ))
                })?
                .collect::<Result<Vec<_>, _>>()?;
            if rows.is_empty() {
                break;
            }
            cursor = rows.last().unwrap().0;
            if !supported(rows.iter().map(|(_, _, message)| message.as_str())) {
                fail(
                    db,
                    &arn,
                    &mut doc,
                    "Historical event exceeds local analysis limit of 64 KiB or 2048 dynamic tokens; raw events remain stored",
                )?;
                break;
            }
            analyze(
                db,
                &arn,
                &doc,
                rows.iter()
                    .map(|(_, time, message)| (*time, message.as_str())),
                true,
            )?;
        }
        return Ok(json!({"anomalyDetectorArn":arn}));
    }
    if action == "ListLogAnomalyDetectors" {
        let filter = optional(input, "filterLogGroupArn")?
            .map(|a| group(db, ctx, a).map(|(id, _)| id))
            .transpose()?;
        let mut stmt=db.prepare("SELECT arn,group_id,document FROM logs_anomaly_detectors WHERE account=?1 AND region=?2")?;
        let mut rows = Vec::new();
        for row in stmt.query_map(params![ctx.account, ctx.region], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
            ))
        })? {
            let (arn, id, raw) = row?;
            if filter.as_ref().is_none_or(|f| *f == id) {
                rows.push((arn, public(serde_json::from_str(&raw)?)));
            }
        }
        return page(ctx, action, input, "", rows, "anomalyDetectors", false);
    }
    if action == "ListAnomalies" && input.get("anomalyDetectorArn").is_none() {
        let mut stmt =
            db.prepare("SELECT arn FROM logs_anomaly_detectors WHERE account=?1 AND region=?2")?;
        let arns = stmt
            .query_map(params![ctx.account, ctx.region], |r| r.get::<_, String>(0))?
            .collect::<Result<Vec<_>, _>>()?;
        let mut rows = Vec::new();
        for arn in arns {
            let (_, detector) = load(db, ctx, &arn)?;
            rows.extend(list(db, &arn, &detector, input)?);
        }
        return page(ctx, action, input, "", rows, "anomalies", false);
    }
    let tag = matches!(
        action,
        "TagResource" | "UntagResource" | "ListTagsForResource"
    );
    let arn = required(
        input,
        if tag {
            "resourceArn"
        } else {
            "anomalyDetectorArn"
        },
    )?;
    let (group_id, mut doc) = load(db, ctx, arn)?;
    match action {
        "GetLogAnomalyDetector" => {
            doc.as_object_mut().unwrap().remove("anomalyDetectorArn");
            Ok(public(doc))
        }
        "DeleteLogAnomalyDetector" => {
            db.execute("DELETE FROM logs_anomaly_detectors WHERE arn=?1", [arn])?;
            Ok(json!({}))
        }
        "UpdateLogAnomalyDetector" => {
            validate(input)?;
            let enabled = input["enabled"]
                .as_bool()
                .ok_or_else(|| invalid("enabled must be boolean"))?;
            if enabled {
                let (_, group) = group(db, ctx, doc["logGroupArnList"][0].as_str().unwrap())?;
                plaintext(db, &group_id, &group)?;
            }
            for field in [
                "evaluationFrequency",
                "filterPattern",
                "anomalyVisibilityTime",
            ] {
                if let Some(value) = input.get(field) {
                    doc[field] = value.clone();
                }
            }
            doc["anomalyDetectorStatus"] = json!(if enabled { "ANALYZING" } else { "PAUSED" });
            doc.as_object_mut().unwrap().remove("localFailureReason");
            doc["lastModifiedTimeStamp"] = json!(now());
            save(db, arn, &doc)?;
            Ok(json!({}))
        }
        "ListAnomalies" => page(
            ctx,
            action,
            input,
            arn,
            list(db, arn, &doc, input)?,
            "anomalies",
            false,
        ),
        "UpdateAnomaly" => update(db, arn, &doc, input),
        "TagResource" | "UntagResource" | "ListTagsForResource" => {
            let raw: String = db.query_row(
                "SELECT tags FROM logs_anomaly_detectors WHERE arn=?1",
                [arn],
                |r| r.get(0),
            )?;
            let mut tags: Value = serde_json::from_str(&raw)?;
            if action == "TagResource" {
                valid_tags(&input["tags"])?;
                for (key, value) in input["tags"].as_object().unwrap() {
                    tags[key] = value.clone();
                }
                valid_tags(&tags)?;
            }
            if action == "UntagResource" {
                for key in input["tagKeys"]
                    .as_array()
                    .ok_or_else(|| invalid("tagKeys must be an array"))?
                {
                    tags.as_object_mut()
                        .unwrap()
                        .remove(key.as_str().ok_or_else(|| invalid("Invalid tag key"))?);
                }
            }
            if action == "ListTagsForResource" {
                Ok(json!({"tags":tags}))
            } else {
                db.execute(
                    "UPDATE logs_anomaly_detectors SET tags=?2 WHERE arn=?1",
                    params![arn, tags.to_string()],
                )?;
                Ok(json!({}))
            }
        }
        _ => Err(Error::unsupported(action)),
    }
}
fn list(
    db: &Connection,
    arn: &str,
    detector: &Value,
    input: &Value,
) -> Result<Vec<(String, Value)>, Error> {
    let state = optional(input, "suppressionState")?;
    if state.is_some_and(|s| !matches!(s, "SUPPRESSED" | "UNSUPPRESSED")) {
        return Err(invalid("Invalid suppressionState"));
    }
    let mut stmt=db.prepare("SELECT a.id,a.document,p.document FROM logs_anomalies a JOIN logs_anomaly_patterns p ON a.detector=p.detector AND a.pattern_id=p.pattern_id WHERE a.detector=?1")?;
    let mut result = Vec::new();
    for row in stmt.query_map([arn], |r| {
        Ok((
            r.get::<_, String>(0)?,
            r.get::<_, String>(1)?,
            r.get::<_, String>(2)?,
        ))
    })? {
        let (id, raw, pattern) = row?;
        let mut doc: Value = serde_json::from_str(&raw)?;
        let pattern: Value = serde_json::from_str(&pattern)?;
        refresh(&mut doc, detector, pattern["baseline"] == true);
        if state.is_none_or(|s| (s == "SUPPRESSED") == (doc["suppressed"] == true)) {
            result.push((id, doc));
        }
    }
    Ok(result)
}
fn update(db: &Connection, arn: &str, detector: &Value, input: &Value) -> Result<Value, Error> {
    let anomaly = optional(input, "anomalyId")?;
    let pattern = optional(input, "patternId")?;
    if anomaly.is_some() == pattern.is_some() {
        return Err(invalid("Specify exactly one anomalyId or patternId"));
    }
    if anomaly.is_some_and(|id| id.len() != 36) || pattern.is_some_and(|id| id.len() != 32) {
        return Err(invalid("Invalid anomalyId or patternId length"));
    }
    let baseline = input
        .get("baseline")
        .map(|v| {
            v.as_bool()
                .ok_or_else(|| invalid("baseline must be boolean"))
        })
        .transpose()?
        .unwrap_or(false);
    let suppression = optional(input, "suppressionType")?;
    let until = match suppression {
        Some("INFINITE") => Some(0),
        Some("LIMITED") => {
            let period = &input["suppressionPeriod"];
            let value = period["value"]
                .as_i64()
                .filter(|n| *n > 0)
                .ok_or_else(|| invalid("Suppression value must be positive"))?;
            let unit = match required(period, "suppressionUnit")? {
                "SECONDS" => 1,
                "MINUTES" => 60,
                "HOURS" => 3600,
                _ => return Err(invalid("Invalid suppressionUnit")),
            };
            Some(
                value
                    .checked_mul(unit)
                    .and_then(|n| (now() / 1000).checked_add(n))
                    .ok_or_else(|| invalid("Suppression period is too large"))?,
            )
        }
        Some(_) => return Err(invalid("Invalid suppressionType")),
        None => {
            if input.get("suppressionPeriod").is_some() {
                return Err(invalid("suppressionPeriod requires suppressionType"));
            }
            None
        }
    };
    let row:Option<(String,String,String)>=db.query_row("SELECT id,pattern_id,document FROM logs_anomalies WHERE detector=?1 AND ((?2 IS NOT NULL AND id=?2) OR (?3 IS NOT NULL AND pattern_id=?3))",params![arn,anomaly,pattern],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
    let (id, pattern_id, raw) = row.ok_or_else(missing)?;
    let mut doc: Value = serde_json::from_str(&raw)?;
    if baseline {
        db.execute("UPDATE logs_anomaly_patterns SET document=json_set(document,'$.baseline',json('true')) WHERE detector=?1 AND pattern_id=?2",params![arn,pattern_id])?;
    }
    doc["suppressed"] = json!(until.is_some());
    doc["isPatternLevelSuppression"] = json!(pattern.is_some());
    if let Some(until) = until {
        doc["suppressedUntil"] = json!(until);
        doc["suppressedDate"] = json!(now() / 1000);
    } else {
        doc.as_object_mut().unwrap().remove("suppressedUntil");
        doc.as_object_mut().unwrap().remove("suppressedDate");
    }
    let previous: String = db.query_row(
        "SELECT document FROM logs_anomaly_patterns WHERE detector=?1 AND pattern_id=?2",
        params![arn, pattern_id],
        |r| r.get(0),
    )?;
    let previous: Value = serde_json::from_str(&previous)?;
    refresh(&mut doc, detector, previous["baseline"] == true);
    db.execute(
        "UPDATE logs_anomalies SET document=?3 WHERE detector=?1 AND id=?2",
        params![arn, id, doc.to_string()],
    )?;
    Ok(json!({}))
}

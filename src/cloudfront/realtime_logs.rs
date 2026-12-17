//! Sampled viewer records delivered asynchronously to colocated native Kinesis.
//! Delivery is best effort: stale destinations are dropped; transient failures
//! expire after ten attempts or fifteen minutes. sc-bytes counts response body
//! bytes, excluding HTTP/TLS wire headers, as the existing viewer capture does.
use super::*;
#[cfg(feature = "kinesis")]
use base64::{Engine, engine::general_purpose::STANDARD};

// AWS emits selected fields in this fixed order, regardless of request order.
const FIELDS: &[(&str, Option<usize>)] = &[
    ("timestamp", None),
    ("c-ip", Some(4)),
    ("time-to-first-byte", Some(27)),
    ("sc-status", Some(8)),
    ("sc-bytes", Some(3)),
    ("cs-method", Some(5)),
    ("cs-protocol", Some(16)),
    ("cs-host", Some(15)),
    ("cs-uri-stem", None),
    ("x-edge-location", Some(2)),
    ("x-edge-request-id", Some(14)),
    ("x-host-header", Some(6)),
    ("time-taken", Some(18)),
    ("cs-protocol-version", Some(23)),
    ("c-ip-version", None),
    ("cs-user-agent", Some(10)),
    ("cs-referer", Some(9)),
    ("cs-cookie", None),
    ("cs-uri-query", Some(11)),
    ("x-edge-response-result-type", Some(22)),
    ("x-forwarded-for", Some(19)),
    ("x-edge-result-type", Some(13)),
    ("sc-content-type", Some(29)),
    ("sc-content-len", Some(30)),
    ("sc-range-start", Some(31)),
    ("sc-range-end", Some(32)),
    ("c-port", Some(26)),
    ("x-edge-detailed-result-type", Some(28)),
    ("cs-accept-encoding", None),
    ("cs-accept", None),
    ("cache-behavior-path-pattern", None),
    ("cs-header-names", None),
    ("cs-headers-count", None),
];
pub(crate) fn migrate(db: &Connection) -> Result<(), Error> {
    db.execute_batch("CREATE TABLE IF NOT EXISTS cloudfront_realtime_configs(partition TEXT NOT NULL,account TEXT NOT NULL,name TEXT NOT NULL,document TEXT NOT NULL,targets TEXT NOT NULL,PRIMARY KEY(partition,account,name));
        CREATE TABLE IF NOT EXISTS cloudfront_realtime_deliveries(id INTEGER PRIMARY KEY AUTOINCREMENT,account TEXT NOT NULL,target TEXT NOT NULL,fields TEXT NOT NULL,extra TEXT NOT NULL,ready INTEGER NOT NULL,due INTEGER NOT NULL DEFAULT 0,attempts INTEGER NOT NULL DEFAULT 0);
        CREATE INDEX IF NOT EXISTS cloudfront_realtime_ready ON cloudfront_realtime_deliveries(ready,due,id);")?;
    db.execute("UPDATE cloudfront_realtime_deliveries SET ready=1,fields=json_set(fields,'$[3]','-','$[18]','-','$[13]','Error','$[28]','ProcessInterrupted'),extra=json_set(extra,'$.timestamp','-') WHERE ready=0",[])?;
    Ok(())
}
fn lookup(db: &Connection, ctx: &Context, name: &str, arn: &str) -> Result<(Value, Value), Error> {
    if name.is_empty() && arn.is_empty() {
        return Err(invalid("Specify Name or ARN"));
    }
    let row:Option<(String,String)>=db.query_row("SELECT document,targets FROM cloudfront_realtime_configs WHERE partition=?1 AND account=?2 AND (name=?3 OR json_extract(document,'$.ARN')=?4)",params![ctx.partition(),ctx.account,name,arn],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    let (document, targets) = row.ok_or_else(|| {
        error(
            "NoSuchRealtimeLogConfig",
            "Realtime log configuration does not exist",
            StatusCode::NOT_FOUND,
        )
    })?;
    let doc: Value = serde_json::from_str(&document)?;
    if (!name.is_empty() && text(&doc, "Name") != name)
        || (!arn.is_empty() && text(&doc, "ARN") != arn)
    {
        return Err(invalid("Name and ARN must identify the same configuration"));
    }
    Ok((doc, serde_json::from_str(&targets)?))
}
#[cfg(feature = "kinesis")]
fn targets(db: &Connection, ctx: &Context, endpoints: &Value) -> Result<Value, Error> {
    let endpoints = endpoints
        .as_array()
        .filter(|v| !v.is_empty())
        .ok_or_else(|| invalid("EndPoints must be a nonempty list"))?;
    let mut targets: Vec<Value> = vec![];
    for endpoint in endpoints {
        if text(endpoint, "StreamType") != "Kinesis" {
            return Err(invalid("StreamType must be Kinesis"));
        }
        let config = &endpoint["KinesisStreamConfig"];
        let arn = required(config, "StreamARN")?;
        let role = required(config, "RoleARN")?;
        let parts: Vec<_> = arn.splitn(6, ':').collect();
        let role_parts: Vec<_> = role.splitn(6, ':').collect();
        if parts.len() != 6
            || parts[0] != "arn"
            || parts[1] != ctx.partition()
            || parts[2] != "kinesis"
            || parts[3].is_empty()
            || parts[4] != ctx.account
            || !parts[5]
                .strip_prefix("stream/")
                .is_some_and(|s| !s.is_empty())
        {
            return Err(invalid(
                "StreamARN must identify a Kinesis stream in this account and partition",
            ));
        }
        if role_parts.len() != 6
            || role_parts[0] != "arn"
            || role_parts[1] != ctx.partition()
            || role_parts[2] != "iam"
            || !role_parts[3].is_empty()
            || role_parts[4] != ctx.account
            || !role_parts[5]
                .strip_prefix("role/")
                .is_some_and(|s| !s.is_empty())
        {
            return Err(invalid(
                "RoleARN must identify a role in this account and partition",
            ));
        }
        {
            let row:Option<(i64,String)>=db.query_row("SELECT id,document FROM kinesis_streams WHERE account=?1 AND region=?2 AND json_extract(document,'$.StreamARN')=?3",params![ctx.account,parts[3],arn],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
            let (id,raw)=row.ok_or_else(||Error::unsupported("Realtime logs require an existing colocated local Kinesis stream; remote destinations are not contacted"))?;
            let stream: Value = serde_json::from_str(&raw)?;
            if stream["StreamStatus"] != "ACTIVE" {
                return Err(invalid("Kinesis destination must be active"));
            }
            if text(&stream, "EncryptionType") == "KMS" {
                return Err(Error::unsupported(
                    "Encrypted Kinesis realtime log destinations",
                ));
            }
            db.execute(
                "INSERT OR IGNORE INTO kinesis_source_identities(stream,identity) VALUES(?1,?2)",
                params![id, etag()],
            )?;
            let identity: String = db.query_row(
                "SELECT identity FROM kinesis_source_identities WHERE stream=?1",
                [id],
                |r| r.get(0),
            )?;
            if targets.iter().any(|t: &Value| t["StreamARN"] == arn) {
                return Err(invalid("Duplicate realtime log destination"));
            }
            targets.push(json!({"StreamARN":arn,"Region":parts[3],"Identity":identity}));
        }
    }
    Ok(json!(targets))
}
#[cfg(not(feature = "kinesis"))]
fn targets(_db: &Connection, _ctx: &Context, _endpoints: &Value) -> Result<Value, Error> {
    Err(Error::unsupported(
        "Enable the local Kinesis module for realtime log destinations",
    ))
}

fn normalize(doc: &mut Value) -> Result<(), Error> {
    let name = required(doc, "Name")?;
    if name.len() > 128
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
    {
        return Err(invalid(
            "Name must contain 1 to 128 letters, digits, hyphens or underscores",
        ));
    }
    let rate = number(&doc["SamplingRate"])
        .filter(|v| (1..=100).contains(v))
        .ok_or_else(|| invalid("SamplingRate must be an integer from 1 to 100"))?;
    let fields = doc["Fields"]
        .as_array()
        .filter(|v| !v.is_empty())
        .ok_or_else(|| invalid("Fields must be a nonempty list"))?;
    let mut seen = std::collections::BTreeSet::new();
    for field in fields {
        let field = field.as_str().ok_or_else(|| invalid("Invalid log field"))?;
        if !FIELDS.iter().any(|(name, _)| *name == field) {
            return Err(Error::unsupported(&format!("Realtime log field {field}")));
        }
        if !seen.insert(field) {
            return Err(invalid("Duplicate realtime log field"));
        }
    }
    doc["SamplingRate"] = json!(rate);
    Ok(())
}
pub(super) fn validate_association(
    db: &Connection,
    ctx: &Context,
    behavior: &Value,
) -> Result<(), Error> {
    if let Some(arn) = behavior.get("RealtimeLogConfigArn") {
        let arn = arn
            .as_str()
            .ok_or_else(|| invalid("RealtimeLogConfigArn must be a string"))?;
        if !arn.is_empty() {
            lookup(db, ctx, "", arn)?;
        }
    }
    Ok(())
}
fn associated(doc: &Value, arn: &str) -> bool {
    let config = &doc["DistributionConfig"];
    std::iter::once(&config["DefaultCacheBehavior"])
        .chain(items(&config["CacheBehaviors"]))
        .any(|b| text(b, "RealtimeLogConfigArn") == arn)
}
pub(super) fn dispatch(
    db: &Connection,
    ctx: &Context,
    method: &Method,
    path: &str,
    query: &Value,
    input: Value,
) -> Result<Output, Error> {
    if path == "distributionsByRealtimeLogConfig" {
        let (doc, _) = lookup(
            db,
            ctx,
            text(&input, "RealtimeLogConfigName"),
            text(&input, "RealtimeLogConfigArn"),
        )?;
        let rows = control::all(db, ctx)?
            .into_iter()
            .filter(|v| associated(v, text(&doc, "ARN")))
            .map(control::summary)
            .collect();
        return Ok(Output::new(
            "DistributionList",
            control::page(rows, &input)?,
        ));
    }
    if method == Method::GET && path == "realtime-log-config" {
        let rows=db.prepare("SELECT document FROM cloudfront_realtime_configs WHERE partition=?1 AND account=?2 ORDER BY name")?.query_map(params![ctx.partition(),ctx.account],|r|r.get::<_,String>(0))?.map(|r|Ok(serde_json::from_str::<Value>(&r?)?)).collect::<Result<Vec<_>,Error>>()?;
        let max = query
            .get("MaxItems")
            .map(number)
            .unwrap_or(Some(100))
            .filter(|v| *v > 0 && *v <= 1000)
            .ok_or_else(|| invalid("Invalid MaxItems"))? as usize;
        let marker = text(query, "Marker");
        let start = if marker.is_empty() {
            0
        } else {
            rows.iter()
                .position(|v| text(v, "Name") == marker)
                .ok_or_else(|| invalid("Invalid Marker"))?
                + 1
        };
        let end = (start + max).min(rows.len());
        let truncated = end < rows.len();
        let mut result = json!({"MaxItems":max,"Marker":marker,"IsTruncated":truncated,"Items":rows[start..end]});
        if truncated {
            result["NextMarker"] = rows[end - 1]["Name"].clone();
        }
        return Ok(Output::new("RealtimeLogConfigs", result));
    }
    if path == "realtime-log-config" && method == Method::POST {
        let mut doc = input;
        normalize(&mut doc)?;
        let name = required(&doc, "Name")?.to_owned();
        if db.query_row("SELECT EXISTS(SELECT 1 FROM cloudfront_realtime_configs WHERE partition=?1 AND account=?2 AND name=?3)",params![ctx.partition(),ctx.account,name],|r|r.get::<_,bool>(0))? {return Err(error("RealtimeLogConfigAlreadyExists","Name already exists",StatusCode::CONFLICT));}
        let target = targets(db, ctx, &doc["EndPoints"])?;
        doc["ARN"] = json!(format!(
            "arn:{}:cloudfront::{}:realtime-log-config/{name}",
            ctx.partition(),
            ctx.account
        ));
        db.execute("INSERT INTO cloudfront_realtime_configs(partition,account,name,document,targets) VALUES(?1,?2,?3,?4,?5)",params![ctx.partition(),ctx.account,name,doc.to_string(),target.to_string()])?;
        return Ok(Output::new(
            "CreateRealtimeLogConfigResult",
            json!({"RealtimeLogConfig":doc}),
        )
        .created("/2020-05-31/realtime-log-config".into()));
    }
    let (mut doc, _) = lookup(db, ctx, text(&input, "Name"), text(&input, "ARN"))?;
    match (method.as_str(), path) {
        ("POST", "get-realtime-log-config") => Ok(Output::new(
            "GetRealtimeLogConfigResult",
            json!({"RealtimeLogConfig":doc}),
        )),
        ("POST", "delete-realtime-log-config") => {
            if control::all(db, ctx)?
                .iter()
                .any(|v| associated(v, text(&doc, "ARN")))
            {
                return Err(error(
                    "RealtimeLogConfigInUse",
                    "Detach the configuration from cache behaviors before deleting it",
                    StatusCode::CONFLICT,
                ));
            }
            db.execute("DELETE FROM cloudfront_realtime_configs WHERE partition=?1 AND account=?2 AND name=?3",params![ctx.partition(),ctx.account,text(&doc,"Name")])?;
            Ok(Output::empty(StatusCode::NO_CONTENT))
        }
        ("PUT", "realtime-log-config") => {
            for key in ["Fields", "SamplingRate", "EndPoints"] {
                if let Some(value) = input.get(key) {
                    doc[key] = value.clone();
                }
            }
            normalize(&mut doc)?;
            let target = targets(db, ctx, &doc["EndPoints"])?;
            db.execute("UPDATE cloudfront_realtime_configs SET document=?1,targets=?2 WHERE partition=?3 AND account=?4 AND name=?5",params![doc.to_string(),target.to_string(),ctx.partition(),ctx.account,text(&doc,"Name")])?;
            Ok(Output::new(
                "UpdateRealtimeLogConfigResult",
                json!({"RealtimeLogConfig":doc}),
            ))
        }
        _ => Err(Error::unsupported("Realtime log operation")),
    }
}
pub(super) fn snapshot(db: &Connection, doc: &mut Value, ctx: &Context) -> Result<(), Error> {
    let config = &doc["DistributionConfig"];
    let mut configs = serde_json::Map::new();
    for behavior in
        std::iter::once(&config["DefaultCacheBehavior"]).chain(items(&config["CacheBehaviors"]))
    {
        let arn = text(behavior, "RealtimeLogConfigArn");
        if !arn.is_empty() && !configs.contains_key(arn) {
            let (config, targets) = lookup(db, ctx, "", arn)?;
            configs.insert(arn.into(), json!({"Config":config,"Targets":targets}));
        }
    }
    doc["_RealtimeConfigs"] = Value::Object(configs);
    Ok(())
}
pub(super) fn capture(
    doc: &Value,
    uri: &Uri,
    headers: &HeaderMap,
    peer: Option<std::net::SocketAddr>,
) -> Option<Value> {
    let path = uri
        .path()
        .strip_prefix("/_cloudfront/")
        .map(|p| p.find('/').map(|i| &p[i..]).unwrap_or("/"))
        .unwrap_or(uri.path());
    let normalized =
        super::serving::normalize(&percent_encoding::percent_decode_str(path).decode_utf8_lossy());
    let behavior = super::serving::select_behavior(&doc["DistributionConfig"], &normalized);
    let arn = text(behavior, "RealtimeLogConfigArn");
    let selected = doc["_RealtimeConfigs"].get(arn)?;
    let config = &selected["Config"];
    if uuid::Uuid::new_v4().as_u128() % 100 >= number(&config["SamplingRate"])? as u128 {
        return None;
    }
    let header = |name: &str| {
        super::standard_logs::encoded(
            headers
                .get(name)
                .and_then(|v| v.to_str().ok())
                .unwrap_or_default(),
        )
    };
    let mut extra = json!({
        "timestamp":"-",
        "c-ip-version":peer.map(|p|if p.is_ipv4(){"IPv4"}else{"IPv6"}).unwrap_or("-"),
        "cs-uri-stem":super::standard_logs::encoded(&format!("{path}{}",uri.query().map(|q|format!("?{q}")).unwrap_or_default())),
        "cs-accept-encoding":header("accept-encoding"),"cs-accept":header("accept"),
        "cache-behavior-path-pattern":if text(behavior,"PathPattern").is_empty(){"*"}else{text(behavior,"PathPattern")},
        "cs-header-names":super::standard_logs::encoded(&headers.keys().map(|k|k.as_str()).collect::<Vec<_>>().join(";")),
        "cs-headers-count":headers.len().to_string(),
    });
    if config["Fields"]
        .as_array()
        .is_some_and(|v| v.iter().any(|v| v == "cs-cookie"))
    {
        extra["cs-cookie"] = json!(super::standard_logs::encoded(
            &headers
                .get_all("cookie")
                .iter()
                .filter_map(|v| v.to_str().ok())
                .collect::<Vec<_>>()
                .join("; ")
        ));
    }
    Some(json!({"Targets":selected["Targets"],"Fields":config["Fields"],"Extra":extra}))
}
pub(super) fn enqueue(
    db: &Connection,
    ctx: &Context,
    selected: Option<&Value>,
    fields: &[String],
    ready: bool,
) -> Result<Vec<i64>, Error> {
    let Some(selected) = selected else {
        return Ok(vec![]);
    };
    let mut ids = vec![];
    let mut extra = selected["Extra"].clone();
    extra["_EnqueuedAt"] = json!(chrono::Utc::now().timestamp());
    if ready {
        extra["timestamp"] = json!(format!(
            "{:.3}",
            chrono::Utc::now().timestamp_millis() as f64 / 1000.
        ));
    }
    for target in selected["Targets"]
        .as_array()
        .expect("validated destinations")
    {
        let mut target = target.clone();
        target["Fields"] = selected["Fields"].clone();
        db.execute("INSERT INTO cloudfront_realtime_deliveries(account,target,fields,extra,ready) VALUES(?1,?2,?3,?4,?5)",params![ctx.account,target.to_string(),json!(fields).to_string(),extra.to_string(),ready])?;
        ids.push(db.last_insert_rowid());
    }
    Ok(ids)
}
pub(super) fn complete(db: &Connection, ids: &[i64], fields: &[String]) -> Result<(), Error> {
    let finished = format!(
        "{:.3}",
        chrono::Utc::now().timestamp_millis() as f64 / 1000.
    );
    for id in ids {
        db.execute("UPDATE cloudfront_realtime_deliveries SET fields=?2,extra=json_set(extra,'$.timestamp',?3),ready=1 WHERE id=?1 AND ready=0",params![id,json!(fields).to_string(),finished])?;
    }
    Ok(())
}
pub(super) fn deliver(store: &Store) -> Result<(), Error> {
    let expired=store.lock()?.execute("DELETE FROM cloudfront_realtime_deliveries WHERE coalesce(json_extract(extra,'$._EnqueuedAt'),0)<=?1",[chrono::Utc::now().timestamp()-15*60])?;
    if expired > 0 {
        tracing::warn!(
            expired,
            "Dropped expired best-effort CloudFront realtime log records"
        );
    }
    let rows=store.lock()?.prepare("SELECT id,account,target,fields,extra,attempts FROM cloudfront_realtime_deliveries WHERE ready=1 AND due<=?1 ORDER BY id LIMIT 100")?.query_map([chrono::Utc::now().timestamp()],|r|Ok((r.get::<_,i64>(0)?,r.get::<_,String>(1)?,r.get::<_,String>(2)?,r.get::<_,String>(3)?,r.get::<_,String>(4)?,r.get::<_,u32>(5)?)))?.collect::<Result<Vec<_>,_>>()?;
    let mut failed = std::collections::BTreeSet::new();
    for (id, _account, target, _fields, extra, attempts) in rows {
        let target: Value = serde_json::from_str(&target)?;
        let identity = required(&target, "Identity")?;
        if failed.contains(identity) {
            continue;
        }
        let extra: Value = serde_json::from_str(&extra)?;
        if attempts >= 10
            || chrono::Utc::now().timestamp() - extra["_EnqueuedAt"].as_i64().unwrap_or(0)
                >= 15 * 60
        {
            store.lock()?.execute(
                "DELETE FROM cloudfront_realtime_deliveries WHERE id=?1",
                [id],
            )?;
            tracing::warn!(
                id,
                "Dropping expired best-effort CloudFront realtime log record"
            );
            continue;
        }
        #[cfg(feature = "kinesis")]
        let outcome = (|| {
            let fields: Vec<String> = serde_json::from_str(&_fields)?;
            let selected = target["Fields"]
                .as_array()
                .ok_or_else(|| Error::internal("Invalid saved realtime fields"))?;
            let mut values = vec![];
            for (name, index) in FIELDS {
                if selected.iter().any(|field| field == name) {
                    values.push(
                        index
                            .and_then(|i| fields.get(i).map(String::as_str))
                            .or_else(|| extra[name].as_str())
                            .unwrap_or("-"),
                    );
                }
            }
            let data = format!("{}\n", values.join("\t"));
            let mut db = store.lock()?;
            let tx = db.transaction()?;
            if !tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM cloudfront_realtime_deliveries WHERE id=?1)",
                [id],
                |r| r.get::<_, bool>(0),
            )? {
                return Ok(());
            }
            {
                let stream:Option<String>=tx.query_row("SELECT s.document FROM kinesis_streams s JOIN kinesis_source_identities i ON i.stream=s.id WHERE s.account=?1 AND s.region=?2 AND i.identity=?3 AND json_extract(s.document,'$.StreamARN')=?4",params![_account,text(&target,"Region"),identity,text(&target,"StreamARN")],|r|r.get(0)).optional()?;
                let Some(stream) = stream else {
                    tx.execute("DELETE FROM cloudfront_realtime_deliveries WHERE json_extract(target,'$.Identity')=?1",[identity])?;
                    tx.commit()?;
                    tracing::warn!(%identity,"Dropping realtime logs for a deleted or replaced local Kinesis destination");
                    return Ok(());
                };
                let stream: Value = serde_json::from_str(&stream)?;
                if text(&stream, "EncryptionType") == "KMS" {
                    return Err(Error::unsupported("Encrypted realtime log destinations"));
                }
                let ctx = Context {
                    account: _account.clone(),
                    region: required(&target, "Region")?.into(),
                    endpoint: String::new(),
                    identity: None,
                    access_key: String::new(),
                };
                crate::kinesis::put_record(
                    &tx,
                    &ctx,
                    &json!({"StreamARN":target["StreamARN"],"PartitionKey":fields.get(14).filter(|s|s.as_str()!="-").cloned().unwrap_or_else(||id.to_string()),"Data":STANDARD.encode(data)}),
                )?;
            }
            tx.execute(
                "DELETE FROM cloudfront_realtime_deliveries WHERE id=?1",
                [id],
            )?;
            tx.commit()?;
            Ok::<_, Error>(())
        })();
        #[cfg(not(feature = "kinesis"))]
        let outcome: Result<(), Error> = Err(Error::unsupported(
            "Restore the colocated Kinesis module for realtime log delivery",
        ));
        if let Err(error) = outcome {
            failed.insert(identity.to_owned());
            let due = chrono::Utc::now().timestamp() + 2i64.pow(attempts.min(6));
            let db = store.lock()?;
            db.execute("UPDATE cloudfront_realtime_deliveries SET due=?1 WHERE ready=1 AND json_extract(target,'$.Identity')=?2",params![due,identity])?;
            db.execute(
                "UPDATE cloudfront_realtime_deliveries SET attempts=attempts+1 WHERE id=?1",
                [id],
            )?;
            tracing::warn!(%error,id,"CloudFront realtime log delivery will retry");
        }
    }
    Ok(())
}

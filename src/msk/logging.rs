use super::{App, Broker, Context, Error, bad, cluster, required, save_cluster, timestamp};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use std::os::unix::fs::MetadataExt;

mod discovered;
pub(crate) use discovered::monitor;

const KINDS: &[&str] = &["cloudWatchLogs", "s3", "firehose"];

fn destination(app: &App, info: &Value, kind: &str) -> Option<String> {
    let value = &info["loggingInfo"]["brokerLogs"][kind];
    if kind == "cloudWatchLogs" && value.is_null() && available(app, kind) {
        return info["clusterName"]
            .as_str()
            .map(|name| format!("/aws/msk/{name}"));
    }
    if value["enabled"] != true {
        return None;
    }
    match kind {
        "cloudWatchLogs" => value["logGroup"].as_str().map(str::to_owned),
        "firehose" => value["deliveryStream"].as_str().map(str::to_owned),
        "s3" => value["bucket"]
            .as_str()
            .map(|bucket| json!([bucket, value["prefix"].as_str().unwrap_or("")]).to_string()),
        _ => None,
    }
}

fn available(app: &App, kind: &str) -> bool {
    match kind {
        "cloudWatchLogs" => cfg!(feature = "logs") || app.services.is_some(),
        "s3" => cfg!(feature = "s3") || app.services.is_some(),
        "firehose" => cfg!(feature = "firehose") || app.services.is_some(),
        _ => false,
    }
}

pub(super) fn validate(
    _db: &Connection,
    _ctx: &Context,
    input: &Value,
    discovered: bool,
    remote: &[&str],
) -> Result<(), Error> {
    if let Some(mode) = input.get("enhancedMonitoring") {
        match mode.as_str() {
            Some("DEFAULT" | "PER_BROKER" | "PER_TOPIC_PER_BROKER" | "PER_TOPIC_PER_PARTITION") => {
            }
            _ => return Err(bad("Invalid enhancedMonitoring level")),
        }
    }
    if let Some(open) = input.get("openMonitoring") {
        let exporters = open["prometheus"]
            .as_object()
            .ok_or_else(|| bad("openMonitoring.prometheus is required"))?;
        for exporter in exporters.values() {
            match exporter["enabledInBroker"].as_bool() {
                Some(false) => {}
                Some(true) => return Err(Error::unsupported("MSK Prometheus exporters")),
                None => return Err(bad("Exporter enabledInBroker must be a boolean")),
            }
        }
    }
    let Some(logging) = input.get("loggingInfo") else {
        return Ok(());
    };
    let destinations = logging["brokerLogs"]
        .as_object()
        .ok_or_else(|| bad("loggingInfo.brokerLogs is required"))?;
    for (kind, value) in destinations {
        let enabled = value["enabled"]
            .as_bool()
            .ok_or_else(|| bad("Log destination enabled must be a boolean"))?;
        if !enabled {
            continue;
        }
        match kind.as_str() {
            "cloudWatchLogs" => {
                let group = required(value, "logGroup")?;
                if !discovered {
                    #[cfg(feature = "logs")]
                    {
                        let exists: bool = _db.query_row("SELECT EXISTS(SELECT 1 FROM logs_groups WHERE account=?1 AND region=?2 AND name=?3)",params![_ctx.account,_ctx.region,group],|r|r.get(0))?;
                        if !exists {
                            return Err(bad(
                                "The CloudWatch log group does not exist in this account and Region",
                            ));
                        }
                    }
                    #[cfg(not(feature = "logs"))]
                    return Err(Error::unsupported(
                        "MSK broker logging requires the cloudWatchLogs module",
                    ));
                }
                let _ = group;
            }
            "s3" => {
                let bucket = required(value, "bucket")?;
                if value.get("prefix").is_some_and(|value| !value.is_string()) {
                    return Err(bad("S3 prefix must be a string"));
                }
                if !remote.contains(&"s3") {
                    #[cfg(feature = "s3")]
                    {
                        let exists: bool = _db.query_row("SELECT EXISTS(SELECT 1 FROM s3_buckets WHERE account=?1 AND region=?2 AND name=?3)",params![_ctx.account,_ctx.region,bucket],|r|r.get(0))?;
                        if !exists {
                            return Err(bad(
                                "The S3 bucket does not exist in this account and Region",
                            ));
                        }
                    }
                    #[cfg(not(feature = "s3"))]
                    return Err(Error::unsupported(
                        "MSK broker logging requires the s3 module",
                    ));
                }
                let _ = bucket;
            }
            "firehose" => {
                let stream = required(value, "deliveryStream")?;
                if !remote.contains(&"firehose") {
                    #[cfg(feature = "firehose")]
                    aws_mock::firehose::validate_msk_logs(_db, _ctx, stream)
                        .map_err(|error| bad(error.message))?;
                    #[cfg(not(feature = "firehose"))]
                    return Err(Error::unsupported(
                        "MSK broker logging requires the firehose module",
                    ));
                }
                let _ = stream;
            }
            _ => return Err(bad("Unknown broker log destination")),
        }
    }
    Ok(())
}

pub(super) async fn validate_discovered(
    app: &App,
    ctx: &Context,
    input: &Value,
    arn: Option<&str>,
) -> Result<Vec<&'static str>, Error> {
    if let Some(services) = &app.services
        && input["loggingInfo"]["brokerLogs"]["cloudWatchLogs"]["enabled"] == true
    {
        let group = required(
            &input["loggingInfo"]["brokerLogs"]["cloudWatchLogs"],
            "logGroup",
        )?;
        let found = services
            .json(
                ctx,
                "logs",
                "Logs_20140328.DescribeLogGroups",
                &json!({"logGroupNamePrefix":group,"limit":1}),
            )
            .await?;
        if !found["logGroups"]
            .as_array()
            .is_some_and(|groups| groups.iter().any(|v| v["logGroupName"] == group))
        {
            return Err(bad(
                "The CloudWatch log group does not exist in this account and Region",
            ));
        }
    }
    let remote = {
        let db = app.store.lock()?;
        let previous = arn.map(|arn| cluster(&db, ctx, arn)).transpose()?;
        let mut remote = Vec::new();
        for kind in ["s3", "firehose"] {
            if input["loggingInfo"]["brokerLogs"][kind]["enabled"] != true {
                continue;
            }
            let existing = arn
                .map(|arn| is_remote(&db, arn, kind))
                .transpose()?
                .unwrap_or(false);
            let local = previous
                .as_ref()
                .is_some_and(|info| destination(app, info, kind).is_some());
            let compiled = match kind {
                "s3" => cfg!(feature = "s3"),
                _ => cfg!(feature = "firehose"),
            };
            if existing || !local && !compiled && app.services.is_some() {
                remote.push(kind);
            }
        }
        remote
    };
    for kind in &remote {
        let services = app.services.as_ref().ok_or_else(|| {
            Error::new("ServiceDisabled", "Restore discovery for MSK broker logs")
        })?;
        let value = &input["loggingInfo"]["brokerLogs"][*kind];
        let result = if *kind == "s3" {
            services.s3_bucket(ctx, required(value, "bucket")?).await
        } else {
            services
                .json(
                    ctx,
                    "firehose",
                    "AwsEmulatedFirehose.ValidateMskLogs",
                    &json!({"DeliveryStreamName":required(value, "deliveryStream")?}),
                )
                .await
                .map(|_| ())
        };
        result.map_err(|error| {
            if error.status.is_client_error() && error.code != "ServiceDisabled" {
                bad(error.message)
            } else {
                error
            }
        })?;
    }
    Ok(remote)
}

fn is_remote(db: &Connection, arn: &str, kind: &str) -> Result<bool, Error> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM msk_log_bindings WHERE cluster_arn=?1 AND kind=?2)",
        params![arn, kind],
        |r| r.get(0),
    )?)
}

pub(super) fn bind(db: &Connection, arn: &str, kinds: &[&str]) -> Result<(), Error> {
    for kind in kinds {
        db.execute(
            "INSERT OR IGNORE INTO msk_log_bindings(cluster_arn,kind) VALUES(?1,?2)",
            params![arn, kind],
        )?;
    }
    Ok(())
}

pub(super) async fn update(app: &App, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let arn = required(input, "clusterArn")?;
    let remote = validate_discovered(app, ctx, input, Some(arn)).await?;
    let mut db = app.store.lock()?;
    let tx = db.transaction()?;
    let mut info = cluster(&tx, ctx, arn)?;
    super::serverless::provisioned(&info)?;
    if info["state"] != "ACTIVE" {
        return Err(bad("The cluster must be ACTIVE before updating monitoring"));
    }
    if info["currentVersion"] != required(input, "currentVersion")? {
        return Err(bad(
            "The supplied currentVersion does not match the cluster",
        ));
    }
    validate(&tx, ctx, input, app.services.is_some(), &remote)?;
    bind(&tx, arn, &remote)?;
    let previous = info.clone();
    let mut source = json!({});
    let mut target = json!({});
    for field in ["enhancedMonitoring", "openMonitoring", "loggingInfo"] {
        if let Some(value) = input.get(field) {
            if let Some(old) = info.get(field) {
                source[field] = old.clone();
            }
            target[field] = value.clone();
            info[field] = value.clone();
        }
    }
    if target.as_object().expect("monitoring").is_empty() {
        return Err(bad("Supply a monitoring or logging setting"));
    }
    for &kind in KINDS {
        let policy_changed = kind == "cloudWatchLogs"
            && previous["loggingInfo"]["brokerLogs"][kind].is_null()
                != info["loggingInfo"]["brokerLogs"][kind].is_null();
        let previous = destination(app, &previous, kind);
        let Some(target) = destination(app, &info, kind) else {
            continue;
        };
        if Some(&target) == previous.as_ref() && !policy_changed {
            continue;
        }
        let brokers: String = tx.query_row(
            "SELECT brokers FROM msk_clusters WHERE arn=?1",
            [arn],
            |r| r.get(0),
        )?;
        let brokers: Vec<Broker> = serde_json::from_str(&brokers)?;
        for broker in 0..brokers.len() {
            if kind == "cloudWatchLogs"
                && app.services.is_some()
                && let Some(previous) = &previous
            {
                let stream = format!(
                    "{}/broker-{broker}",
                    arn.split(":cluster/")
                        .nth(1)
                        .ok_or_else(|| bad("Invalid cluster ARN"))?
                );
                tx.execute("UPDATE native_log_deliveries SET log_group=?1,recreate_destination=?2,create_stream=1,attempts=0,available=0 WHERE account=?3 AND region=?4 AND log_group=?5 AND log_stream=?6",
                    params![target,info["loggingInfo"]["brokerLogs"][kind].is_null(),ctx.account,ctx.region,previous,stream])?;
            }
            if Some(&target) == previous.as_ref() {
                continue;
            }
            let path = app
                .brokers
                .directory(arn)
                .join(broker.to_string())
                .join("broker.log");
            let (identity, mut offset) = match std::fs::metadata(path) {
                Ok(metadata) => (
                    format!("{}:{}", metadata.dev(), metadata.ino()),
                    i64::try_from(metadata.len()).map_err(super::runtime_error)?,
                ),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => (String::new(), 0),
                Err(error) => return Err(super::runtime_error(error)),
            };
            if let Some(previous) = &previous {
                // Retarget output that has not yet committed to the old destination.
                // Enabling a previously disabled destination instead starts at EOF.
                let saved: Option<(String,i64)> = tx.query_row("SELECT file_identity,offset FROM msk_log_sources WHERE cluster_arn=?1 AND broker=?2 AND destination=?3 AND kind=?4",params![arn,broker as i64,previous,kind],|row|Ok((row.get(0)?,row.get(1)?))).optional()?;
                offset = saved
                    .filter(|(old, position)| {
                        old == &identity && *position >= 0 && *position <= offset
                    })
                    .map(|(_, position)| position)
                    .unwrap_or(0);
            }
            tx.execute("INSERT INTO msk_log_sources(cluster_arn,broker,kind,destination,file_identity,offset) VALUES(?1,?2,?3,?4,?5,?6) ON CONFLICT(cluster_arn,broker,kind) DO UPDATE SET destination=excluded.destination,file_identity=excluded.file_identity,offset=excluded.offset",params![arn,broker as i64,kind,target,identity,offset])?;
        }
    }
    let operation_arn = format!(
        "{}/{}",
        arn.replacen(":cluster/", ":cluster-operation/", 1),
        uuid::Uuid::new_v4()
    );
    let operation = json!({"operationArn":operation_arn,"clusterArn":arn,"creationTime":timestamp(),"endTime":timestamp(),"operationState":"UPDATE_COMPLETE","operationType":"UPDATE_MONITORING","sourceClusterInfo":source,"targetClusterInfo":target});
    tx.execute(
        "INSERT INTO msk_operations(account,region,arn,cluster_arn,info) VALUES(?1,?2,?3,?4,?5)",
        params![
            ctx.account,
            ctx.region,
            operation_arn,
            arn,
            operation.to_string()
        ],
    )?;
    info["currentVersion"] = json!(uuid::Uuid::new_v4().simple().to_string());
    save_cluster(&tx, arn, &info)?;
    tx.commit()?;
    Ok(json!({"clusterArn":arn,"clusterOperationArn":operation_arn}))
}

pub(super) async fn tick(app: &App) -> Result<(), Error> {
    let arns = {
        let db = app.store.lock()?;
        let mut statement = db.prepare("SELECT arn FROM msk_clusters WHERE json_extract(info,'$.state')!='DELETING' AND (?1 OR json_extract(info,'$.loggingInfo.brokerLogs') IS NOT NULL)")?;
        statement
            .query_map([available(app, "cloudWatchLogs")], |r| {
                r.get::<_, String>(0)
            })?
            .collect::<Result<Vec<_>, _>>()?
    };
    for arn in arns {
        for &kind in KINDS.iter().filter(|kind| available(app, kind)) {
            if let Err(error) = sync(app, &arn, kind, false).await {
                tracing::warn!(%arn,%kind,%error,"MSK broker log delivery will retry");
            }
        }
    }
    Ok(())
}

pub(super) async fn flush(app: &App, arn: &str) -> Result<(), Error> {
    let info: Value = {
        let db = app.store.lock()?;
        let raw: String =
            db.query_row("SELECT info FROM msk_clusters WHERE arn=?1", [arn], |r| {
                r.get(0)
            })?;
        serde_json::from_str(&raw)?
    };
    let mut failure = None;
    for &kind in KINDS {
        if !available(app, kind) {
            let retained_default = kind == "cloudWatchLogs"
                && info["loggingInfo"]["brokerLogs"][kind].is_null()
                && app.store.lock()?.query_row(
                    "SELECT EXISTS(SELECT 1 FROM msk_log_sources WHERE cluster_arn=?1 AND kind=?2)",
                    params![arn, kind],
                    |r| r.get::<_, bool>(0),
                )?;
            if destination(app, &info, kind).is_some() || retained_default {
                failure.get_or_insert(Error::new(
                    "ServiceDisabled",
                    format!(
                        "Restore the {kind} log destination before deleting retained MSK output"
                    ),
                ));
            }
            continue;
        }
        loop {
            match sync(app, arn, kind, true).await {
                Ok(true) => {}
                Ok(false) => break,
                Err(error) => {
                    failure.get_or_insert(error);
                    break;
                }
            }
        }
    }
    failure.map_or(Ok(()), Err)
}

struct Batch {
    broker: usize,
    identity: String,
    saved: Option<(String, String, i64)>,
    offset: i64,
    bytes: Vec<u8>,
    events: Vec<Value>,
}

async fn sync(app: &App, arn: &str, kind: &str, finalize: bool) -> Result<bool, Error> {
    use std::io::{Read, Seek, SeekFrom};
    const LIMIT: usize = 256 * 1024;
    let (ctx, info, target, remote, source, batches) = {
        let db = app.store.lock()?;
        let row: Option<(String, String, String, String)> = db
            .query_row(
                "SELECT account,region,info,brokers FROM msk_clusters WHERE arn=?1",
                [arn],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .optional()?;
        let Some((account, region, info, brokers)) = row.clone() else {
            return Ok(false);
        };
        let info: Value = serde_json::from_str(&info)?;
        let Some(target) = destination(app, &info, kind) else {
            return Ok(false);
        };
        let remote = is_remote(&db, arn, kind)?;
        if remote && app.services.is_none() {
            return Err(Error::new(
                "ServiceDisabled",
                "Restore discovery for MSK broker logs",
            ));
        }
        let brokers: Vec<Broker> = serde_json::from_str(&brokers)?;
        let ctx = Context {
            account,
            region,
            endpoint: app.endpoint.clone(),
            identity: None,
            access_key: String::new(),
        };
        let finalize = finalize || info["state"] == "FAILED";
        let mut batches = Vec::new();
        for broker in 0..brokers.len() {
            let path = app
                .brokers
                .directory(arn)
                .join(broker.to_string())
                .join("broker.log");
            let mut file = match std::fs::File::open(path) {
                Ok(file) => file,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => return Err(super::runtime_error(error)),
            };
            let metadata = file.metadata().map_err(super::runtime_error)?;
            let identity = format!("{}:{}", metadata.dev(), metadata.ino());
            let saved: Option<(String,String,i64)> = db.query_row("SELECT destination,file_identity,offset FROM msk_log_sources WHERE cluster_arn=?1 AND broker=?2 AND kind=?3",params![arn,broker as i64,kind],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
            let offset = saved
                .as_ref()
                .filter(|(old_target, old_identity, offset)| {
                    old_target == &target
                        && old_identity == &identity
                        && *offset >= 0
                        && *offset as u64 <= metadata.len()
                })
                .map(|(_, _, offset)| *offset)
                .unwrap_or(0);
            file.seek(SeekFrom::Start(offset as u64))
                .map_err(super::runtime_error)?;
            let mut bytes = Vec::new();
            file.take(LIMIT as u64)
                .read_to_end(&mut bytes)
                .map_err(super::runtime_error)?;
            let mut consumed = 0;
            let mut events = Vec::new();
            let now = chrono::Utc::now().timestamp_millis();
            while consumed < bytes.len() && events.len() < 1000 {
                let remaining = &bytes[consumed..];
                let (end, delimiter) = if let Some(end) = remaining.iter().position(|b| *b == b'\n')
                {
                    (end, 1)
                } else if finalize || remaining.len() == LIMIT {
                    let mut end = remaining.len();
                    if (!finalize || offset as u64 + (bytes.len() as u64) < metadata.len())
                        && let Some(start) = remaining.iter().rposition(|b| b & 0xc0 != 0x80)
                    {
                        let width = match remaining[start] {
                            0xc2..=0xdf => 2,
                            0xe0..=0xef => 3,
                            0xf0..=0xf4 => 4,
                            _ => 1,
                        };
                        if end - start < width {
                            end = start;
                        }
                    }
                    (end, 0)
                } else {
                    break;
                };
                if end + delimiter == 0 {
                    break;
                }
                let message = String::from_utf8_lossy(&remaining[..end]);
                if !message.is_empty() {
                    events.push(json!({"timestamp":now,"message":message}));
                }
                consumed += end + delimiter;
            }
            if consumed == 0 {
                continue;
            }
            bytes.truncate(consumed);
            batches.push(Batch {
                broker,
                identity,
                saved,
                offset,
                bytes,
                events,
            });
        }
        (ctx, info, target, remote, row, batches)
    };
    if batches.is_empty() {
        return Ok(false);
    }
    #[cfg(feature = "s3")]
    let mut encryption = std::collections::BTreeMap::new();
    #[cfg(feature = "s3")]
    if kind == "s3" && !remote {
        if let Some(services) = &app.services {
            let config = &info["loggingInfo"]["brokerLogs"][kind];
            for batch in &batches {
                let key = s3_key(
                    &ctx,
                    arn,
                    batch.broker,
                    config["prefix"].as_str().unwrap_or(""),
                )?;
                let prepared = aws_mock::s3::prepare_delivery_object(
                    &app.store,
                    services,
                    &ctx,
                    required(config, "bucket")?,
                    &key,
                    Some("gzip"),
                    None,
                )
                .await?;
                encryption.insert(batch.broker, (key, prepared));
            }
        }
    }
    let mut db = app.store.lock()?;
    let tx = db.transaction()?;
    let current: Option<(String, String, String, String)> = tx
        .query_row(
            "SELECT account,region,info,brokers FROM msk_clusters WHERE arn=?1",
            [arn],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .optional()?;
    if current.is_none() {
        return Ok(false);
    }
    if current != source || is_remote(&tx, arn, kind)? != remote {
        return Err(Error::internal("MSK log source changed; retry capture"));
    }
    for batch in batches {
        let Batch {
            broker,
            identity,
            saved,
            offset,
            bytes,
            events,
        } = batch;
        let current: Option<(String, String, i64)> = tx.query_row(
            "SELECT destination,file_identity,offset FROM msk_log_sources WHERE cluster_arn=?1 AND broker=?2 AND kind=?3",
            params![arn,broker as i64,kind], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?)),
        ).optional()?;
        if current != saved {
            return Err(Error::internal("MSK log checkpoint changed; retry capture"));
        }
        let consumed = bytes.len();
        if kind != "cloudWatchLogs" || !events.is_empty() {
            if remote {
                discovered::enqueue(&tx, &ctx, arn, broker, kind, &target, &bytes[..consumed])?;
            } else {
                match kind {
                    "cloudWatchLogs" => {
                        let stream = format!(
                            "{}/broker-{broker}",
                            arn.split(":cluster/")
                                .nth(1)
                                .ok_or_else(|| bad("Invalid cluster ARN"))?
                        );
                        if app.services.is_some() {
                            tx.execute("INSERT INTO native_log_deliveries(account,region,log_group,log_stream,events,recreate_destination,create_stream) VALUES(?1,?2,?3,?4,?5,?6,1)",
                            params![ctx.account,ctx.region,target,stream,serde_json::to_string(&events)?,info["loggingInfo"]["brokerLogs"][kind].is_null()])?;
                        } else {
                            #[cfg(feature = "logs")]
                            {
                                if info["loggingInfo"]["brokerLogs"]
                                    .get("cloudWatchLogs")
                                    .is_none()
                                {
                                    match aws_mock::logs::dispatch(
                                        &tx,
                                        &ctx,
                                        "CreateLogGroup",
                                        &json!({"logGroupName":target}),
                                    ) {
                                        Ok(_) => {}
                                        Err(error)
                                            if error.code == "ResourceAlreadyExistsException" => {}
                                        Err(error) => return Err(error),
                                    }
                                }
                                match aws_mock::logs::dispatch(
                                    &tx,
                                    &ctx,
                                    "CreateLogStream",
                                    &json!({"logGroupName":target,"logStreamName":stream}),
                                ) {
                                    Ok(_) => {}
                                    Err(error)
                                        if error.code == "ResourceAlreadyExistsException" => {}
                                    Err(error) => return Err(error),
                                }
                                aws_mock::logs::dispatch(
                                    &tx,
                                    &ctx,
                                    "PutLogEvents",
                                    &json!({"logGroupName":target,"logStreamName":stream,"logEvents":events}),
                                )?;
                            }
                            #[cfg(not(feature = "logs"))]
                            return Err(Error::unsupported(
                                "MSK broker logging requires the cloudWatchLogs module",
                            ));
                        }
                    }
                    #[cfg(feature = "s3")]
                    "s3" => {
                        let config = &info["loggingInfo"]["brokerLogs"][kind];
                        if let Some((key, prepared)) = encryption.get(&broker) {
                            aws_mock::s3::put_msk_logs_prepared(
                                &tx,
                                &ctx,
                                required(config, "bucket")?,
                                key,
                                &bytes,
                                Some(prepared),
                            )?;
                        } else {
                            let key =
                                s3_key(&ctx, arn, broker, config["prefix"].as_str().unwrap_or(""))?;
                            aws_mock::s3::put_msk_logs(
                                &tx,
                                &ctx,
                                required(config, "bucket")?,
                                &key,
                                &bytes,
                            )?;
                        }
                    }
                    #[cfg(feature = "firehose")]
                    "firehose" => {
                        aws_mock::firehose::put_msk_logs(&tx, &ctx, &target, &bytes[..consumed])?
                    }
                    _ => {
                        return Err(Error::unsupported(&format!(
                            "MSK broker logging requires the {kind} module"
                        )));
                    }
                }
            }
        }
        tx.execute("INSERT INTO msk_log_sources(cluster_arn,broker,kind,destination,file_identity,offset) VALUES(?1,?2,?3,?4,?5,?6) ON CONFLICT(cluster_arn,broker,kind) DO UPDATE SET destination=excluded.destination,file_identity=excluded.file_identity,offset=excluded.offset",params![arn,broker as i64,kind,target,identity,offset+consumed as i64])?;
    }
    tx.commit()?;
    Ok(true)
}

fn s3_key(ctx: &Context, arn: &str, broker: usize, prefix: &str) -> Result<String, Error> {
    let prefix = if prefix.is_empty() {
        String::new()
    } else {
        format!("{}/", prefix.trim_end_matches('/'))
    };
    let cluster = arn
        .split(":cluster/")
        .nth(1)
        .ok_or_else(|| bad("Invalid cluster ARN"))?
        .replace('/', "-");
    Ok(format!(
        "{prefix}AWSLogs/{}/KafkaBrokerLogs/{}/{}/{}-broker-{broker}-{}.log.gz",
        ctx.account,
        ctx.region,
        cluster,
        chrono::Utc::now().format("%Y-%m-%d-%H-%M-%S"),
        uuid::Uuid::new_v4()
    ))
}

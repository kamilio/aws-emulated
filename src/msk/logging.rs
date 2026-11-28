use super::{App, Broker, Context, Error, bad, cluster, required, save_cluster, timestamp};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use std::os::unix::fs::MetadataExt;

fn destination(info: &Value) -> Option<&str> {
    let logs = &info["loggingInfo"]["brokerLogs"]["cloudWatchLogs"];
    (logs["enabled"] == true)
        .then(|| logs["logGroup"].as_str())
        .flatten()
}

pub(super) fn validate(_db: &Connection, _ctx: &Context, input: &Value) -> Result<(), Error> {
    if let Some(mode) = input.get("enhancedMonitoring") {
        match mode.as_str() {
            Some("DEFAULT" | "PER_BROKER" | "PER_TOPIC_PER_BROKER") => {}
            Some("PER_TOPIC_PER_PARTITION") => {
                return Err(Error::unsupported("MSK partition consumer lag metrics"));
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
        if kind != "cloudWatchLogs" {
            return Err(Error::unsupported("MSK broker logs to S3 or Firehose"));
        }
        let group = required(value, "logGroup")?;
        #[cfg(not(feature = "logs"))]
        {
            let _ = group;
            return Err(Error::unsupported(
                "MSK broker logging requires the Logs module",
            ));
        }
        #[cfg(feature = "logs")]
        {
            let exists: bool = _db.query_row("SELECT EXISTS(SELECT 1 FROM logs_groups WHERE account=?1 AND region=?2 AND name=?3)",params![_ctx.account,_ctx.region,group],|r|r.get(0))?;
            if !exists {
                return Err(bad(
                    "The CloudWatch log group does not exist in this account and Region",
                ));
            }
        }
    }
    Ok(())
}

pub(super) fn update(app: &App, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let arn = required(input, "clusterArn")?;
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
    validate(&tx, ctx, input)?;
    let previous = destination(&info).map(str::to_owned);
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
    if destination(&info) != previous.as_deref()
        && let Some(group) = destination(&info)
    {
        let brokers: String = tx.query_row(
            "SELECT brokers FROM msk_clusters WHERE arn=?1",
            [arn],
            |r| r.get(0),
        )?;
        let brokers: Vec<Broker> = serde_json::from_str(&brokers)?;
        for broker in 0..brokers.len() {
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
                let saved: Option<(String,i64)> = tx.query_row("SELECT file_identity,offset FROM msk_log_sources WHERE cluster_arn=?1 AND broker=?2 AND log_group=?3",params![arn,broker as i64,previous],|row|Ok((row.get(0)?,row.get(1)?))).optional()?;
                offset = saved
                    .filter(|(old, position)| {
                        old == &identity && *position >= 0 && *position <= offset
                    })
                    .map(|(_, position)| position)
                    .unwrap_or(0);
            }
            tx.execute("INSERT INTO msk_log_sources(cluster_arn,broker,log_group,file_identity,offset) VALUES(?1,?2,?3,?4,?5) ON CONFLICT(cluster_arn,broker) DO UPDATE SET log_group=excluded.log_group,file_identity=excluded.file_identity,offset=excluded.offset",params![arn,broker as i64,group,identity,offset])?;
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

#[cfg(feature = "logs")]
pub(super) fn tick(app: &App) -> Result<(), Error> {
    let arns = {
        let db = app.store.lock()?;
        let mut statement = db.prepare("SELECT arn FROM msk_clusters WHERE json_extract(info,'$.state')!='DELETING' AND json_extract(info,'$.loggingInfo.brokerLogs.cloudWatchLogs.enabled')=1")?;
        statement
            .query_map([], |r| r.get::<_, String>(0))?
            .collect::<Result<Vec<_>, _>>()?
    };
    for arn in arns {
        if let Err(error) = sync(app, &arn, false) {
            tracing::warn!(%arn,%error,"MSK broker log delivery will retry");
        }
    }
    Ok(())
}

#[cfg(feature = "logs")]
pub(super) fn flush(app: &App, arn: &str) {
    loop {
        match sync(app, arn, true) {
            Ok(true) => {}
            Ok(false) => break,
            Err(error) => {
                tracing::warn!(%arn,%error,"Final MSK broker logs could not be delivered");
                break;
            }
        }
    }
}

#[cfg(feature = "logs")]
fn sync(app: &App, arn: &str, finalize: bool) -> Result<bool, Error> {
    use std::io::{Read, Seek, SeekFrom};
    const LIMIT: usize = 256 * 1024;
    let mut db = app.store.lock()?;
    let tx = db.transaction()?;
    let row: Option<(String, String, String, String)> = tx
        .query_row(
            "SELECT account,region,info,brokers FROM msk_clusters WHERE arn=?1",
            [arn],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .optional()?;
    let Some((account, region, info, brokers)) = row else {
        return Ok(false);
    };
    let info: Value = serde_json::from_str(&info)?;
    let Some(group) = destination(&info) else {
        return Ok(false);
    };
    let brokers: Vec<Broker> = serde_json::from_str(&brokers)?;
    let ctx = Context {
        account,
        region,
        endpoint: app.endpoint.clone(),
        identity: None,
        access_key: String::new(),
    };
    let finalize = finalize || info["state"] == "FAILED";
    let mut changed = false;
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
        let saved: Option<(String,String,i64)> = tx.query_row("SELECT log_group,file_identity,offset FROM msk_log_sources WHERE cluster_arn=?1 AND broker=?2",params![arn,broker as i64],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
        let offset = saved
            .filter(|(old_group, old_identity, offset)| {
                old_group == group
                    && old_identity == &identity
                    && *offset >= 0
                    && *offset as u64 <= metadata.len()
            })
            .map(|(_, _, offset)| offset)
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
            let (end, delimiter) = if let Some(end) = remaining.iter().position(|b| *b == b'\n') {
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
        changed = true;
        let stream = format!(
            "{}/broker-{broker}",
            arn.split(":cluster/")
                .nth(1)
                .ok_or_else(|| bad("Invalid cluster ARN"))?
        );
        if !events.is_empty() {
            match aws_mock::logs::dispatch(
                &tx,
                &ctx,
                "CreateLogStream",
                &json!({"logGroupName":group,"logStreamName":stream}),
            ) {
                Ok(_) => {}
                Err(error) if error.code == "ResourceAlreadyExistsException" => {}
                Err(error) => return Err(error),
            }
            aws_mock::logs::dispatch(
                &tx,
                &ctx,
                "PutLogEvents",
                &json!({"logGroupName":group,"logStreamName":stream,"logEvents":events}),
            )?;
        }
        tx.execute("INSERT INTO msk_log_sources(cluster_arn,broker,log_group,file_identity,offset) VALUES(?1,?2,?3,?4,?5) ON CONFLICT(cluster_arn,broker) DO UPDATE SET log_group=excluded.log_group,file_identity=excluded.file_identity,offset=excluded.offset",params![arn,broker as i64,group,identity,offset+consumed as i64])?;
    }
    tx.commit()?;
    Ok(changed)
}

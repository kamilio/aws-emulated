//! Persisted native lifecycle events. The category catalog follows the RDS User Guide.
use super::*;
use chrono::{DateTime, Utc};
const RETENTION: i64 = 14 * 24 * 60 * 60 * 1000;
const SOURCES: &[&str] = &[
    "db-instance",
    "db-cluster",
    "db-parameter-group",
    "db-security-group",
    "db-snapshot",
    "db-cluster-snapshot",
    "db-proxy",
    "blue-green-deployment",
    "custom-engine-version",
    "db-shard-group",
    "zero-etl",
    "db-cluster-group",
    "integration-s3tables",
    "db-cluster-group-snapshot",
    "data-group",
];

pub(super) fn categories(input: &Value) -> Result<Value, Error> {
    no_filters(input)?;
    let source = text(input, "SourceType");
    if source.is_some_and(|s| !SOURCES.contains(&s)) {
        return Err(invalid("Invalid SourceType"));
    }
    // https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/USER_Events.Messages.html
    // A category listing does not imply the corresponding event producer is implemented.
    let catalog = [
        (
            "db-instance",
            "availability,backup,configuration change,creation,deletion,failover,failure,low storage,maintenance,notification,read replica,recovery,restoration,security,security patching",
        ),
        (
            "db-cluster",
            "configuration change,creation,deletion,failover,failure,maintenance,notification,read replica",
        ),
        ("data-group", "creation,deletion,failure,notification"),
        ("db-parameter-group", "configuration change"),
        ("db-security-group", "configuration change,failure"),
        (
            "db-snapshot",
            "creation,deletion,failure,notification,restoration",
        ),
        ("db-cluster-snapshot", "backup,failure,notification"),
        ("db-proxy", "configuration change,creation,deletion,failure"),
        (
            "blue-green-deployment",
            "creation,deletion,failure,notification",
        ),
        ("custom-engine-version", "creation,failure,restoring"),
    ];
    Ok(
        json!({"EventCategoriesMapList":catalog.into_iter().filter(|(kind,_)| source.is_none_or(|s| s == *kind))
        .map(|(kind, categories)|json!({"SourceType":kind,"EventCategories":categories.split(',').collect::<Vec<_>>()})).collect::<Vec<_>>()}),
    )
}

// Triggers keep the event and resource mutation atomic, including direct deletes.
// A repeated save of the same status produces no event, including after restart.
pub(crate) fn initialize(db: &Connection) -> rusqlite::Result<()> {
    db.execute_batch("CREATE TABLE IF NOT EXISTS rds_events(id INTEGER PRIMARY KEY AUTOINCREMENT,account TEXT NOT NULL,region TEXT NOT NULL,source TEXT NOT NULL,name TEXT NOT NULL,arn TEXT NOT NULL,time INTEGER NOT NULL,category TEXT NOT NULL,message TEXT NOT NULL);
        CREATE INDEX IF NOT EXISTS rds_events_scope ON rds_events(account,region,id);
        CREATE INDEX IF NOT EXISTS rds_events_time ON rds_events(time);")?;
    // Existing history must never be replayed when upgrading a local database.
    if !db.query_row(
        "SELECT EXISTS(SELECT 1 FROM pragma_table_info('rds_events') WHERE name='pending_event')",
        [],
        |r| r.get::<_, bool>(0),
    )? {
        db.execute_batch("ALTER TABLE rds_events ADD COLUMN pending_event INTEGER")?;
    }
    db.execute_batch("CREATE INDEX IF NOT EXISTS rds_pending_events ON rds_events(id) WHERE pending_event IS NOT NULL")?;
    for (kind, source, status, arn) in [
        ("db", "db-instance", "DBInstanceStatus", "DBInstanceArn"),
        ("cluster", "db-cluster", "Status", "DBClusterArn"),
        ("snapshot", "db-snapshot", "Status", "DBSnapshotArn"),
        (
            "cluster-snapshot",
            "db-cluster-snapshot",
            "Status",
            "DBClusterSnapshotArn",
        ),
        ("db-proxy", "db-proxy", "Status", "DBProxyArn"),
    ] {
        for operation in ["INSERT", "UPDATE", "DELETE"] {
            let row = if operation == "DELETE" { "OLD" } else { "NEW" };
            let name = if kind == "db-proxy" {
                format!("json_extract({row}.document,'$.DBProxyName')")
            } else {
                format!("{row}.name")
            };
            let ordinary = if kind == "db-proxy" {
                "configuration change"
            } else {
                "notification"
            };
            let current = format!("json_extract({row}.document,'$.{status}')");
            let prior = format!("json_extract(OLD.document,'$.{status}')");
            let changed = if operation == "UPDATE" && kind == "db-proxy" {
                let config = "'$.DBProxyName','$.RoleArn','$.RequireTLS','$.IdleClientTimeout','$.DebugLogging','$.Auth','$.VpcSecurityGroupIds'";
                format!(
                    " AND ({current} IS NOT {prior} OR json_extract(NEW.document,{config}) IS NOT json_extract(OLD.document,{config}))"
                )
            } else if operation == "UPDATE" {
                format!(" AND {current} IS NOT {prior}")
            } else {
                String::new()
            };
            let state = if operation == "DELETE" {
                "'deleted'".to_owned()
            } else {
                format!("COALESCE({current},'created')")
            };
            let creation = if source == "db-cluster-snapshot" {
                "backup"
            } else {
                "creation"
            };
            let deletion = if source == "db-cluster-snapshot" {
                "notification"
            } else {
                "deletion"
            };
            let available = if operation == "UPDATE" {
                format!(
                    "CASE WHEN {prior} IN ('creating','copying') THEN '{creation}' WHEN {prior}='failing-over' OR json_extract(OLD.document,'$.Local.Failover') IS NOT NULL THEN 'failover' ELSE '{ordinary}' END"
                )
            } else {
                format!("'{creation}'")
            };
            let category = format!("CASE WHEN json_extract({row}.document,'$.Local.Failover') IS NOT NULL OR {state}='failing-over' THEN 'failover'
                WHEN {state} IN ('creating','copying','created') THEN '{creation}'
                WHEN {state} IN ('deleting','deleted') THEN '{deletion}'
                WHEN {state}='failed' THEN 'failure'
                WHEN {state}='available' THEN {available}
                ELSE '{ordinary}' END");
            // Only documented transitions receive an EventBridge ID.
            let code = match (kind, operation) {
                ("db-proxy", "DELETE") => "205",
                ("db-proxy", "UPDATE") => "CASE WHEN OLD.document->>'Status'='creating' AND NEW.document->>'Status'='available' THEN 203
                    WHEN OLD.document->>'Status'='available' AND NEW.document->>'Status'='available' THEN 204 END",
                ("snapshot", "INSERT") => "CASE NEW.document->>'Status'
                    WHEN 'creating' THEN CASE NEW.document->>'SnapshotType' WHEN 'manual' THEN 40 WHEN 'automated' THEN 90 END
                    WHEN 'copying' THEN CASE WHEN NEW.document->>'SourceRegion'=NEW.region THEN 196 ELSE 59 END END",
                ("snapshot", "UPDATE") => "CASE (OLD.document->>'Status') || ':' || (NEW.document->>'Status')
                    WHEN 'creating:available' THEN CASE NEW.document->>'SnapshotType' WHEN 'manual' THEN 42 WHEN 'automated' THEN 91 END
                    WHEN 'copying:failed' THEN CASE WHEN NEW.document->>'$.Local.CopyCanceled'=1 THEN
                        CASE WHEN NEW.document->>'SourceRegion'=NEW.region THEN 190 ELSE 61 END END
                    WHEN 'copying:available' THEN CASE WHEN NEW.document->>'SourceRegion'=NEW.region THEN 197 ELSE 60 END END",
                ("snapshot", "DELETE") => "CASE WHEN OLD.document->>'SnapshotType'='manual' THEN 41 END",
                ("cluster-snapshot", "INSERT") => "CASE WHEN NEW.document->>'Status'='creating' THEN
                    CASE NEW.document->>'SnapshotType' WHEN 'manual' THEN 74 WHEN 'automated' THEN 168 END END",
                ("cluster-snapshot", "UPDATE") => "CASE WHEN OLD.document->>'Status'='creating' AND NEW.document->>'Status'='available' THEN
                    CASE NEW.document->>'SnapshotType' WHEN 'manual' THEN 75 WHEN 'automated' THEN 169 END END",
                ("db", "DELETE") => "3",
                ("cluster", "DELETE") => "171",
                ("db", "UPDATE") => "CASE (OLD.document->>'DBInstanceStatus') || ':' || (NEW.document->>'DBInstanceStatus')
                    WHEN 'creating:available' THEN 5
                    WHEN 'stopping:stopped' THEN 87
                    WHEN 'starting:available' THEN 88
                    WHEN 'available:rebooting' THEN CASE WHEN NEW.document->>'$.Local.Failover' IS NOT NULL THEN 13 END
                    WHEN 'rebooting:available' THEN CASE WHEN OLD.document->>'$.Local.Failover' IS NOT NULL THEN 49 ELSE 6 END END",
                ("cluster", "UPDATE") => "CASE (OLD.document->>'Status') || ':' || (NEW.document->>'Status')
                    WHEN 'creating:available' THEN 170
                    WHEN 'stopping:stopped' THEN 150
                    WHEN 'starting:available' THEN 151
                    WHEN 'failing-over:available' THEN CASE WHEN OLD.document->>'$.Local.Failover.Target' IS NOT NULL THEN 71 END
                    WHEN 'available:failing-over' THEN (
                        SELECT CASE WHEN writer.document->>'AvailabilityZone' = reader.document->>'AvailabilityZone' THEN 72 ELSE 73 END
                        FROM json_each(OLD.document,'$.DBClusterMembers') member
                        JOIN rds_resources writer ON writer.account=NEW.account AND writer.region=NEW.region AND writer.kind='db' AND writer.name=member.value->>'DBInstanceIdentifier'
                        JOIN rds_resources reader ON reader.account=NEW.account AND reader.region=NEW.region AND reader.kind='db' AND reader.name=NEW.document->>'$.Local.Failover.Target'
                        WHERE member.value->>'IsClusterWriter'=1) END",
                _ => "NULL",
            };
            let target = if operation == "UPDATE" {
                "COALESCE(NEW.document->>'$.Local.Failover.Target',OLD.document->>'$.Local.Failover.Target')"
            } else {
                "NULL"
            };
            db.execute_batch(&format!("DROP TRIGGER IF EXISTS rds_events_{trigger_kind}_{operation}; CREATE TRIGGER rds_events_{trigger_kind}_{operation} AFTER {operation} ON rds_resources
                WHEN {row}.kind='{kind}'{changed} BEGIN
                DELETE FROM rds_events WHERE time < CAST(unixepoch('subsec')*1000 AS INTEGER)-{RETENTION};
                INSERT INTO rds_events(account,region,source,name,arn,time,category,message,pending_event)
                SELECT {row}.account,{row}.region,'{source}',{name},COALESCE(json_extract({row}.document,'$.{arn}'),''),CAST(unixepoch('subsec')*1000 AS INTEGER),
                    CASE WHEN code=6 THEN 'availability' WHEN code IN (59,60,61,190,196,197) THEN 'notification' ELSE {category} END,
                    CASE code
                        WHEN 3 THEN 'DB instance deleted.'
                        WHEN 5 THEN 'DB instance created.'
                        WHEN 6 THEN 'DB instance restarted.'
                        WHEN 13 THEN 'Multi-AZ instance failover started.'
                        WHEN 40 THEN 'Creating manual snapshot.'
                        WHEN 41 THEN 'Deleted user snapshot.'
                        WHEN 42 THEN 'Manual snapshot created.'
                        WHEN 49 THEN 'Multi-AZ instance failover completed.'
                        WHEN 59 THEN printf('Started copy of snapshot %s from region %s.',{row}.document->>'$.Local.CopySourceName',{row}.document->>'SourceRegion')
                        WHEN 60 THEN printf('Finished copy of snapshot %s from region %s in %d minutes.',{row}.document->>'$.Local.CopySourceName',{row}.document->>'SourceRegion',(unixepoch()-unixepoch({row}.document->>'SnapshotCreateTime'))/60)
                        WHEN 61 THEN printf('Canceled snapshot copy request of %s from region %s.',{row}.document->>'$.Local.CopySourceName',{row}.document->>'SourceRegion')
                        WHEN 71 THEN printf('Completed failover to DB instance: %s.',{target})
                        WHEN 72 THEN printf('Started same AZ failover to DB instance: %s.',{target})
                        WHEN 73 THEN printf('Started cross AZ failover to DB instance: %s.',{target})
                        WHEN 74 THEN 'Creating manual cluster snapshot.'
                        WHEN 75 THEN 'Manual cluster snapshot created.'
                        WHEN 87 THEN 'DB instance stopped.'
                        WHEN 88 THEN 'DB instance started.'
                        WHEN 90 THEN 'Creating automated snapshot.'
                        WHEN 91 THEN 'Automated snapshot created.'
                        WHEN 150 THEN 'DB cluster stopped.'
                        WHEN 151 THEN 'DB cluster started.'
                        WHEN 168 THEN 'Creating automated cluster snapshot.'
                        WHEN 169 THEN 'Automated cluster snapshot created.'
                        WHEN 170 THEN 'DB cluster created.'
                        WHEN 171 THEN 'DB cluster deleted.'
                        WHEN 190 THEN printf('Canceled snapshot copy request of %s in region %s.',{row}.document->>'$.Local.CopySourceName',{row}.region)
                        WHEN 196 THEN printf('Started copy of snapshot %s in region %s.',{row}.document->>'$.Local.CopySourceName',{row}.region)
                        WHEN 197 THEN printf('Finished copy of snapshot %s in region %s.',{row}.document->>'$.Local.CopySourceName',{row}.region)
                        WHEN 203 THEN printf('RDS created DB proxy %s.',{name})
                        WHEN 204 THEN printf('RDS modified DB proxy %s.',{name})
                        WHEN 205 THEN printf('RDS deleted DB proxy %s.',{name})
                        ELSE '{source} ' || {name} || ' ' || {state} END,code
                FROM (SELECT {code} AS code); END;", trigger_kind=kind.replace('-',"_")))?;
        }
    }
    db.execute_batch("DROP TRIGGER IF EXISTS rds_snapshot_restored;
        CREATE TRIGGER rds_snapshot_restored AFTER UPDATE ON rds_resources
        WHEN NEW.kind='db' AND OLD.document->>'DBInstanceStatus'='creating'
            AND NEW.document->>'DBInstanceStatus'='available' AND OLD.document->>'$.Local.RestoreSnapshotId' IS NOT NULL BEGIN
        INSERT INTO rds_events(account,region,source,name,arn,time,category,message,pending_event)
        SELECT account,region,'db-snapshot',name,document->>'DBSnapshotArn',CAST(unixepoch('subsec')*1000 AS INTEGER),
            'restoration',printf('Restored from snapshot %s.',name),43
        FROM rds_resources WHERE account=NEW.account AND region=NEW.region AND kind='snapshot'
            AND document->>'$.Local.Id'=OLD.document->>'$.Local.RestoreSnapshotId';
        END;")?;
    for (kind, failed, canceled, label) in [
        ("snapshot", 159, 160, "snapshot"),
        ("cluster-snapshot", 162, 163, "cluster snapshot"),
    ] {
        db.execute_batch(&format!("DROP TRIGGER IF EXISTS rds_export_{key};
            CREATE TRIGGER rds_export_{key} AFTER UPDATE ON rds_resources
            WHEN NEW.kind='export-task' AND NEW.document->>'SourceArn' LIKE '%:{kind}:%'
                AND OLD.document->>'Status' IS NOT NEW.document->>'Status'
                AND NEW.document->>'Status' IN ('FAILED','CANCELED') BEGIN
            INSERT INTO rds_events(account,region,source,name,arn,time,category,message,pending_event)
            SELECT NEW.account,NEW.region,'db-{kind}',substr(arn,instr(arn,':{kind}:')+length(':{kind}:')),arn,
                CAST(unixepoch('subsec')*1000 AS INTEGER),'notification',
                CASE status WHEN 'FAILED' THEN 'The {label} export task failed.' ELSE 'The {label} export task was canceled.' END,
                CASE status WHEN 'FAILED' THEN {failed} ELSE {canceled} END
            FROM (SELECT NEW.document->>'SourceArn' AS arn,NEW.document->>'Status' AS status);
            END;",key=kind.replace('-',"_")))?;
    }
    // Custom endpoints report under their parent, including after a proxy rename.
    for (operation, code, category, message) in [
        (
            "INSERT",
            206,
            "creation",
            "RDS created endpoint %s for DB proxy %s.",
        ),
        (
            "UPDATE",
            207,
            "configuration change",
            "RDS modified the end point of the DB proxy %s.",
        ),
        (
            "DELETE",
            208,
            "deletion",
            "RDS deleted endpoint %s for DB proxy %s.",
        ),
    ] {
        let row = if operation == "DELETE" { "OLD" } else { "NEW" };
        let (changed, args) = if operation == "UPDATE" {
            (
                " AND (OLD.document->>'DBProxyEndpointName' IS NOT NEW.document->>'DBProxyEndpointName' OR OLD.document->>'VpcSecurityGroupIds' IS NOT NEW.document->>'VpcSecurityGroupIds')",
                String::new(),
            )
        } else {
            ("", format!("{row}.document->>'DBProxyEndpointName',"))
        };
        db.execute_batch(&format!("DROP TRIGGER IF EXISTS rds_proxy_endpoint_{operation};
            CREATE TRIGGER rds_proxy_endpoint_{operation} AFTER {operation} ON rds_resources
            WHEN {row}.kind='db-proxy-endpoint' AND {row}.document->>'IsDefault'=0{changed} BEGIN
            INSERT INTO rds_events(account,region,source,name,arn,time,category,message,pending_event)
            SELECT account,region,'db-proxy',document->>'DBProxyName',document->>'DBProxyArn',
                CAST(unixepoch('subsec')*1000 AS INTEGER),'{category}',printf('{message}',{args}document->>'DBProxyName'),{code}
            FROM rds_resources WHERE account={row}.account AND region={row}.region AND kind='db-proxy' AND name={row}.document->>'$.Local.ProxyId';
            END;"))?;
    }
    // Aurora data group events follow the identifier across cluster moves.
    // https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/aurora-data-groups-reference.html
    db.execute_batch(&format!("
        DROP TRIGGER IF EXISTS rds_data_group_update;
        CREATE TRIGGER rds_data_group_update AFTER UPDATE ON rds_resources
        WHEN NEW.kind='data-group' AND OLD.document->>'Status' IS NOT NEW.document->>'Status' BEGIN
            DELETE FROM rds_events WHERE time < CAST(unixepoch('subsec')*1000 AS INTEGER)-{RETENTION};
            INSERT INTO rds_events(account,region,source,name,arn,time,category,message,pending_event)
            SELECT NEW.account,NEW.region,'data-group',NEW.name,NEW.document->>'DataGroupArn',
                CAST(unixepoch('subsec')*1000 AS INTEGER),
                CASE code WHEN 515 THEN 'creation' WHEN 534 THEN 'failure' ELSE 'notification' END,
                CASE code
                    WHEN 515 THEN 'Data group created'
                    WHEN 531 THEN printf('Started data group prepare-move from %s to %s',NEW.document->>'DBClusterIdentifier',NEW.document->>'TargetDBClusterIdentifier')
                    WHEN 532 THEN 'Data group ready for move (prepare complete)'
                    WHEN 533 THEN 'Data group move complete - execute done'
                    WHEN 534 THEN 'RDS-EVENT-0534: Move interrupted before all databases were copied. Changes rolled back.'
                    WHEN 535 THEN printf('Data group prepare-move from %s to %s was cancelled',OLD.document->>'DBClusterIdentifier',OLD.document->>'TargetDBClusterIdentifier')
                END, code
            FROM (SELECT CASE (OLD.document->>'Status') || ':' || (NEW.document->>'Status')
                    WHEN 'creating:active' THEN 515
                    WHEN 'active:preparing-for-move' THEN 531
                    WHEN 'preparing-for-move:ready-to-move' THEN 532
                    WHEN 'move-in-progress:active' THEN 533
                    WHEN 'move-in-progress:ready-to-move' THEN 534
                    WHEN 'preparing-for-move:cancelling-move' THEN 535
                    WHEN 'ready-to-move:cancelling-move' THEN 535
                END AS code)
            WHERE code IS NOT NULL;
        END;
        DROP TRIGGER IF EXISTS rds_data_group_delete;
        CREATE TRIGGER rds_data_group_delete AFTER DELETE ON rds_resources
        WHEN OLD.kind='data-group' BEGIN
            INSERT INTO rds_events(account,region,source,name,arn,time,category,message,pending_event)
            VALUES(OLD.account,OLD.region,'data-group',OLD.name,OLD.document->>'DataGroupArn',
                CAST(unixepoch('subsec')*1000 AS INTEGER),'deletion','Data group deleted',536);
        END;"))?;
    super::subscriptions::initialize(db)?;
    Ok(())
}

pub(super) fn data_group_failure(
    db: &Connection,
    ctx: &Context,
    group: &Value,
    code: u16,
    message: &str,
) -> Result<(), Error> {
    db.execute(
        "INSERT INTO rds_events(account,region,source,name,arn,time,category,message,pending_event)
        VALUES(?1,?2,'data-group',?3,?4,CAST(unixepoch('subsec')*1000 AS INTEGER),'failure',?5,?6)",
        params![
            ctx.account,
            ctx.region,
            required(group, "DataGroupIdentifier")?,
            required(group, "DataGroupArn")?,
            message,
            code
        ],
    )?;
    Ok(())
}

pub(super) fn describe(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    no_filters(input)?;
    let source = text(input, "SourceType");
    if text(input, "SourceIdentifier").is_some() && source.is_none() {
        return Err(Error::new(
            "InvalidParameterCombination",
            "SourceIdentifier requires SourceType",
        ));
    }
    if text(input, "SourceIdentifier")
        .is_some_and(|s| s.ends_with('-') || s.contains("--") || s.starts_with("arn:"))
    {
        return Err(invalid(
            "SourceIdentifier must be a resource name without a trailing or consecutive hyphen",
        ));
    }
    let categories: Vec<_> = input
        .as_object()
        .into_iter()
        .flat_map(|m| m.iter())
        .filter(|(key, _)| {
            key.starts_with("EventCategories.EventCategory.")
                || key.starts_with("EventCategories.member.")
        })
        .filter_map(|(_, value)| value.as_str())
        .collect();
    if source.is_some_and(|s| !SOURCES.contains(&s)) {
        return Err(invalid("Invalid SourceType"));
    }
    let duration = text(input, "Duration")
        .unwrap_or("60")
        .parse::<i64>()
        .ok()
        .filter(|v| (1..=20160).contains(v))
        .ok_or_else(|| invalid("Duration must be 1 to 20160 minutes"))?;
    let limit = text(input, "MaxRecords")
        .unwrap_or("100")
        .parse::<usize>()
        .ok()
        .filter(|v| (20..=100).contains(v))
        .ok_or_else(|| invalid("MaxRecords must be 20 to 100"))?;
    let timestamp = |key| -> Result<Option<i64>, Error> {
        text(input, key)
            .map(|value| {
                DateTime::parse_from_rfc3339(value)
                    .map(|t| t.timestamp_millis())
                    .map_err(|_| invalid(format!("Invalid {key}")))
            })
            .transpose()
    };
    let now = Utc::now().timestamp_millis();
    let mut end = timestamp("EndTime")?.unwrap_or(now);
    let mut start = timestamp("StartTime")?.unwrap_or(end - duration * 60_000);
    if start > end {
        return Err(invalid("StartTime must not exceed EndTime"));
    }
    let mut query = input.clone();
    for key in ["Marker", "MaxRecords"] {
        query.as_object_mut().expect("query").remove(key);
    }
    let binding = json!({"account":ctx.account,"region":ctx.region,"query":query});
    let mut after = 0i64;
    let mut high: i64 = db.query_row(
        "SELECT COALESCE(MAX(id),0) FROM rds_events WHERE account=?1 AND region=?2",
        params![ctx.account, ctx.region],
        |r| r.get(0),
    )?;
    if let Some(marker) = text(input, "Marker") {
        let token: Value = URL_SAFE_NO_PAD
            .decode(marker)
            .ok()
            .and_then(|b| serde_json::from_slice(&b).ok())
            .ok_or_else(|| invalid("Invalid Marker"))?;
        if token["binding"] != binding {
            return Err(invalid("Marker belongs to another request"));
        }
        let integer = |key| token[key].as_i64().ok_or_else(|| invalid("Invalid Marker"));
        after = integer("after")?;
        high = integer("high")?;
        start = integer("start")?;
        end = integer("end")?;
        if after < 0 || after > high || start > end {
            return Err(invalid("Invalid Marker"));
        }
    }
    let mut statement = db.prepare("SELECT id,source,name,time,message,arn,category FROM rds_events WHERE account=?1 AND region=?2 AND id>?3 AND id<=?4 AND time>=?5 AND time<=?6 AND (?7 IS NULL OR source=?7) AND (?8 IS NULL OR name=?8) AND (?9='[]' OR category IN (SELECT value FROM json_each(?9))) ORDER BY id LIMIT ?10")?;
    let rows = statement
        .query_map(
            params![
                ctx.account,
                ctx.region,
                after,
                high,
                start.max(now - RETENTION),
                end,
                source,
                text(input, "SourceIdentifier"),
                serde_json::to_string(&categories)?,
                (limit + 1) as i64
            ],
            |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, i64>(3)?,
                    row.get::<_, String>(4)?,
                    row.get::<_, String>(5)?,
                    row.get::<_, String>(6)?,
                ))
            },
        )?
        .collect::<Result<Vec<_>, _>>()?;
    let events: Vec<_> = rows.iter().take(limit).map(|(_,source,name,time,message,arn,category)| json!({
        "SourceType":source,"SourceIdentifier":name,"Message":message,"SourceArn":arn,"EventCategories":[category],
        "Date":DateTime::<Utc>::from_timestamp_millis(*time).expect("stored timestamp").to_rfc3339(),
    })).collect();
    let mut result = json!({"Events":events});
    if rows.len() > limit {
        result["Marker"] = json!(URL_SAFE_NO_PAD.encode(serde_json::to_vec(&json!({
            "binding":binding,"after":rows[limit-1].0,"high":high,"start":start,"end":end,
        }))?));
    }
    Ok(result)
}

// RDS service notifications are best effort. Claim each event once, independently
// of SNS subscriptions, and never hold the database lock across discovery IPC.
#[cfg(any(feature = "eventbridge", feature = "discovery"))]
pub(super) async fn publish(
    store: &Store,
    #[cfg(feature = "discovery")] services: Option<&crate::discovery::Discovery>,
) -> Result<(), Error> {
    const CLAIM: &str =
        "UPDATE rds_events SET pending_event=NULL WHERE id=?1 AND pending_event IS NOT NULL";
    let rows = {
        let db = store.lock()?;
        let mut stmt = db.prepare_cached(
            "SELECT id,account,region,name,arn,category,message,pending_event,
                strftime('%Y-%m-%dT%H:%M:%fZ',time/1000.0,'unixepoch'),source
                FROM rds_events WHERE pending_event IS NOT NULL ORDER BY id LIMIT 100",
        )?;
        stmt.query_map([], |row| {
            let ctx = Context {
                account: row.get(1)?,
                region: row.get(2)?,
                endpoint: String::new(),
                identity: None,
                access_key: String::new(),
            };
            let name: String = row.get(3)?;
            let arn: String = row.get(4)?;
            let category: String = row.get(5)?;
            let message: String = row.get(6)?;
            let code: u16 = row.get(7)?;
            let date: String = row.get(8)?;
            let (kind, source_type) = match row.get::<_, String>(9)?.as_str() {
                "db-instance" => ("RDS DB Instance Event", "DB_INSTANCE"),
                "db-cluster" => ("RDS DB Cluster Event", "DB_CLUSTER"),
                "data-group" => ("RDS Data Group Event", "DATA_GROUP"),
                "db-snapshot" => ("RDS DB Snapshot Event", "SNAPSHOT"),
                "db-cluster-snapshot" => ("RDS DB Cluster Snapshot Event", "CLUSTER_SNAPSHOT"),
                "db-proxy" => ("RDS DB Proxy Event", "DB_PROXY"),
                _ => return Err(rusqlite::Error::InvalidQuery),
            };
            let event = json!({"version":"0","id":uuid::Uuid::new_v4().to_string(),
                    "source":"aws.rds","detail-type":kind,
                    "account":ctx.account,"region":ctx.region,"time":date,"resources":[arn],
                    "detail":{"EventCategories":[category],"SourceType":source_type,
                    "SourceArn":arn,"Date":date,"Message":message,"SourceIdentifier":name,
                    "EventID":format!("RDS-EVENT-{code:04}")}});
            Ok((row.get::<_, i64>(0)?, ctx, event))
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    if rows.is_empty() {
        return Ok(());
    }
    #[cfg(feature = "eventbridge")]
    {
        #[cfg(feature = "discovery")]
        let _ = services;
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        for (id, ctx, event) in rows {
            if tx.execute(CLAIM, [id])? == 1 {
                crate::eventbridge::default_bus(&tx, &ctx)?;
                crate::eventbridge::route(&tx, &ctx, "default", &event, false, 0)?;
            }
        }
        tx.commit()?;
    }
    #[cfg(not(feature = "eventbridge"))]
    {
        let services = services.filter(|s| s.endpoint("events").is_ok());
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_millis(250);
        for (id, ctx, event) in rows {
            if tokio::time::Instant::now() >= deadline {
                break;
            }
            if store.lock()?.execute(CLAIM, [id])? == 1
                && let Some(services) = services
            {
                let send = services.json(&ctx, "events", "AwsEmulatedEvents.PutRdsEvent", &event);
                match tokio::time::timeout_at(deadline, send).await {
                    Ok(Ok(_)) => (),
                    Ok(Err(error)) => tracing::warn!(%error, id, "RDS EventBridge delivery failed"),
                    Err(_) => {
                        tracing::warn!(id, "RDS EventBridge delivery timed out");
                        break;
                    }
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn event_history_is_atomic_and_schema_refresh_does_not_replay_resources() {
        let mut db = Connection::open_in_memory().unwrap();
        db.execute_batch("CREATE TABLE rds_resources(account TEXT,region TEXT,kind TEXT,name TEXT,document TEXT,PRIMARY KEY(account,region,kind,name));").unwrap();
        initialize(&db).unwrap();
        let ctx = Context {
            account: "123456789012".into(),
            region: "us-east-1".into(),
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        let mut doc = json!({"DBInstanceStatus":"creating","DBInstanceArn":"arn:aws:rds:us-east-1:123456789012:db:application"});
        {
            let tx = db.transaction().unwrap();
            save(&tx, &ctx, "db", "application", &doc).unwrap();
            assert_eq!(
                describe(&tx, &ctx, &json!({})).unwrap()["Events"]
                    .as_array()
                    .unwrap()
                    .len(),
                1
            );
            tx.rollback().unwrap();
        }
        assert!(
            describe(&db, &ctx, &json!({})).unwrap()["Events"]
                .as_array()
                .unwrap()
                .is_empty()
        );
        save(&db, &ctx, "db", "application", &doc).unwrap();
        doc["DBInstanceStatus"] = json!("failed");
        save(&db, &ctx, "db", "application", &doc).unwrap();
        let history = describe(&db, &ctx, &json!({})).unwrap();
        assert_eq!(history["Events"][1]["EventCategories"], json!(["failure"]));
        initialize(&db).unwrap();
        for _ in 0..3 {
            save(&db, &ctx, "db", "application", &doc).unwrap();
        }
        assert_eq!(describe(&db, &ctx, &json!({})).unwrap(), history);
        // An event failure must roll back the resource change in the same statement.
        db.execute_batch("CREATE TRIGGER reject_event BEFORE INSERT ON rds_events BEGIN SELECT RAISE(ABORT,'injected event failure'); END;").unwrap();
        doc["DBInstanceStatus"] = json!("available");
        assert!(save(&db, &ctx, "db", "application", &doc).is_err());
        assert_eq!(
            load(&db, &ctx, "db", "application").unwrap()["DBInstanceStatus"],
            "failed"
        );
        assert_eq!(describe(&db, &ctx, &json!({})).unwrap(), history);
    }
}

//! Independent native base-backup and transaction-log copies in a destination region.
use super::*;
use crate::rds::backups as catalog;
const KIND: &str = "backup-replication";

fn source_context(ctx: &Context, value: &str) -> Result<(Context, String), Error> {
    let pieces = value.splitn(7, ':').collect::<Vec<_>>();
    if pieces.len() != 7
        || pieces[0] != "arn"
        || pieces[1] != ctx.partition()
        || pieces[2] != "rds"
        || pieces[4] != ctx.account
        || pieces[5] != "db"
        || pieces[3] == ctx.region
        || pieces[6].is_empty()
    {
        return Err(invalid(
            "SourceDBInstanceArn must name a DB instance in this account and a different region",
        ));
    }
    if !ctx.regions().0.contains(&pieces[3]) {
        return Err(invalid("Unknown source region"));
    }
    let mut source = ctx.clone();
    source.region = pieces[3].into();
    Ok((source, pieces[6].into()))
}
fn configurations(store: &Store) -> Result<Vec<(Context, String, Value)>, Error> {
    let db = store.lock()?;
    let mut stmt = db.prepare(
        "SELECT account,region,name,document FROM rds_resources WHERE kind='backup-replication'",
    )?;
    stmt.query_map([], |r| {
        Ok((
            r.get::<_, String>(0)?,
            r.get::<_, String>(1)?,
            r.get::<_, String>(2)?,
            r.get::<_, String>(3)?,
        ))
    })?
    .map(|row| {
        let (account, region, name, raw) = row?;
        Ok((
            Context {
                account,
                region,
                endpoint: String::new(),
                identity: None,
                access_key: String::new(),
            },
            name,
            serde_json::from_str(&raw)?,
        ))
    })
    .collect()
}
pub(super) fn source_links(db: &Connection, ctx: &Context, config: &Value) -> Result<(), Error> {
    let source_arn = required(config, "SourceDBInstanceArn")?;
    let (source, name) = source_context(ctx, source_arn)?;
    let mut stmt = db.prepare("SELECT document FROM rds_resources WHERE account=?1 AND kind='backup-replication' AND json_extract(document,'$.Enabled')=1 AND json_extract(document,'$.SourceDBInstanceArn')=?2 ORDER BY region")?;
    let links = stmt
        .query_map(params![ctx.account, source_arn], |r| r.get::<_, String>(0))?
        .map(|row| {
            let doc: Value = serde_json::from_str(&row?)?;
            Ok(json!({"DBInstanceAutomatedBackupsArn":doc["DestinationBackupArn"]}))
        })
        .collect::<Result<Vec<_>, Error>>()?;
    db.execute("UPDATE rds_resources SET document=json_set(document,'$.DBInstanceAutomatedBackupsReplications',json(?1)) WHERE account=?2 AND region=?3 AND kind='db' AND name=?4",params![serde_json::to_string(&links)?,ctx.account,source.region,name])?;
    Ok(())
}
fn stop(store: &Store, ctx: &Context, name: &str, config: &mut Value) -> Result<Value, Error> {
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let mut backup = load(&tx, ctx, "auto-backup", name)?;
    backup["Status"] = json!("retained");
    config["Enabled"] = json!(false);
    save(&tx, ctx, "auto-backup", name, &backup)?;
    save(&tx, ctx, KIND, name, config)?;
    source_links(&tx, ctx, config)?;
    tx.commit()?;
    Ok(backup)
}
async fn copy(
    store: &Store,
    runtime: &Databases,
    ctx: &Context,
    name: &str,
    config: &mut Value,
    force: bool,
) -> Result<Value, Error> {
    let (source_ctx, source_name) = source_context(ctx, required(config, "SourceDBInstanceArn")?)?;
    let source = load(&*store.lock()?, &source_ctx, "db", &source_name);
    let mut source = match source {
        Ok(source) if source["Local"]["Id"] == config["SourceId"] => source,
        Ok(_) => return stop(store, ctx, name, config),
        Err(e) if e.status == StatusCode::NOT_FOUND => return stop(store, ctx, name, config),
        Err(e) => return Err(e),
    };
    let current = list(&*store.lock()?, ctx, "auto-backup")?
        .into_iter()
        .find(|b| {
            b["DbiResourceId"]
                .as_str()
                .is_some_and(|id| id.eq_ignore_ascii_case(name))
        });
    if source["BackupRetentionPeriod"].as_u64().unwrap_or(0) == 0 {
        return stop(store, ctx, name, config);
    }
    if source["DBInstanceStatus"] != "available" {
        return current.ok_or_else(|| {
            Error::new(
                "InvalidDBInstanceState",
                "Source must be available for the initial backup replication",
            )
        });
    }
    if force {
        history::maintain(runtime, store, &source_ctx, &mut source).await?;
        history::checkpoint(runtime, store, &source_ctx, &mut source).await?;
    }
    let mut window = catalog::window(&source)?;
    let latest = catalog::time(&window["LatestTime"])?;
    if current.as_ref().is_some_and(|b| {
        b["Status"] == "active"
            && b["BackupRetentionPeriod"] == config["BackupRetentionPeriod"]
            && b["RestoreWindow"]["LatestTime"] == window["LatestTime"]
    }) {
        return Ok(current.unwrap());
    }
    let retention = config["BackupRetentionPeriod"].as_i64().unwrap();
    let earliest = catalog::time(&window["EarliestTime"])?;
    window["EarliestTime"] = json!(
        earliest
            .max(latest - chrono::Duration::days(retention))
            .to_rfc3339()
    );
    let mut backup = catalog::document(ctx, &source)?;
    backup["BackupRetentionPeriod"] = json!(retention);
    backup["Tags"] = config["Tags"].clone();
    backup["DBInstanceAutomatedBackupsReplications"] = json!([]);
    backup["RestoreWindow"] = window;
    backup["Local"]["Replicated"] = json!(true);
    backup["Local"]["SourceRegion"] = json!(source_ctx.region);
    let generation = required(&backup["Local"], "Id")?.to_owned();
    // Record unpublished files so ordinary restore cleanup removes interrupted copies.
    save(&*store.lock()?, ctx, "db-restore", &generation, &backup)?;
    history::materialize(runtime, &source, &mut backup, latest).await?;
    history::retain(runtime, &source, &mut backup).await?;
    backup["Status"] = json!("active");
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    if let Some(mut previous) = current {
        previous["Local"]["RestoreCopy"] = json!(true);
        save(
            &tx,
            ctx,
            "db-restore",
            required(&previous["Local"], "Id")?,
            &previous,
        )?;
    }
    save(&tx, ctx, "auto-backup", name, &backup)?;
    config["DestinationBackupArn"] = backup["DBInstanceAutomatedBackupsArn"].clone();
    save(&tx, ctx, KIND, name, config)?;
    source_links(&tx, ctx, config)?;
    tx.execute("DELETE FROM rds_resources WHERE account=?1 AND region=?2 AND kind='db-restore' AND name=?3",params![ctx.account,ctx.region,generation])?;
    tx.commit()?;
    Ok(backup)
}

pub(super) async fn dispatch(
    store: &Store,
    runtime: &Databases,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let source_arn = required(input, "SourceDBInstanceArn")?;
    let (source_ctx, source_name) = source_context(ctx, source_arn)?;
    if action == "StopDBInstanceAutomatedBackupsReplication" {
        let mut config = list(&*store.lock()?, ctx, KIND)?
            .into_iter()
            .find(|c| c["SourceDBInstanceArn"] == source_arn)
            .ok_or_else(|| {
                Error::new(
                    "DBInstanceNotFound",
                    "No backup replication exists for this source",
                )
            })?;
        let name = required(&config, "DbiResourceId")?.to_lowercase();
        if config["Enabled"] == true {
            copy(store, runtime, ctx, &name, &mut config, true).await?;
        }
        return Ok(json!({"DBInstanceAutomatedBackup":public(stop(store,ctx,&name,&mut config)?)}));
    }
    if runtime.pglite.is_some() || input.get("KmsKeyId").is_some() {
        return Err(Error::unsupported(
            "Backup replication requires native unencrypted PostgreSQL or MySQL",
        ));
    }
    if ctx.region.starts_with("us-gov-") {
        return Err(Error::unsupported("GovCloud backup replication"));
    }
    let source = load(&*store.lock()?, &source_ctx, "db", &source_name)?;
    if source.get("DBClusterIdentifier").is_some()
        || !matches!(text(&source, "Engine"), Some("postgres" | "mysql"))
        || source["StorageEncrypted"] == true
    {
        return Err(Error::unsupported(
            "Backup replication requires an unencrypted standalone PostgreSQL or MySQL instance",
        ));
    }
    if source["DBInstanceStatus"] != "available"
        || source["BackupRetentionPeriod"].as_u64().unwrap_or(0) == 0
    {
        return Err(Error::new(
            "InvalidDBInstanceState",
            "Source must be available with automated backups enabled",
        ));
    }
    let retention = catalog::retention(input, 7)?;
    if retention == 0 {
        return Err(invalid("Replication retention must be 1 to 35 days"));
    }
    if retention > source["BackupRetentionPeriod"].as_u64().unwrap() {
        return Err(Error::unsupported(
            "Replication retention longer than source native history",
        ));
    }
    let name = required(&source, "DbiResourceId")?.to_lowercase();
    if list(&*store.lock()?, ctx, KIND)?
        .iter()
        .any(|c| c["DbiResourceId"] == source["DbiResourceId"] && c["Enabled"] == true)
    {
        return Err(Error::new(
            "InvalidDBInstanceAutomatedBackupState",
            "Backup replication is already enabled",
        ));
    }
    let mut config = json!({"SourceDBInstanceArn":source_arn,"SourceId":source["Local"]["Id"],"DbiResourceId":source["DbiResourceId"],"BackupRetentionPeriod":retention,"Tags":tags(input)?,"Enabled":true});
    let backup = copy(store, runtime, ctx, &name, &mut config, true).await?;
    Ok(json!({"DBInstanceAutomatedBackup":public(backup)}))
}

// Caller holds the native operation lock. A failed copy keeps the last durable generation.
pub(super) async fn reconcile(
    store: &Store,
    runtime: &Databases,
    destination: Option<&Context>,
    source: Option<(&Context, &str)>,
    force: bool,
) -> Result<(), Error> {
    for (ctx, name, mut config) in configurations(store)? {
        if config["Enabled"] != true
            || destination.is_some_and(|d| d.account != ctx.account || d.region != ctx.region)
        {
            continue;
        }
        if let Some((source_ctx, source_name)) = source {
            if config["SourceDBInstanceArn"] != arn(source_ctx, "db", source_name) {
                continue;
            }
        }
        if let Err(error) = copy(store, runtime, &ctx, &name, &mut config, force).await {
            if force {
                return Err(error);
            }
            tracing::warn!(%error,"Automated backup replication will retry");
        }
    }
    Ok(())
}
pub(super) fn validate_retention(
    store: &Store,
    ctx: &Context,
    source: &Value,
    retention: u64,
) -> Result<(), Error> {
    for (destination, _, config) in configurations(store)? {
        if destination.account == ctx.account
            && config["Enabled"] == true
            && config["SourceDBInstanceArn"] == source["DBInstanceArn"]
            && config["BackupRetentionPeriod"].as_u64().unwrap() > retention
        {
            return Err(Error::unsupported(
                "Stop backup replication before reducing source retention below destination retention",
            ));
        }
    }
    Ok(())
}

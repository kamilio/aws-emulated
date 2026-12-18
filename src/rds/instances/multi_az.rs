//! Native synchronous standbys and recoverable PostgreSQL promotion.
use super::*;

pub(super) fn slot(document: &Value) -> Result<String, Error> {
    Ok(format!(
        "reader_{}",
        uuid::Uuid::parse_str(required(&document["Local"]["Reader"], "Id")?)
            .map_err(runtime_error)?
            .simple()
    ))
}

pub(super) fn configure(
    runtime: &Databases,
    ctx: &Context,
    document: &mut Value,
) -> Result<(), Error> {
    let primary = required(document, "AvailabilityZone")?;
    let secondary = if let Some(subnets) = document["DBSubnetGroup"]["Subnets"].as_array() {
        subnets
            .iter()
            .filter_map(|s| s["SubnetAvailabilityZone"]["Name"].as_str())
            .find(|zone| *zone != primary)
            .ok_or_else(|| invalid("Multi-AZ requires subnets in two availability zones"))?
            .to_owned()
    } else {
        format!(
            "{}{}",
            ctx.region,
            if primary.ends_with('a') { "b" } else { "a" }
        )
    };
    document["SecondaryAvailabilityZone"] = json!(secondary);
    if document["Local"].get("Reader").is_none() {
        let listener = TcpListener::bind((runtime.bind, 0)).map_err(runtime_error)?;
        document["Local"]["Reader"] = json!({"Id":uuid::Uuid::new_v4().to_string(),
            "Port":listener.local_addr().map_err(runtime_error)?.port()});
    }
    Ok(())
}

fn running(live: &mut HashMap<String, Child>, id: &str) -> Result<bool, Error> {
    match live.get_mut(id) {
        Some(child) => Ok(child.try_wait().map_err(runtime_error)?.is_none()),
        None => Ok(false),
    }
}

// Recovery may run before the old owner's children have finished shutting down.
pub(super) async fn fence(
    runtime: &Databases,
    live: &mut HashMap<String, Child>,
    document: &Value,
) -> Result<(), Error> {
    if let Some(mut child) = live.remove(required(&document["Local"], "Id")?) {
        stop_child(&mut child).await;
    }
    if mysql::engine(document) { return mysql::fence(runtime,document).await; }
    let data = runtime.directory(document)?.join("pgdata");
    let pid = fs::read_to_string(data.join("postmaster.pid"))
        .ok()
        .and_then(|text| text.lines().next()?.parse::<i32>().ok())
        .filter(|pid| *pid > 0);
    if let Some(pid) = pid
        && nix::sys::signal::kill(nix::unistd::Pid::from_raw(pid), None).is_ok()
    {
        if fs::canonicalize(format!("/proc/{pid}/cwd")).ok() != fs::canonicalize(&data).ok() {
            return Err(runtime_error(
                "Refusing to stop a PostgreSQL PID belonging to another directory",
            ));
        }
        output(
            runtime
                .command("pg_ctl")
                .arg("-D")
                .arg(data)
                .args(["stop", "-m", "fast", "-w", "-t", "10"]),
        )
        .await.map_err(|mut error| {
            error.message.push_str("; recovery requires pg_ctl from the matching PostgreSQL server tools in --postgres-bin (or rerun scripts/install-postgres.py)");
            error
        })?;
    }
    runtime.certificates.lock().map_err(runtime_error)?.remove(&(native_port(document)? as u16));
    Ok(())
}

pub(super) async fn failover(
    runtime: &Databases,
    store: &Store,
    ctx: &Context,
    live: &mut HashMap<String, Child>,
    document: &mut Value,
    planned: bool,
) -> Result<(), Error> {
    if document["MultiAZ"] != true {
        return Err(Error::new(
            "InvalidDBInstanceState",
            "ForceFailover requires a Multi-AZ instance",
        ));
    }
    if !matches!(
        text(document, "DBInstanceStatus"),
        Some("available" | "failed")
    ) {
        return Err(Error::new(
            "InvalidDBInstanceState",
            "Instance is not available for failover",
        ));
    }
    snapshots::guard_source(&*store.lock()?, ctx, document)?;
    if !running(live, required(&document["Local"]["Reader"], "Id")?)? {
        return Err(Error::new(
            "InvalidDBInstanceState",
            "The Multi-AZ standby is unavailable",
        ));
    }
    if planned {
        readers::catch_up(runtime, document).await?;
    }
    document["Local"]["Failover"] = json!({"Stage":"promote","PrimaryZone":document["AvailabilityZone"],
        "StandbyZone":document["SecondaryAvailabilityZone"]});
    document["DBInstanceStatus"] = json!("rebooting");
    save_database(store, ctx, document)?;
    finish(runtime, store, ctx, live, document).await
}

pub(super) async fn finish(
    runtime: &Databases,
    store: &Store,
    ctx: &Context,
    live: &mut HashMap<String, Child>,
    document: &mut Value,
) -> Result<(), Error> {
    promote(runtime, store, ctx, live, document).await?;
    runtime.start(live, document).await?;
    document["AvailabilityZone"] = document["Local"]["Failover"]["StandbyZone"].clone();
    document["SecondaryAvailabilityZone"] = document["Local"]["Failover"]["PrimaryZone"].clone();
    document["Local"]
        .as_object_mut()
        .unwrap()
        .remove("Failover");
    document["DBInstanceStatus"] = json!("available");
    document["Local"]["Initialized"] = json!(true);
    save_database(store, ctx, document)
}

// Both Aurora and Multi-AZ retain their public ports while promoting the native copy.
pub(super) async fn promote(
    runtime: &Databases,
    store: &Store,
    ctx: &Context,
    live: &mut HashMap<String, Child>,
    document: &mut Value,
) -> Result<(), Error> {
    let root = runtime.directory(document)?;
    let mysql = mysql::engine(document);
    let data = root.join(if mysql {"mysql-data"} else {"pgdata"});
    let old = root.join("old-primary");
    let reader = readers::document(document);
    let reader_root = runtime.directory(&reader)?;
    let standby = reader_root.join(if mysql {"mysql-data"} else {"pgdata"});
    if document["Local"]["Failover"]["Stage"] == "promote" {
        if mysql {
            runtime.start_native(live,document).await?;
            runtime.admin_sql(document,"SET GLOBAL super_read_only=ON").await?;
            mysql::replicas::start(runtime,live,document,&reader).await?;
            readers::catch_up_reader(runtime,document,&reader).await?;
        }
        fence(runtime, live, document).await?;
        runtime.start_native(live, &reader).await?;
        if !mysql && read_replicas::has_replicas(document) {
            read_replicas::restore_slots(runtime, store, ctx, document, &reader).await?;
        }
        if mysql {
            runtime.admin_sql(&reader,"STOP REPLICA; RESET REPLICA ALL; SET GLOBAL super_read_only=OFF; SET GLOBAL read_only=OFF").await?;
        } else if runtime
            .sql(
                &standby,
                native_port(&reader)?,
                "SELECT pg_is_in_recovery()",
            )
            .await?
            .trim()
            == "t"
        {
            if runtime
                .sql(
                    &standby,
                    native_port(&reader)?,
                    "SELECT pg_promote(true,10)",
                )
                .await?
                .trim()
                != "t"
            {
                return Err(runtime_error("PostgreSQL standby promotion timed out"));
            }
        }
        fence(runtime, live, &reader).await?;
        document["Local"]["Failover"]["Stage"] = json!("swap");
        save_database(store, ctx, document)?;
    }
    if document["Local"]["Failover"]["Stage"] == "swap" {
        fence(runtime, live, document).await?;
        fence(runtime, live, &reader).await?;
        if !old.exists() {
            fs::rename(&data, &old).map_err(runtime_error)?;
            fs::File::open(&root)
                .and_then(|f| f.sync_all())
                .map_err(runtime_error)?;
        }
        if standby.exists() {
            fs::rename(&standby, &data).map_err(runtime_error)?;
        }
        if !data.join(if mysql {"mysql"} else {"PG_VERSION"}).exists() {
            return Err(runtime_error("Promoted database data is missing"));
        }
        // The promoted server must never reconnect to its former primary.
        if !mysql { private_write(&data.join("postgresql.auto.conf"), b"")?; }
        for directory in [&data, &root, &reader_root] {
            fs::File::open(directory)
                .and_then(|f| f.sync_all())
                .map_err(runtime_error)?;
        }
        document["Local"]["Failover"]["Stage"] = json!("rebuild");
        save_database(store, ctx, document)?;
    }
    if document["Local"]["Failover"]["Stage"] != "rebuild" {
        return Err(runtime_error("Unknown database promotion stage"));
    }
    runtime.start_native(live, document).await?;
    readers::start_native(runtime, live, document).await?;
    if old.exists() {
        fs::remove_dir_all(old).map_err(runtime_error)?;
    }
    Ok(())
}

pub(super) async fn apply(
    runtime: &Databases,
    store: &Store,
    ctx: &Context,
    live: &mut HashMap<String, Child>,
    document: &mut Value,
) -> Result<(), Error> {
    runtime.start_native(live, document).await?;
    runtime.reload(document).await?;
    if document["MultiAZ"] == true {
        readers::start_native(runtime, live, document).await?;
    } else if document["Local"].get("Reader").is_some() {
        let reader = readers::document(document);
        readers::stop(live, document).await;
        if !mysql::engine(document) {
            runtime.sql(&runtime.directory(document)?.join("pgdata"),native_port(document)?,&format!(
                "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name={}",quote(&slot(document)?))).await?;
        }
        logging::archive(runtime, store, ctx, document, &reader)?;
        let path = runtime.directory(&reader)?;
        if path.exists() {
            fs::remove_dir_all(path).map_err(runtime_error)?;
        }
        document["Local"].as_object_mut().unwrap().remove("Reader");
        document
            .as_object_mut()
            .unwrap()
            .remove("SecondaryAvailabilityZone");
    }
    runtime.start(live, document).await?;
    document["DBInstanceStatus"] = json!("available");
    save_database(store, ctx, document)
}

pub(super) async fn modify(
    runtime: &Databases,
    store: &Store,
    ctx: &Context,
    live: &mut HashMap<String, Child>,
    input: &Value,
    document: &mut Value,
) -> Result<(), Error> {
    let enabled = clusters::boolean(input, "MultiAZ", document["MultiAZ"] == true)?;
    if enabled == (document["MultiAZ"] == true) {
        return Ok(());
    }
    document["MultiAZ"] = json!(enabled);
    if enabled {
        configure(runtime, ctx, document)?;
    }
    document["DBInstanceStatus"] = json!("modifying");
    save_database(store, ctx, document)?;
    apply(runtime, store, ctx, live, document).await
}

pub(super) async fn reconcile(
    runtime: &Databases,
    store: &Store,
    live: &mut HashMap<String, Child>,
) -> Result<(), Error> {
    let rows = {
        let db = store.lock()?;
        let mut query = db.prepare("SELECT account,region,document FROM rds_resources WHERE kind='db' AND json_extract(document,'$.DBClusterIdentifier') IS NULL AND (json_extract(document,'$.MultiAZ')=1 OR json_extract(document,'$.DBInstanceStatus')='modifying')")?;
        query
            .query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?
    };
    for (account, region, raw) in rows {
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        let mut document: Value = serde_json::from_str(&raw)?;
        let result = async {
            if document["Local"].get("Failover").is_some() {
                return finish(runtime, store, &ctx, live, &mut document).await;
            }
            if document["DBInstanceStatus"] == "modifying" {
                return apply(runtime, store, &ctx, live, &mut document).await;
            }
            if !matches!(
                text(&document, "DBInstanceStatus"),
                Some("available" | "failed")
            ) || document["Local"]["Initialized"] != true
            {
                return Ok(());
            }
            if !running(live, required(&document["Local"], "Id")?)?
                && running(live, required(&document["Local"]["Reader"], "Id")?)?
            {
                return failover(runtime, store, &ctx, live, &mut document, false).await;
            }
            runtime.start(live, &document).await?;
            if document["DBInstanceStatus"] != "available" {
                document["DBInstanceStatus"] = json!("available");
                save_database(store, &ctx, &document)?;
            }
            Ok(())
        }
        .await;
        if let Err(error) = result {
            tracing::warn!(%error,"Multi-AZ recovery will retry");
        }
    }
    Ok(())
}

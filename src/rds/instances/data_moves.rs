//! Move complete PostgreSQL databases between native data groups.
use super::*;

pub(super) async fn transfer(
    runtime: &Databases,
    store: &Store,
    ctx: &Context,
    doc: &mut Value,
    source: &Value,
    target: &Value,
    name: &str,
) -> Result<(), Error> {
    let source_data = runtime.directory(source)?.join("pgdata");
    let target_data = runtime.directory(target)?.join("pgdata");
    let source_port = native_port(source)?;
    let target_port = native_port(target)?;
    let blocked=runtime.admin_sql(source,&format!(
        "SELECT EXISTS(SELECT FROM pg_tablespace t CROSS JOIN LATERAL pg_tablespace_databases(t.oid) AS db(id)
         JOIN pg_database d ON d.oid=db.id WHERE t.spcname={} AND (d.dattablespace<>t.oid OR EXISTS(SELECT FROM pg_replication_slots WHERE datoid=d.oid)))",quote(name))).await?;
    if blocked.trim() != "f" {
        return Err(Error::new(
            "InvalidDataGroupStateFault",
            "Remove objects belonging to other databases and logical replication slots before moving",
        ));
    }
    let rows = runtime.sql(&source_data, source_port, &format!(
        "SELECT COALESCE(json_agg(json_build_object('oid',d.oid::bigint,'name',d.datname,'owner',pg_get_userbyid(d.datdba),'limit',d.datconnlimit,'encoding',pg_encoding_to_char(d.encoding),'collate',d.datcollate,'ctype',d.datctype,'provider',d.datlocprovider,'template',d.datistemplate,'allow',d.datallowconn)), '[]'::json) FROM pg_database d JOIN pg_tablespace t ON t.oid=d.dattablespace WHERE t.spcname={}", quote(name)
    )).await?;
    let databases: Vec<Value> = serde_json::from_str(rows.trim())?;
    if space_id(runtime, target, name).await?.is_some() {
        return Err(invalid(
            "A tablespace with this name already exists on the target",
        ));
    }
    for database in &databases {
        if database["template"] == true
            || database["allow"] != true
            || database["provider"] != "c"
            || database["name"] == "postgres"
        {
            return Err(invalid(
                "Data group migration requires connectable, non-template databases with libc locales",
            ));
        }
        let db_name = required(database, "name")?;
        let owner = required(database, "owner")?;
        let check = runtime.sql(&target_data, target_port, &format!(
            "SELECT EXISTS(SELECT FROM pg_database WHERE datname={}) OR NOT EXISTS(SELECT FROM pg_roles WHERE rolname={})", quote(db_name), quote(owner)
        )).await?;
        if check.trim() != "f" {
            let reason =
                format!("Target database {db_name} already exists or its owner {owner} is missing");
            events::data_group_failure(
                &*store.lock()?,
                ctx,
                doc,
                534,
                &format!("RDS-EVENT-0534: {reason}"),
            )?;
            return Err(invalid(reason));
        }
    }
    let token = uuid::Uuid::new_v4().simple().to_string();
    let space = format!("dg_{token}");
    let staging = runtime
        .directory(source)?
        .join(format!("data-move-{token}"));
    let id = required(doc, "DataGroupIdentifier")?.to_owned();
    doc["Status"] = json!("move-in-progress");
    doc["Local"]["Move"] = json!({"Token":token,"SourceId":source["Local"]["Id"],"Databases":databases,
        "SourceSpace":space_id(runtime,source,name).await?.ok_or_else(||invalid("Missing data group tablespace"))?});
    save(&*store.lock()?, ctx, "data-group", &id, doc)?;
    let result: Result<(), Error> = async {
        private_directory(&staging).map_err(runtime_error)?;
        data_groups::create_space(runtime,target,&space).await?;
        for database in &databases {
            let db_name = required(database, "name")?;
            runtime.sql(&source_data, source_port, &format!("ALTER DATABASE {} CONNECTION LIMIT 0", identifier(db_name))).await?;
            runtime.sql(&source_data, source_port, &format!(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname={};", quote(db_name)
            )).await?;
        }
        for (index, database) in databases.iter().enumerate() {
            let db_name = required(database, "name")?;
            let archive = staging.join(format!("{index}.dump"));
            let mut dump = runtime.command("pg_dump");
            dump.current_dir(&source_data)
                .args(["--host=/proc/self/cwd", "--username=rdsadmin", "--format=custom"])
                .env("PGPORT", source_port.to_string()).env("PGCONNECT_TIMEOUT", "2")
                .env("PGDATABASE", db_name).arg("--file").arg(&archive);
            run(&mut dump).await?;
            runtime.sql(&target_data, target_port, &format!(
                "CREATE DATABASE {} WITH TEMPLATE template0 OWNER {} ENCODING {} LC_COLLATE {} LC_CTYPE {} TABLESPACE {} CONNECTION LIMIT 0",
                identifier(db_name), identifier(required(database,"owner")?), quote(required(database,"encoding")?),
                quote(required(database,"collate")?), quote(required(database,"ctype")?), identifier(&space)
            )).await?;
            let mut restore = runtime.command("pg_restore");
            restore.current_dir(&target_data)
                .args(["--host=/proc/self/cwd", "--username=rdsadmin", "--exit-on-error", "--single-transaction"])
                .env("PGPORT", target_port.to_string()).env("PGCONNECT_TIMEOUT", "2")
                // Quote the database name inside libpq conninfo.
                .arg("--dbname").arg(format!("host=/proc/self/cwd port={target_port} user=rdsadmin dbname='{}'", db_name.replace('\\', "\\\\").replace('\'', "\\'")))
                .arg(&archive);
            run(&mut restore).await?;
        }
        // Only a durable checkpoint can authorize removing the originals.
        let target_space=space_id(runtime,target,&space).await?.ok_or_else(||invalid("Missing staging tablespace"))?;
        let copies=contents(runtime,target,target_space).await?;
        if copies.len()!=databases.len() || databases.iter().any(|db|!copies.contains_key(db["name"].as_str().unwrap())){
            return Err(invalid("Destination databases changed during move"));
        }
        doc["Local"]["Move"]["TargetSpace"]=json!(target_space);
        doc["Local"]["Move"]["Copies"]=json!(copies);
        save(&*store.lock()?,ctx,"data-group",&id,doc)?;
        Ok(())
    }
    .await;
    // Read the persisted decision even if writing the checkpoint failed.
    *doc = finish(runtime, store, ctx, &id).await?;
    result
}

async fn space_id(runtime: &Databases, cluster: &Value, name: &str) -> Result<Option<u64>, Error> {
    let oid = runtime
        .admin_sql(
            cluster,
            &format!(
                "SELECT oid FROM pg_tablespace WHERE spcname={}",
                quote(name)
            ),
        )
        .await?;
    if oid.trim().is_empty() {
        return Ok(None);
    }
    Ok(Some(oid.trim().parse().map_err(runtime_error)?))
}

async fn contents(
    runtime: &Databases,
    cluster: &Value,
    oid: u64,
) -> Result<BTreeMap<String, u64>, Error> {
    let rows=runtime.admin_sql(cluster,&format!("SELECT COALESCE(json_object_agg(datname,oid::bigint),'{{}}'::json) FROM pg_database WHERE dattablespace={oid}")).await?;
    Ok(serde_json::from_str(rows.trim())?)
}

async fn finish(
    runtime: &Databases,
    store: &Store,
    ctx: &Context,
    id: &str,
) -> Result<Value, Error> {
    let mut doc = load(&*store.lock()?, ctx, "data-group", id)?;
    let plan = &doc["Local"]["Move"];
    let name = required(&doc, "DataGroupName")?;
    let token = required(plan, "Token")?;
    let space = format!("dg_{token}");
    let source = load(
        &*store.lock()?,
        ctx,
        "cluster",
        required(&doc, "DBClusterIdentifier")?,
    )?;
    let target = load(
        &*store.lock()?,
        ctx,
        "cluster",
        required(&doc, "TargetDBClusterIdentifier")?,
    )?;
    if source["Local"]["Id"] != plan["SourceId"]
        || target["Local"]["Id"] != doc["Local"]["TargetId"]
    {
        return Err(clusters::state_error(
            "Original move participants were replaced",
        ));
    }
    let staging = runtime
        .directory(&source)?
        .join(format!("data-move-{token}"));
    if staging.exists() {
        fs::remove_dir_all(staging).map_err(runtime_error)?;
    }
    let databases = plan["Databases"]
        .as_array()
        .ok_or_else(|| runtime_error("Missing move manifest"))?;
    let original = plan["SourceSpace"]
        .as_u64()
        .ok_or_else(|| runtime_error("Missing source tablespace"))?;
    let remaining = contents(runtime, &source, original).await?;
    let temporary = space_id(runtime, &target, &space).await?;
    let committed = plan["TargetSpace"].as_u64();
    if let Some(oid) = committed {
        if temporary.or(space_id(runtime, &target, name).await?) != Some(oid)
            || json!(contents(runtime, &target, oid).await?) != plan["Copies"]
        {
            return Err(clusters::state_error(
                "Target databases changed during move",
            ));
        }
        if temporary.is_some() {
            runtime
                .admin_sql(
                    &target,
                    &format!(
                        "ALTER TABLESPACE {} RENAME TO {}",
                        identifier(&space),
                        identifier(name)
                    ),
                )
                .await?;
        }
        for database in databases {
            let db = required(database, "name")?;
            if let Some(oid) = remaining.get(db) {
                if database["oid"] != *oid {
                    return Err(clusters::state_error("Source database was replaced"));
                }
                runtime
                    .admin_sql(&source, &format!("DROP DATABASE {}", identifier(db)))
                    .await?;
            }
        }
        if let Some(oid) = space_id(runtime, &source, name).await? {
            if oid != original {
                return Err(clusters::state_error("Source tablespace was replaced"));
            }
            data_groups::drop_space(runtime, &source, name).await?;
        }
    } else if let Some(oid) = temporary {
        // Only remove our private staging databases, never a name collision.
        let partial = contents(runtime, &target, oid).await?;
        for database in databases {
            let db = required(database, "name")?;
            if partial.contains_key(db) {
                runtime
                    .admin_sql(&target, &format!("DROP DATABASE {}", identifier(db)))
                    .await?;
            }
        }
        data_groups::drop_space(runtime, &target, &space).await?;
    }
    for database in databases {
        let db = required(database, "name")?;
        if committed.is_none() && remaining.get(db).copied() != database["oid"].as_u64() {
            continue;
        }
        let owner = if committed.is_some() {
            &target
        } else {
            &source
        };
        runtime
            .admin_sql(
                owner,
                &format!(
                    "ALTER DATABASE {} CONNECTION LIMIT {}",
                    identifier(db),
                    database["limit"]
                ),
            )
            .await?;
    }
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    doc["Local"].as_object_mut().unwrap().remove("Move");
    if committed.is_some() {
        doc["DBClusterIdentifier"] = doc
            .as_object_mut()
            .unwrap()
            .remove("TargetDBClusterIdentifier")
            .unwrap();
        doc["Local"].as_object_mut().unwrap().remove("TargetId");
        // Preserve independent tag updates made while the SQL tools were running.
        let mut source = load(
            &tx,
            ctx,
            "cluster",
            required(&source, "DBClusterIdentifier")?,
        )?;
        let mut target = load(
            &tx,
            ctx,
            "cluster",
            required(&target, "DBClusterIdentifier")?,
        )?;
        data_groups::record(&tx, ctx, &mut source, &doc, false)?;
        data_groups::record(&tx, ctx, &mut target, &doc, true)?;
    } else {
        doc["Status"] = json!("ready-to-move");
    }
    save(&tx, ctx, "data-group", id, &doc)?;
    tx.commit()?;
    Ok(doc)
}

pub(super) async fn recover(runtime: &Databases, store: &Store) -> Result<(), Error> {
    let pending = {
        let db = store.lock()?;
        let mut query=db.prepare("SELECT account,region,name FROM rds_resources WHERE kind='data-group' AND json_extract(document,'$.Local.Move') IS NOT NULL")?;
        query
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?
    };
    for (account, region, id) in pending {
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        if let Err(error) = finish(runtime, store, &ctx, &id).await {
            tracing::warn!(%error,%id,"Data group move recovery will retry");
        }
    }
    Ok(())
}

async fn run(command: &mut Command) -> Result<(), Error> {
    let program = command
        .as_std()
        .get_program()
        .to_string_lossy()
        .into_owned();
    let result = command
        .stdin(Stdio::null())
        .output()
        .await
        .map_err(|e|runtime_error(format!("Cannot run {program}: {e}. Install matching PostgreSQL client tools (pg_dump and pg_restore) in --postgres-bin.")))?;
    if result.status.success() {
        Ok(())
    } else {
        Err(runtime_error(String::from_utf8_lossy(&result.stderr)))
    }
}

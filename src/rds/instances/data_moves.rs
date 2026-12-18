//! Move complete PostgreSQL databases between native data groups.
use super::*;

pub(super) async fn transfer(
    runtime: &Databases,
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
        "SELECT COALESCE(json_agg(json_build_object('name',d.datname,'owner',pg_get_userbyid(d.datdba),'limit',d.datconnlimit,'encoding',pg_encoding_to_char(d.encoding),'collate',d.datcollate,'ctype',d.datctype,'provider',d.datlocprovider,'template',d.datistemplate,'allow',d.datallowconn)), '[]'::json) FROM pg_database d JOIN pg_tablespace t ON t.oid=d.dattablespace WHERE t.spcname={}", quote(name)
    )).await?;
    let databases: Vec<Value> = serde_json::from_str(rows.trim())?;
    if databases.is_empty() {
        return Ok(());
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
            return Err(invalid(format!(
                "Target database {db_name} already exists or its owner {owner} is missing"
            )));
        }
    }
    let staging = source_data
        .parent()
        .unwrap()
        .join(format!("data-move-{}", uuid::Uuid::new_v4()));
    private_directory(&staging).map_err(runtime_error)?;
    let mut guarded = Vec::new();
    let mut created = Vec::new();
    let mut removing = false;
    let result: Result<(), Error> = async {
        for database in &databases {
            let db_name = required(database, "name")?;
            runtime.sql(&source_data, source_port, &format!("ALTER DATABASE {} CONNECTION LIMIT 0", identifier(db_name))).await?;
            guarded.push(database);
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
                quote(required(database,"collate")?), quote(required(database,"ctype")?), identifier(name)
            )).await?;
            created.push(database);
            let mut restore = runtime.command("pg_restore");
            restore.current_dir(&target_data)
                .args(["--host=/proc/self/cwd", "--username=rdsadmin", "--exit-on-error", "--single-transaction"])
                .env("PGPORT", target_port.to_string()).env("PGCONNECT_TIMEOUT", "2")
                // Quote the database name inside libpq conninfo.
                .arg("--dbname").arg(format!("host=/proc/self/cwd port={target_port} user=rdsadmin dbname='{}'", db_name.replace('\\', "\\\\").replace('\'', "\\'")))
                .arg(&archive);
            run(&mut restore).await?;
        }
        // From this point every source has a complete destination copy. Never
        // delete destination databases on a partial source-removal failure.
        removing = true;
        for database in &databases {
            runtime.sql(&source_data, source_port, &format!("DROP DATABASE {}", identifier(required(database,"name")?))).await?;
        }
        Ok(())
    }.await;
    let mut cleanup_error = None;
    for database in &guarded {
        let db_name = required(database, "name")?;
        // A successfully removed database no longer needs its limit restored.
        let statement = format!(
            "SELECT format('ALTER DATABASE %I CONNECTION LIMIT %s', datname, {}) FROM pg_database WHERE datname={}\n\\gexec",
            database["limit"],
            quote(db_name)
        );
        if let Err(error) = runtime.sql(&source_data, source_port, &statement).await {
            cleanup_error = Some(error);
        }
    }
    for database in &created {
        let db_name = required(database, "name")?;
        let statement = if removing {
            format!(
                "ALTER DATABASE {} CONNECTION LIMIT {}",
                identifier(db_name),
                database["limit"]
            )
        } else {
            format!("DROP DATABASE {}", identifier(db_name))
        };
        if let Err(error) = runtime.sql(&target_data, target_port, &statement).await {
            cleanup_error = Some(error);
        }
    }
    if let Err(error) = fs::remove_dir_all(&staging) {
        cleanup_error = Some(runtime_error(error));
    }
    match (result, cleanup_error) {
        (Err(mut error), Some(cleanup)) => {
            error.message.push_str(&format!(
                "; migration cleanup also failed: {}",
                cleanup.message
            ));
            Err(error)
        }
        (Err(error), None) | (Ok(()), Some(error)) => Err(error),
        (Ok(()), None) => Ok(()),
    }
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

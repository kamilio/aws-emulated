//! Independent MySQL readers use native GTID replication.
use super::*;

pub(in crate::rds::instances) async fn start(
    runtime: &Databases,
    live: &mut HashMap<String, Child>,
    cluster: &Value,
    reader: &Value,
) -> Result<u16, Error> {
    let address = if runtime.bind.is_unspecified() {
        if runtime.bind.is_ipv6() {
            "::1".to_owned()
        } else {
            "127.0.0.1".to_owned()
        }
    } else {
        runtime.bind.to_string()
    };
    let directory = runtime.directory(reader)?;
    if !directory.join("mysql-data").exists() && !read_replicas::is_replica(cluster) {
        let source = runtime.directory(cluster)?;
        let secret_path = source.join("mysql-replication-password");
        if !secret_path.exists() {
            private_write(
                &secret_path,
                uuid::Uuid::new_v4().simple().to_string().as_bytes(),
            )?;
        }
        let secret = fs::read_to_string(&secret_path).map_err(runtime_error)?;
        sql(runtime,&source,&format!("CREATE USER IF NOT EXISTS 'aws_emulated_replica'@{host} IDENTIFIED BY {} REQUIRE SSL; GRANT REPLICATION SLAVE ON *.* TO 'aws_emulated_replica'@{host}; ALTER USER 'aws_emulated_replica'@{host} IDENTIFIED BY {}",literal(&secret),literal(&secret),host=literal(&address))).await?;
    }
    if !directory.join("mysql-data").exists() {
        let snapshot = directory.join("seed");
        backups::capture(runtime, cluster, &snapshot).await?;
        backups::restore(runtime, reader, &snapshot.join("backup")).await?;
        fs::remove_dir_all(snapshot).map_err(runtime_error)?;
    }
    runtime.start_native(live, reader).await?;
    let source = runtime.directory(cluster)?;
    let secret =
        fs::read_to_string(source.join("mysql-replication-password")).map_err(runtime_error)?;

    // A read-only intermediate already has the replication account from the clone.
    // Keep its local connection settings available when it becomes a source.
    let local = directory.join("mysql-replication-password");
    if read_replicas::is_replica(reader) && !local.exists() {
        private_write(&local, secret.as_bytes())?;
    }
    if sql(runtime,&directory,"SELECT count(*) FROM performance_schema.replication_connection_configuration").await?.trim()!="0" {
        sql(runtime,&directory,"STOP REPLICA").await?;
    }
    sql(runtime,&directory,&format!("CHANGE REPLICATION SOURCE TO SOURCE_HOST={}, SOURCE_PORT={}, SOURCE_USER='aws_emulated_replica', SOURCE_PASSWORD={}, SOURCE_AUTO_POSITION=1, SOURCE_SSL=1, SOURCE_SSL_CA={}, SOURCE_SSL_VERIFY_SERVER_CERT=1, SOURCE_CONNECT_RETRY=1; SET GLOBAL super_read_only=ON; START REPLICA;",
        literal(&address),native_port(cluster)?,literal(&secret),literal(&runtime.root.join("ca.crt").to_string_lossy()))).await?;
    catch_up(runtime, cluster, reader).await?;
    Ok(native_port(reader)? as u16)
}

pub(in crate::rds::instances) async fn catch_up(
    runtime: &Databases,
    cluster: &Value,
    reader: &Value,
) -> Result<(), Error> {
    let directory = runtime.directory(reader)?;
    if !directory.join("mysql.pid").exists() {
        return Ok(());
    }
    let gtid = sql(
        runtime,
        &runtime.directory(cluster)?,
        "SELECT @@GLOBAL.gtid_executed",
    )
    .await?;
    if sql(
        runtime,
        &directory,
        &format!(
            "SELECT WAIT_FOR_EXECUTED_GTID_SET({},10)",
            literal(gtid.trim())
        ),
    )
    .await?
    .trim()
        != "0"
    {
        return Err(runtime_error("MySQL replica replay timed out"));
    }
    Ok(())
}

pub(in crate::rds::instances) async fn promote(
    runtime: &Databases,
    store: &Store,
    ctx: &Context,
    live: &mut HashMap<String, Child>,
    doc: &Value,
    wait: bool,
) -> Result<(), Error> {
    // RESET REPLICA is durable. A replayed catalog commit must not reconnect a
    // promoted database or discard writes made after its native promotion.
    if runtime
        .admin_sql(
            doc,
            "SELECT count(*) FROM performance_schema.replication_connection_configuration",
        )
        .await?
        .trim()
        != "0"
    {
        runtime.admin_sql(doc, "START REPLICA").await?;
        let source = {
            let db = store.lock()?;
            load(
                &db,
                ctx,
                "db",
                required(doc, "ReadReplicaSourceDBInstanceIdentifier")?,
            )
        };
        if let Ok(source) = source {
            if source["Local"]["Id"] == doc["Local"]["StandbySource"]
                && live
                    .get_mut(required(&source["Local"], "Id")?)
                    .is_some_and(|child| child.try_wait().is_ok_and(|exit| exit.is_none()))
            {
                if wait {
                    catch_up(runtime, &source, doc).await?;
                } else {
                    let gtid = runtime
                        .admin_sql(&source, "SELECT @@GLOBAL.gtid_executed")
                        .await?;
                    if runtime
                        .admin_sql(
                            doc,
                            &format!(
                                "SELECT GTID_SUBSET({},@@GLOBAL.gtid_executed)",
                                literal(gtid.trim())
                            ),
                        )
                        .await?
                        .trim()
                        != "1"
                    {
                        return Err(Error::new(
                            "InvalidDBInstanceState",
                            "Read replica promotion is waiting for GTID replay",
                        ));
                    }
                }
            }
        }
        runtime
            .admin_sql(doc, "STOP REPLICA; RESET REPLICA ALL")
            .await?;
    }
    runtime
        .admin_sql(
            doc,
            "SET GLOBAL super_read_only=OFF; SET GLOBAL read_only=OFF",
        )
        .await?;
    Ok(())
}

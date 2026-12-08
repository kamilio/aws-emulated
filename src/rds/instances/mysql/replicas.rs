//! Aurora readers use separate MySQL instances and native GTID replication.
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
    if !directory.join("mysql-data").exists() {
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
        let snapshot = directory.join("seed");
        backups::capture(runtime, cluster, &snapshot).await?;
        backups::restore(runtime, reader, &snapshot.join("backup")).await?;
        fs::remove_dir_all(snapshot).map_err(runtime_error)?;
    }
    runtime.start_native(live, reader).await?;
    let source = runtime.directory(cluster)?;
    let secret =
        fs::read_to_string(source.join("mysql-replication-password")).map_err(runtime_error)?;

    sql(runtime,&directory,&format!("STOP REPLICA; CHANGE REPLICATION SOURCE TO SOURCE_HOST={}, SOURCE_PORT={}, SOURCE_USER='aws_emulated_replica', SOURCE_PASSWORD={}, SOURCE_AUTO_POSITION=1, SOURCE_SSL=1, SOURCE_SSL_CA={}, SOURCE_SSL_VERIFY_SERVER_CERT=1, SOURCE_CONNECT_RETRY=1; SET GLOBAL super_read_only=ON; START REPLICA;",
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

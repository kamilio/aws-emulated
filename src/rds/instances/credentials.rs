//! Durable password rotation: persist an encrypted pending version before changing PostgreSQL.
use super::*;

impl Databases {
    // The caller owns the instance-operation lock throughout both durable stages.
    pub(super) async fn rotate_credentials(
        &self,
        store: &Store,
        ctx: &Context,
        document: &mut Value,
    ) -> Result<(), Error> {
        let arn = required(&document["MasterUserSecret"], "SecretArn")?.to_owned();
        let username = required(document, "MasterUsername")?.to_owned();
        let (id, password) = {
            let mut db = store.lock()?;
            let tx = db.transaction()?;
            let result = crate::secretsmanager::prepare_rds_rotation(
                &tx,
                ctx,
                &arn,
                document,
                document["Local"]["PendingSecretVersion"].as_str(),
                None,
            )?;
            document["Local"]["PendingSecretVersion"] = json!(result.0);
            document["MasterUserSecret"]["SecretStatus"] = json!("rotating");
            save(
                &tx,
                ctx,
                if document.get("DBClusterArn").is_some() {
                    "cluster"
                } else {
                    "db"
                },
                required(
                    document,
                    if document.get("DBClusterArn").is_some() {
                        "DBClusterIdentifier"
                    } else {
                        "DBInstanceIdentifier"
                    },
                )?,
                document,
            )?;
            tx.commit()?;
            result
        };
        self.sql(
            &self.directory(document)?.join("pgdata"),
            native_port(document)?,
            &format!(
                "ALTER ROLE {} PASSWORD {};",
                identifier(&username),
                quote(&password)
            ),
        )
        .await?;
        readers::catch_up(self, document).await?;
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        if document["Local"]["DisableManagedSecret"] == true {
            delete_managed_secret(&tx, ctx, document)?;
            document
                .as_object_mut()
                .expect("instance")
                .remove("MasterUserSecret");
            document["Local"]
                .as_object_mut()
                .expect("local instance")
                .remove("DisableManagedSecret");
        } else {
            crate::secretsmanager::finish_rds_rotation(&tx, ctx, &arn, &id)?;
            document["MasterUserSecret"]["SecretStatus"] = json!("active");
        }
        document["Local"]
            .as_object_mut()
            .ok_or_else(|| runtime_error("Invalid local database state"))?
            .remove("PendingSecretVersion");
        save(
            &tx,
            ctx,
            if document.get("DBClusterArn").is_some() {
                "cluster"
            } else {
                "db"
            },
            required(
                document,
                if document.get("DBClusterArn").is_some() {
                    "DBClusterIdentifier"
                } else {
                    "DBInstanceIdentifier"
                },
            )?,
            document,
        )?;
        tx.commit()?;
        Ok(())
    }

    pub(super) async fn change_credential_management(
        &self,
        store: &Store,
        ctx: &Context,
        document: &mut Value,
        enabled: bool,
        password: Option<&str>,
        key_id: Option<&str>,
    ) -> Result<(), Error> {
        {
            let mut db = store.lock()?;
            let tx = db.transaction()?;
            let pending = if enabled {
                let (secret, id) =
                    crate::secretsmanager::prepare_rds_management(&tx, ctx, document, key_id)?;
                document["MasterUserSecret"] = secret;
                id
            } else {
                let (id, _) = crate::secretsmanager::prepare_rds_rotation(
                    &tx,
                    ctx,
                    required(&document["MasterUserSecret"], "SecretArn")?,
                    document,
                    None,
                    password,
                )?;
                document["Local"]["DisableManagedSecret"] = json!(true);
                id
            };
            document["Local"]["PendingSecretVersion"] = json!(pending);
            document["MasterUserSecret"]["SecretStatus"] = json!("rotating");
            save(
                &tx,
                ctx,
                if document.get("DBClusterArn").is_some() {
                    "cluster"
                } else {
                    "db"
                },
                required(
                    document,
                    if document.get("DBClusterArn").is_some() {
                        "DBClusterIdentifier"
                    } else {
                        "DBInstanceIdentifier"
                    },
                )?,
                document,
            )?;
            tx.commit()?;
        }
        self.rotate_credentials(store, ctx, document).await
    }

    /// Retry interrupted rotations and rotate available databases at their persisted deadline.
    pub async fn rotate_due_credentials(&self, store: &Store) -> Result<(), Error> {
        let _live = self.children.lock().await;
        let rows = {
            let db = store.lock()?;
            let mut query = db.prepare("SELECT r.account,r.region,r.document FROM rds_resources r JOIN secrets s ON s.arn=json_extract(r.document,'$.MasterUserSecret.SecretArn') AND s.account=r.account AND s.region=r.region WHERE r.kind IN ('db','cluster') AND json_extract(r.document,'$.Local.SecretToken') IS NULL AND COALESCE(json_extract(r.document,'$.DBInstanceStatus'),json_extract(r.document,'$.Status'))='available' AND (json_extract(r.document,'$.Local.PendingSecretVersion') IS NOT NULL OR json_extract(s.document,'$.NextRotationDate')<=?1)")?;
            query
                .query_map([chrono::Utc::now().timestamp() as f64], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                    ))
                })?
                .collect::<Result<Vec<_>, _>>()?
        };
        let mut failure = None;
        for (account, region, document) in rows {
            let ctx = Context {
                account,
                region,
                endpoint: String::new(),
                identity: None,
                access_key: String::new(),
            };
            let mut document: Value = serde_json::from_str(&document)?;
            if let Err(error) = self.rotate_credentials(store, &ctx, &mut document).await {
                tracing::warn!(instance = %document["DBInstanceIdentifier"], %error, "RDS credential rotation will retry");
                if failure.is_none() {
                    failure = Some(error);
                }
            }
        }
        failure.map_or(Ok(()), Err)
    }
}

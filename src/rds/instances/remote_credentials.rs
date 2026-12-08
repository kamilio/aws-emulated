//! RDS owns the lifecycle; Secrets Manager owns encrypted versions and KMS access.
use super::*;
use crate::discovery::Discovery;

pub(super) fn selected(db: &Connection, discovery: Option<&Discovery>) -> Result<bool, Error> {
    Ok(discovery.is_some()
        && !db.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='secrets')",
            [],
            |r| r.get::<_, bool>(0),
        )?)
}
fn services(discovery: Option<&Discovery>) -> Result<&Discovery, Error> {
    discovery.ok_or_else(|| {
        Error::new(
            "ServiceDisabled",
            "RDS-managed credentials require Secrets Manager discovery",
        )
    })
}
async fn call(
    ctx: &Context,
    action: &str,
    input: &Value,
    discovery: Option<&Discovery>,
) -> Result<Value, Error> {
    let result = services(discovery)?
        .json(
            ctx,
            "secretsmanager",
            &format!("AwsEmulatedSecretsManager.{action}"),
            input,
        )
        .await?;
    if result["Token"] != input["Token"]
        || (action == "ReleaseRdsSecret" && result["Released"] != true)
        || (action != "ReleaseRdsSecret" && result["VersionId"] != input["VersionId"])
    {
        return Err(Error::internal(
            "Incorrect Secrets Manager credential acknowledgement",
        ));
    }
    Ok(result)
}
pub(super) async fn acquire(
    ctx: &Context,
    document: &mut Value,
    key: Option<&str>,
    discovery: Option<&Discovery>,
) -> Result<String, Error> {
    let cluster = document.get("DBClusterArn").is_some();
    let mut request = json!({"Token":document["Local"]["SecretToken"],"VersionId":document["Local"]["PendingSecretVersion"],"Owner":document[if cluster { "DBClusterArn" } else { "DBInstanceArn" }],"ResourceId":document[if cluster { "DbClusterResourceId" } else { "DbiResourceId" }],"Username":document["MasterUsername"]});
    request["Connection"] = super::super::secret_connection(document);
    if let Some(key) = key {
        request["KmsKeyId"] = json!(key);
    }
    let result = call(ctx, "AcquireRdsSecret", &request, discovery).await?;
    let secret = &result["MasterUserSecret"];
    required(secret, "SecretArn")?;
    required(secret, "KmsKeyId")?;
    document["MasterUserSecret"] = secret.clone();
    Ok(required(&result, "Password")?.into())
}
fn request(document: &Value) -> Value {
    json!({"Token":document["Local"]["SecretToken"],"VersionId":document["Local"]["PendingSecretVersion"]})
}
fn clear(document: &mut Value, fields: &[&str]) {
    let local = document["Local"].as_object_mut().expect("local database");
    for field in fields {
        local.remove(*field);
    }
}

impl Databases {
    pub(super) async fn rotate_remote_credentials(
        &self,
        store: &Store,
        ctx: &Context,
        document: &mut Value,
        discovery: Option<&Discovery>,
    ) -> Result<(), Error> {
        if document["Local"]["DisableManagedSecret"] == true {
            let path = self.directory(document)?.join("unmanaged-password.sql");
            let sql = fs::read_to_string(&path).map_err(runtime_error)?;
            self.sql(
                &self.directory(document)?.join("pgdata"),
                native_port(document)?,
                &sql,
            )
            .await?;
            readers::catch_up(self, document).await?;
            call(
                ctx,
                "ReleaseRdsSecret",
                &json!({"Token":document["Local"]["SecretToken"]}),
                discovery,
            )
            .await?;
            clear(
                document,
                &[
                    "SecretToken",
                    "PendingSecretVersion",
                    "NextSecretRotation",
                    "DisableManagedSecret",
                ],
            );
            document
                .as_object_mut()
                .expect("database")
                .remove("MasterUserSecret");
            save_database(store, ctx, document)?;
            fs::remove_file(path).map_err(runtime_error)?;
            return Ok(());
        }
        if document["Local"].get("PendingSecretVersion").is_none() {
            document["Local"]["PendingSecretVersion"] = json!(uuid::Uuid::new_v4().to_string());
            document["MasterUserSecret"]["SecretStatus"] = json!("rotating");
            save_database(store, ctx, document)?;
        }
        let mut request = request(document);
        request["Connection"] = super::super::secret_connection(document);
        let result = call(ctx, "PrepareRdsRotation", &request, discovery).await?;
        let password = required(&result, "Password")?;
        self.sql(
            &self.directory(document)?.join("pgdata"),
            native_port(document)?,
            &format!(
                "ALTER ROLE {} PASSWORD {};",
                identifier(required(document, "MasterUsername")?),
                quote(password)
            ),
        )
        .await?;
        readers::catch_up(self, document).await?;
        let result = call(ctx, "FinishRdsRotation", &request, discovery).await?;
        let next = result["NextRotationDate"]
            .as_f64()
            .ok_or_else(|| Error::internal("Missing RDS rotation deadline"))?;
        document["Local"]["NextSecretRotation"] = json!(next);
        clear(document, &["PendingSecretVersion"]);
        document["MasterUserSecret"]["SecretStatus"] = json!("active");
        let status = if document.get("DBClusterArn").is_some() {
            "Status"
        } else {
            "DBInstanceStatus"
        };
        if document[status] == "creating" {
            document[status] = json!("available");
        }
        save_database(store, ctx, document)
    }

    pub(super) async fn change_remote_credentials(
        &self,
        store: &Store,
        ctx: &Context,
        document: &mut Value,
        enabled: bool,
        password: Option<&str>,
        key: Option<&str>,
        discovery: Option<&Discovery>,
    ) -> Result<(), Error> {
        let disabling = document["Local"]["DisableManagedSecret"] == true;
        if enabled {
            document["Local"]["SecretToken"] = json!(uuid::Uuid::new_v4().to_string());
            document["Local"]["PendingSecretVersion"] = json!(uuid::Uuid::new_v4().to_string());
            store.lock()?.execute(
                "INSERT INTO rds_credentials(token,account,region) VALUES(?1,?2,?3)",
                params![
                    required(&document["Local"], "SecretToken")?,
                    ctx.account,
                    ctx.region
                ],
            )?;
            acquire(ctx, document, key, discovery).await?;
        } else {
            // Like bootstrap.sql, this private file survives a crash until the SQL
            // change and remote release are acknowledged; it is never API metadata.
            let sql = format!(
                "ALTER ROLE {} PASSWORD {};",
                identifier(required(document, "MasterUsername")?),
                quote(password.ok_or_else(|| invalid("MasterUserPassword is required"))?)
            );
            let path = self.directory(document)?.join("unmanaged-password.sql");
            if disabling {
                if fs::read_to_string(&path).map_err(runtime_error)? != sql {
                    return Err(Error::new(
                        if document.get("DBClusterArn").is_some() {
                            "InvalidDBClusterStateFault"
                        } else {
                            "InvalidDBInstanceState"
                        },
                        "A different password-management change is still in progress",
                    ));
                }
            } else {
                private_write(&path, sql.as_bytes())?;
            }
            document["Local"]["DisableManagedSecret"] = json!(true);
        }
        document["MasterUserSecret"]["SecretStatus"] = json!("rotating");
        if let Err(error) = save_database(store, ctx, document) {
            if !enabled && !disabling {
                let _ = fs::remove_file(self.directory(document)?.join("unmanaged-password.sql"));
            }
            return Err(error);
        }
        self.rotate_remote_credentials(store, ctx, document, discovery)
            .await
    }

    /// Reconcile remote rotations, interrupted creation and releases. No plaintext
    /// credential is stored in RDS's database or its ownership journal.
    pub async fn reconcile_credentials(
        &self,
        store: &Store,
        discovery: Option<&Discovery>,
    ) -> Result<(), Error> {
        let rows = {
            let db = store.lock()?;
            let mut query=db.prepare("SELECT account,region,document FROM rds_resources WHERE kind IN ('db','cluster') AND json_extract(document,'$.Local.SecretToken') IS NOT NULL AND COALESCE(json_extract(document,'$.DBInstanceStatus'),json_extract(document,'$.Status')) IN ('available','creating','failed') AND (json_extract(document,'$.Local.PendingSecretVersion') IS NOT NULL OR json_extract(document,'$.Local.DisableManagedSecret')=1 OR json_extract(document,'$.Local.NextSecretRotation')<=?1)")?;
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
        for (account, region, raw) in rows {
            let ctx = Context {
                account,
                region,
                endpoint: String::new(),
                identity: None,
                access_key: String::new(),
            };
            // Yield the runtime lock between instances so an unavailable owner
            // cannot queue one network timeout per database ahead of user actions.
            let mut live = self.children.lock().await;
            let original: Value = serde_json::from_str(&raw)?;
            let cluster = original.get("DBClusterArn").is_some();
            let status = if cluster {
                "Status"
            } else {
                "DBInstanceStatus"
            };
            let mut document = match load(
                &*store.lock()?,
                &ctx,
                if cluster { "cluster" } else { "db" },
                required(
                    &original,
                    if cluster {
                        "DBClusterIdentifier"
                    } else {
                        "DBInstanceIdentifier"
                    },
                )?,
            ) {
                Ok(document) => document,
                Err(error) if error.status == StatusCode::NOT_FOUND => continue,
                Err(error) => return Err(error),
            };
            if document["Local"]["Id"] != original["Local"]["Id"]
                || document["Local"].get("SecretToken").is_none()
                || !matches!(
                    text(&document, status),
                    Some("available" | "creating" | "failed")
                )
                || (document["Local"].get("PendingSecretVersion").is_none()
                    && document["Local"]["DisableManagedSecret"] != true
                    && document["Local"]["NextSecretRotation"]
                        .as_f64()
                        .is_none_or(|next| next > chrono::Utc::now().timestamp() as f64))
            {
                continue;
            }
            let result = async {
                if document["Local"]["Initialized"] != true {
                    if document["Local"].get("RestoreSnapshotId").is_none() {
                        let result =
                            call(&ctx, "ReadRdsSecret", &request(&document), discovery).await?;
                        let sql = native_bootstrap(
                            required(&document, "MasterUsername")?,
                            text(&document, if cluster { "DatabaseName" } else { "DBName" })
                                .unwrap_or("postgres"),
                            required(&result, "Password")?,
                        );
                        let directory = self.directory(&document)?;
                        private_directory(&directory).map_err(runtime_error)?;
                        private_write(&directory.join("bootstrap.sql"), sql.as_bytes())?;
                    }
                    document[status] = json!("creating");
                    if cluster {
                        clusters::finish(self, store, &ctx, &mut live, &mut document).await?;
                    } else {
                        self.complete_creation(store, &ctx, &mut live, &mut document)
                            .await?;
                    }
                }
                self.rotate_remote_credentials(store, &ctx, &mut document, discovery)
                    .await
            }
            .await;
            if let Err(error) = result {
                if failure.is_none() {
                    failure = Some(error);
                }
            }
        }
        let _operation = self.children.lock().await;
        let pending = {
            let db = store.lock()?;
            let mut query=db.prepare("SELECT token,account,region FROM rds_credentials c WHERE NOT EXISTS(SELECT 1 FROM rds_resources r WHERE r.account=c.account AND r.region=c.region AND r.kind IN ('db','cluster') AND json_extract(r.document,'$.Local.SecretToken')=c.token)")?;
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
        for (token, account, region) in pending {
            let ctx = Context {
                account,
                region,
                endpoint: String::new(),
                identity: None,
                access_key: String::new(),
            };
            match call(&ctx, "ReleaseRdsSecret", &json!({"Token":token}), discovery).await {
                Ok(_) => {
                    store
                        .lock()?
                        .execute("DELETE FROM rds_credentials WHERE token=?1", [token])?;
                }
                Err(error) => {
                    if failure.is_none() {
                        failure = Some(error);
                    }
                    break;
                }
            }
        }
        failure.map_or(Ok(()), Err)
    }
}

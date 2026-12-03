//! IAM owns the role; ElastiCache retains a durable reference until cache deletion.
use super::*;
use crate::discovery::Discovery;

pub(super) fn selected(db: &Connection, services: Option<&Discovery>) -> Result<bool, Error> {
    if db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='iam_resources')",
        [],
        |r| r.get::<_, bool>(0),
    )? {
        return Ok(false);
    }
    let Some(services) = services else {
        return Ok(false);
    };
    match services.endpoint("iam") {
        Ok(_) => Ok(true),
        Err(error) if error.code == "ServiceDisabled" => Ok(false),
        Err(error) => Err(error),
    }
}
pub(super) fn prepare(db: &Connection, ctx: &Context, document: &mut Value) -> Result<(), Error> {
    let token = uuid::Uuid::new_v4().to_string();
    db.execute(
        "INSERT INTO elasticache_roles(token,account,region) VALUES(?1,?2,?3)",
        params![token, ctx.account, ctx.region],
    )?;
    document["Local"]["ServiceRoleToken"] = json!(token);
    Ok(())
}
fn discovery(services: Option<&Discovery>) -> Result<&Discovery, Error> {
    services.ok_or_else(|| {
        Error::new(
            "ServiceDisabled",
            "ElastiCache service-linked role requires IAM discovery",
        )
    })
}
pub(super) async fn acquire(
    ctx: &Context,
    document: &mut Value,
    services: Option<&Discovery>,
) -> Result<(), Error> {
    let token = required(&document["Local"], "ServiceRoleToken")?;
    let owner = required(document, "ARN")?;
    let result = discovery(services)?
        .json(
            ctx,
            "iam",
            "AwsEmulatedIam.AcquireCacheServiceRole",
            &json!({"Token":token,"Owner":owner}),
        )
        .await?;
    let arn = format!(
        "arn:{}:iam::{}:role/aws-service-role/elasticache.amazonaws.com/AWSServiceRoleForElastiCache",
        ctx.partition(),
        ctx.account
    );
    if result["Token"] != token
        || result["Owner"] != owner
        || result["RoleArn"] != arn
        || result["RoleId"].as_str().is_none_or(str::is_empty)
    {
        return Err(Error::internal("Incorrect IAM role acknowledgement"));
    }
    document["Local"]["ServiceRoleArn"] = json!(arn);
    document["Local"]["ServiceRoleId"] = result["RoleId"].clone();
    Ok(())
}

impl Caches {
    /// Attach previously role-less caches when IAM is introduced, and release
    /// references from failed creation or deletion. Existing local IAM stays local.
    pub async fn reconcile_roles(
        &self,
        store: &Store,
        services: Option<&Discovery>,
    ) -> Result<(), Error> {
        let rows = {
            let db = store.lock()?;
            let adopt = selected(&db, services)?;
            let mut query = db.prepare("SELECT kind,name,document FROM elasticache_resources WHERE kind IN ('cluster','replicationgroup') AND (kind='replicationgroup' OR json_extract(document,'$.ReplicationGroupId') IS NULL) AND json_extract(document,'$.Local.ServiceRoleId') IS NULL AND (?1 OR json_extract(document,'$.Local.ServiceRoleToken') IS NOT NULL) AND coalesce(json_extract(document,'$.Status'),json_extract(document,'$.CacheClusterStatus'))!='deleting'")?;
            query
                .query_map([adopt], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                    ))
                })?
                .collect::<Result<Vec<_>, _>>()?
        };
        let mut failure = None;
        for (kind, name, raw) in rows {
            let _operation = self.children.lock().await;
            let previous: Value = serde_json::from_str(&raw)?;
            let ctx = runtime::context(&previous)?;
            let result = async {
                let mut document = {
                    let mut db = store.lock()?;
                    let tx = db.transaction()?;
                    let mut current = match load(&tx, &ctx, &kind, &name) {
                        Ok(value) => value,
                        Err(error) if error.status == StatusCode::NOT_FOUND => return Ok(()),
                        Err(error) => return Err(error),
                    };
                    if current["Local"]["Id"] != previous["Local"]["Id"]
                        || current["ReplicationGroupCreateTime"]
                            != previous["ReplicationGroupCreateTime"]
                        || current["Local"].get("ServiceRoleId").is_some()
                        || current["Status"] == "deleting"
                        || current["CacheClusterStatus"] == "deleting"
                    {
                        return Ok(());
                    }
                    if current["Local"].get("ServiceRoleToken").is_none() {
                        prepare(&tx, &ctx, &mut current)?;
                        save(&tx, &ctx, &kind, &name, &current)?;
                        if kind == "replicationgroup" {
                            for member in replication::cluster_names(&current)? {
                                let mut node = load(&tx, &ctx, "cluster", &member)?;
                                node["Local"]["ServiceRoleToken"] =
                                    current["Local"]["ServiceRoleToken"].clone();
                                save(&tx, &ctx, "cluster", &member, &node)?;
                            }
                        }
                    }
                    tx.commit()?;
                    current
                };
                acquire(&ctx, &mut document, services).await?;
                save(&*store.lock()?, &ctx, &kind, &name, &document)
            }
            .await;
            if let Err(error) = result {
                // An account's role collision must not starve unrelated owners.
                let account_error = error.code == "InvalidInput";
                failure = Some(error);
                if !account_error {
                    break;
                }
            }
        }
        let _operation = self.children.lock().await;
        let pending = {
            let db = store.lock()?;
            let mut query=db.prepare("SELECT token,account,region FROM elasticache_roles o WHERE NOT EXISTS(SELECT 1 FROM elasticache_resources r WHERE r.account=o.account AND r.region=o.region AND r.kind IN ('cluster','replicationgroup') AND json_extract(r.document,'$.Local.ServiceRoleToken')=o.token)")?;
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
            let result = async {
                let result = discovery(services)?
                    .json(
                        &ctx,
                        "iam",
                        "AwsEmulatedIam.ReleaseCacheServiceRole",
                        &json!({"Token":token}),
                    )
                    .await?;
                if result["Token"] != token || result["Released"] != true {
                    return Err(Error::internal(
                        "Incorrect IAM role release acknowledgement",
                    ));
                }
                store
                    .lock()?
                    .execute("DELETE FROM elasticache_roles WHERE token=?1", [token])?;
                Ok(())
            }
            .await;
            if let Err(error) = result {
                if failure.is_none() {
                    failure = Some(error);
                }
                break;
            }
        }
        failure.map_or(Ok(()), Err)
    }
}

//! IAM owns the role; RDS retains a durable reference until database deletion.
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
        "INSERT INTO rds_roles(token,account,region) VALUES(?1,?2,?3)",
        params![token, ctx.account, ctx.region],
    )?;
    document["Local"]["ServiceRoleToken"] = json!(token);
    Ok(())
}
fn discovery(services: Option<&Discovery>) -> Result<&Discovery, Error> {
    services.ok_or_else(|| {
        Error::new(
            "ServiceDisabled",
            "RDS service-linked role requires IAM discovery",
        )
    })
}
pub(super) async fn acquire(
    ctx: &Context,
    document: &mut Value,
    services: Option<&Discovery>,
) -> Result<(), Error> {
    let token = required(&document["Local"], "ServiceRoleToken")?;
    let owner = required(document, if document.get("DBClusterArn").is_some() {"DBClusterArn"} else {"DBInstanceArn"})?;
    let result = discovery(services)?
        .json(
            ctx,
            "iam",
            "AwsEmulatedIam.AcquireRdsServiceRole",
            &json!({"Token":token,"Owner":owner}),
        )
        .await?;
    let arn = format!(
        "arn:{}:iam::{}:role/aws-service-role/rds.amazonaws.com/AWSServiceRoleForRDS",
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

impl Databases {
    /// Attach previously role-less databases when IAM is introduced, and release
    /// references from failed creation or deletion. Existing local IAM stays local.
    pub async fn reconcile_roles(
        &self,
        store: &Store,
        services: Option<&Discovery>,
    ) -> Result<(), Error> {
        let rows = {
            let db = store.lock()?;
            let adopt = selected(&db, services)?;
            let mut query = db.prepare("SELECT account,region,document FROM rds_resources WHERE kind IN ('db','cluster') AND (kind='cluster' OR json_extract(document,'$.DBClusterIdentifier') IS NULL) AND json_extract(document,'$.Local.ServiceRoleId') IS NULL AND (?1 OR json_extract(document,'$.Local.ServiceRoleToken') IS NOT NULL) AND COALESCE(json_extract(document,'$.DBInstanceStatus'),json_extract(document,'$.Status'))!='deleting'")?;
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
        for (account, region, raw) in rows {
            let _operation = self.children.lock().await;
            let ctx = Context {
                account,
                region,
                endpoint: String::new(),
                identity: None,
                access_key: String::new(),
            };
            let previous: Value = serde_json::from_str(&raw)?;
            let cluster = previous.get("DBClusterIdentifier").is_some();
            let kind = if cluster {"cluster"} else {"db"};
            let name_key = if cluster {"DBClusterIdentifier"} else {"DBInstanceIdentifier"};
            let result = async {
                let mut document = {
                    let mut db = store.lock()?;
                    let tx = db.transaction()?;
                    let mut current = match load(
                        &tx,
                        &ctx,
                        kind,
                        required(&previous, name_key)?,
                    ) {
                        Ok(value) => value,
                        Err(error) if error.status == StatusCode::NOT_FOUND => return Ok(()),
                        Err(error) => return Err(error),
                    };
                    if current["Local"]["Id"] != previous["Local"]["Id"]
                        || current["Local"].get("ServiceRoleId").is_some()
                        || current[if cluster {"Status"} else {"DBInstanceStatus"}] == "deleting"
                    {
                        return Ok(());
                    }
                    if current["Local"].get("ServiceRoleToken").is_none() {
                        prepare(&tx, &ctx, &mut current)?;
                        save(
                            &tx,
                            &ctx,
                            kind,
                            required(&current, name_key)?,
                            &current,
                        )?;
                    }
                    tx.commit()?;
                    current
                };
                acquire(&ctx, &mut document, services).await?;
                save(&*store.lock()?, &ctx, kind, required(&document, name_key)?, &document)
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
            let mut query=db.prepare("SELECT token,account,region FROM rds_roles o WHERE NOT EXISTS(SELECT 1 FROM rds_resources r WHERE r.account=o.account AND r.region=o.region AND r.kind IN ('db','cluster') AND json_extract(r.document,'$.Local.ServiceRoleToken')=o.token)")?;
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
                        "AwsEmulatedIam.ReleaseRdsServiceRole",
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
                    .execute("DELETE FROM rds_roles WHERE token=?1", [token])?;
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

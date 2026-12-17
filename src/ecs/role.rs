//! ECS reuses cluster ARNs, so role ownership belongs to a private lifetime token.
use super::*;
use crate::discovery::Discovery;

fn selected(db: &Connection, services: Option<&Discovery>) -> Result<bool, Error> {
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
fn discovery(services: Option<&Discovery>) -> Result<&Discovery, Error> {
    services.ok_or_else(|| {
        Error::new(
            "ServiceDisabled",
            "ECS role ownership requires IAM discovery",
        )
    })
}
fn journal(db: &Connection, ctx: &Context, owner: &str) -> Result<String, Error> {
    let token = uuid::Uuid::new_v4().to_string();
    db.execute(
        "INSERT INTO ecs_cluster_roles(token,account,region,owner) VALUES(?1,?2,?3,?4)",
        params![token, ctx.account, ctx.region, owner],
    )?;
    Ok(token)
}
async fn acquire(
    store: &Store,
    ctx: &Context,
    token: &str,
    owner: &str,
    services: Option<&Discovery>,
) -> Result<(), Error> {
    let result = discovery(services)?
        .json(
            ctx,
            "iam",
            "AwsEmulatedIam.AcquireEcsServiceRole",
            &json!({"Token":token,"Owner":owner}),
        )
        .await?;
    let role = format!(
        "arn:{}:iam::{}:role/aws-service-role/ecs.amazonaws.com/AWSServiceRoleForECS",
        ctx.partition(),
        ctx.account
    );
    if result["Token"] != token
        || result["Owner"] != owner
        || result["RoleArn"] != role
        || result["RoleId"].as_str().is_none_or(str::is_empty)
    {
        return Err(Error::internal("Incorrect IAM role acknowledgement"));
    }
    store.lock()?.execute(
        "UPDATE ecs_cluster_roles SET role_id=?1 WHERE token=?2",
        params![result["RoleId"].as_str(), token],
    )?;
    Ok(())
}

pub(super) async fn create(
    store: &Store,
    ctx: &Context,
    input: &Value,
    services: Option<&Discovery>,
) -> Result<Value, Error> {
    if !input.is_object() {
        return Err(invalid("Expected a JSON object"));
    }
    let _guard = store.ecs_roles.lock().await;
    let name = cluster_name(input)?;
    let owner = arn(ctx, "cluster", name);
    let pending = {
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        let existing = load_cluster(&tx, ctx, name)?.filter(|v| v["status"] == "ACTIVE");
        let token: Option<String> = if existing.is_some() {
            tx.query_row(
                "SELECT role_token FROM ecs_clusters WHERE account=?1 AND region=?2 AND arn=?3",
                params![ctx.account, ctx.region, owner],
                |r| r.get(0),
            )?
        } else {
            None
        };
        let pending = if let Some(token) = token {
            let ready: bool = tx.query_row(
                "SELECT role_id IS NOT NULL FROM ecs_cluster_roles WHERE token=?1",
                [&token],
                |r| r.get(0),
            )?;
            if ready { None } else { Some(token) }
        } else if selected(&tx, services)? {
            if existing.is_none() {
                new_cluster(&tx, ctx, input)?;
            }
            let token = journal(&tx, ctx, &owner)?;
            if existing.is_some() {
                tx.execute("UPDATE ecs_clusters SET role_token=?1 WHERE account=?2 AND region=?3 AND arn=?4",params![token,ctx.account,ctx.region,owner])?;
            }
            Some(token)
        } else {
            None
        };
        tx.commit()?;
        pending
    };
    if let Some(token) = pending.as_deref() {
        acquire(store, ctx, token, &owner, services).await?;
    }
    handle_checked(
        store,
        ctx,
        "CreateCluster",
        input,
        &[],
        services.is_some(),
        None,
        None,
        pending.as_deref(),
    )
}

/// Adopt role-less clusters and release deleted or failed lifetimes. Network
/// calls never hold the database lock or stop the ordinary ECS task worker.
pub async fn reconcile(store: &Store, services: Option<&Discovery>) -> Result<(), Error> {
    let _guard = store.ecs_roles.lock().await;
    let rows = {
        let db = store.lock()?;
        let adopt = selected(&db, services)?;
        let mut query=db.prepare("SELECT c.account,c.region,c.arn,c.role_token FROM ecs_clusters c LEFT JOIN ecs_cluster_roles r ON r.token=c.role_token WHERE json_extract(c.document,'$.status')='ACTIVE' AND r.role_id IS NULL AND (?1 OR c.role_token IS NOT NULL)")?;
        query
            .query_map([adopt], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, Option<String>>(3)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?
    };
    let mut failure = None;
    for (account, region, owner, previous) in rows {
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        let result=async {
            let token={
                let mut db=store.lock()?;
                let tx=db.transaction()?;
                let current:Option<Option<String>>=tx.query_row("SELECT role_token FROM ecs_clusters WHERE account=?1 AND region=?2 AND arn=?3 AND json_extract(document,'$.status')='ACTIVE'",params![ctx.account,ctx.region,owner],|r|r.get(0)).optional()?;
                let Some(current)=current else {return Ok(())};
                if current!=previous {return Ok(())}
                let token=if let Some(token)=current {token} else {
                    let token=journal(&tx,&ctx,&owner)?;
                    tx.execute("UPDATE ecs_clusters SET role_token=?1 WHERE account=?2 AND region=?3 AND arn=?4",params![token,ctx.account,ctx.region,owner])?;
                    token
                };
                tx.commit()?;
                token
            };
            acquire(store,&ctx,&token,&owner,services).await
        }.await;
        if let Err(error) = result {
            // A reserved-name collision belongs to this account, not every
            // cluster waiting for adoption. Transport failures still end the pass.
            let account_error = error.code == "InvalidInput";
            failure = Some(error);
            if !account_error {
                break;
            }
        }
    }
    let orphans = {
        let db = store.lock()?;
        let mut query=db.prepare("SELECT token,account,region FROM ecs_cluster_roles r WHERE NOT EXISTS(SELECT 1 FROM ecs_clusters c WHERE c.role_token=r.token AND json_extract(c.document,'$.status')='ACTIVE')")?;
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
    for (token, account, region) in orphans {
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
                    "AwsEmulatedIam.ReleaseEcsServiceRole",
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
                .execute("DELETE FROM ecs_cluster_roles WHERE token=?1", [token])?;
            Ok(())
        }
        .await;
        if let Err(error) = result {
            if failure.is_none() {
                failure = Some(error)
            }
            break;
        }
    }
    failure.map_or(Ok(()), Err)
}

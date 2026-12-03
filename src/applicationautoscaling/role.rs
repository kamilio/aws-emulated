//! A scalable-target ARN identifies its lifetime across registration and deletion.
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
            "Application Auto Scaling role ownership requires IAM discovery",
        )
    })
}
fn journal(db: &Connection, ctx: &Context, owner: &str, namespace: &str) -> Result<(), Error> {
    db.execute(
        "INSERT INTO application_scaling_roles(arn,account,region,namespace) VALUES(?1,?2,?3,?4)",
        params![owner, ctx.account, ctx.region, namespace],
    )?;
    Ok(())
}
async fn acquire(
    store: &Store,
    ctx: &Context,
    owner: &str,
    namespace: &str,
    services: Option<&Discovery>,
) -> Result<(), Error> {
    let result = discovery(services)?
        .json(
            ctx,
            "iam",
            "AwsEmulatedIam.AcquireApplicationScalingServiceRole",
            &json!({"Owner":owner,"ServiceNamespace":namespace}),
        )
        .await?;
    let (principal, name) = if namespace == "kafka" {
        (kafka::PRINCIPAL, kafka::ROLE)
    } else {
        (PRINCIPAL, ROLE)
    };
    let role = format!(
        "arn:{}:iam::{}:role/aws-service-role/{principal}/{name}",
        ctx.partition(),
        ctx.account
    );
    if result["Owner"] != owner
        || result["RoleArn"] != role
        || result["RoleId"].as_str().is_none_or(str::is_empty)
    {
        return Err(Error::internal(
            "Incorrect IAM scaling role acknowledgement",
        ));
    }
    store.lock()?.execute(
        "UPDATE application_scaling_roles SET role_id=?1 WHERE arn=?2",
        params![result["RoleId"].as_str(), owner],
    )?;
    Ok(())
}
pub(super) async fn prepare(
    store: &Store,
    ctx: &Context,
    input: &Value,
    observation: Option<&Value>,
    services: Option<&Discovery>,
) -> Result<Option<(String, Option<(String, String)>)>, Error> {
    let (owner, namespace, previous, pending) = {
        let db = store.lock()?;
        let (document, _, _, previous) = registration(&db, ctx, input, observation, None)?;
        let owner = required(&document, "ScalableTargetARN")?.to_owned();
        let namespace = required(&document, "ServiceNamespace")?.to_owned();
        let role: Option<Option<String>> = db
            .query_row(
                "SELECT role_id FROM application_scaling_roles WHERE arn=?1",
                [&owner],
                |r| r.get(0),
            )
            .optional()?;
        let pending = match role {
            Some(id) => id.is_none(),
            None if selected(&db, services)? => {
                journal(&db, ctx, &owner, &namespace)?;
                true
            }
            None => return Ok(None),
        };
        (owner, namespace, previous, pending)
    };
    if pending {
        acquire(store, ctx, &owner, &namespace, services).await?;
    }
    Ok(Some((owner, previous)))
}
/// Adopt existing targets and release orphan references without changing target metadata.
pub async fn reconcile(store: &Store, services: Option<&Discovery>) -> Result<(), Error> {
    let _admission = store.application_scaling_roles.lock().await;
    let rows = {
        let db = store.lock()?;
        let adopt = selected(&db, services)?;
        let mut statement=db.prepare("SELECT t.account,t.region,t.arn,json_extract(t.document,'$.ServiceNamespace') FROM application_scaling_targets t LEFT JOIN application_scaling_roles r ON r.arn=t.arn WHERE r.role_id IS NULL AND (?1 OR r.arn IS NOT NULL)")?;
        statement
            .query_map([adopt], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?
    };
    let mut failure = None;
    for (account, region, owner, namespace) in rows {
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        let result = async {
            {
                let mut db = store.lock()?;
                let tx = db.transaction()?;
                if !tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM application_scaling_targets WHERE arn=?1)",
                    [&owner],
                    |r| r.get::<_, bool>(0),
                )? {
                    return Ok(());
                }
                if !tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM application_scaling_roles WHERE arn=?1)",
                    [&owner],
                    |r| r.get::<_, bool>(0),
                )? {
                    journal(&tx, &ctx, &owner, &namespace)?;
                }
                tx.commit()?;
            }
            acquire(store, &ctx, &owner, &namespace, services).await
        }
        .await;
        if let Err(error) = result {
            let scoped = error.code == "InvalidInput";
            failure = Some(error);
            if !scoped {
                break;
            }
        }
    }
    let rows = {
        let db = store.lock()?;
        let mut statement=db.prepare("SELECT account,region,arn FROM application_scaling_roles r WHERE NOT EXISTS(SELECT 1 FROM application_scaling_targets t WHERE t.arn=r.arn)")?;
        statement
            .query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?
    };
    for (account, region, owner) in rows {
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        let result = async {
            let reply = discovery(services)?
                .json(
                    &ctx,
                    "iam",
                    "AwsEmulatedIam.ReleaseApplicationScalingServiceRole",
                    &json!({"Owner":owner}),
                )
                .await?;
            if reply["Owner"] != owner || reply["Released"] != true {
                return Err(Error::internal(
                    "Incorrect IAM scaling role release acknowledgement",
                ));
            }
            store.lock()?.execute(
                "DELETE FROM application_scaling_roles WHERE arn=?1",
                [&owner],
            )?;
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

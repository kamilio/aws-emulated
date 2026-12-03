//! A load balancer ARN identifies one lifetime, including interrupted creation.
use super::*;
use rusqlite::OptionalExtension;

fn selected(app: &App, db: &Connection) -> Result<bool, Error> {
    if db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='iam_resources')",
        [],
        |r| r.get::<_, bool>(0),
    )? {
        return Ok(false);
    }
    let Some(services) = &app.services else {
        return Ok(false);
    };
    match services.endpoint("iam") {
        Ok(_) => Ok(true),
        Err(error) if error.code == "ServiceDisabled" => Ok(false),
        Err(error) => Err(error),
    }
}
fn discovery(app: &App) -> Result<&aws_mock::discovery::Discovery, Error> {
    app.services.as_ref().ok_or_else(|| {
        Error::new(
            "ServiceDisabled",
            "ELBv2 role ownership requires IAM discovery",
        )
    })
}

pub(super) async fn create(
    app: &App,
    ctx: &Context,
    input: &Value,
    checked: &Value,
) -> Result<Value, Error> {
    let (mut lb, private, existing) = {
        let db = app.store.lock()?;
        super::control::prepare_load_balancer(app, &db, ctx, input, checked)?
    };
    let owner = required(&lb, "LoadBalancerArn")?;
    let pending = {
        let db = app.store.lock()?;
        let previous: Option<Option<String>> = db
            .query_row(
                "SELECT role_id FROM elbv2_roles WHERE arn=?1",
                [owner],
                |r| r.get(0),
            )
            .optional()?;
        match previous {
            Some(id) => id.is_none(),
            None if selected(app, &db)? => {
                db.execute(
                    "INSERT INTO elbv2_roles(arn,account,region) VALUES(?1,?2,?3)",
                    params![owner, ctx.account, ctx.region],
                )?;
                true
            }
            None => false,
        }
    };
    if pending {
        acquire(app, ctx, owner).await?;
    }
    if !existing {
        let mut db = app.store.lock()?;
        let tx = db.transaction()?;
        #[cfg(feature = "iam")]
        if !tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM elbv2_roles WHERE arn=?1)",
            [owner],
            |r| r.get::<_, bool>(0),
        )? {
            aws_mock::iam::ensure_service_linked_role(
                &tx,
                ctx,
                "elasticloadbalancing.amazonaws.com",
                None,
            )?;
        }
        // Local EC2 may have changed while IAM admission was in flight.
        super::control::network(&tx, ctx, input, &mut lb, checked)?;
        save(&tx, ctx, "loadbalancer", &lb, &private)?;
        tx.commit()?;
    }
    Ok(json!({"LoadBalancers":[lb]}))
}
async fn acquire(app: &App, ctx: &Context, arn: &str) -> Result<(), Error> {
    let result = discovery(app)?
        .json(
            ctx,
            "iam",
            "AwsEmulatedIam.AcquireElbv2ServiceRole",
            &json!({"Owner":arn}),
        )
        .await?;
    let role = format!(
        "arn:{}:iam::{}:role/aws-service-role/elasticloadbalancing.amazonaws.com/AWSServiceRoleForElasticLoadBalancing",
        ctx.partition(),
        ctx.account
    );
    if result["Owner"] != arn
        || result["RoleArn"] != role
        || result["RoleId"].as_str().is_none_or(str::is_empty)
    {
        return Err(Error::internal("Incorrect IAM role acknowledgement"));
    }
    app.store.lock()?.execute(
        "UPDATE elbv2_roles SET role_id=?1,role_arn=?2 WHERE arn=?3",
        params![result["RoleId"].as_str(), role, arn],
    )?;
    Ok(())
}
pub(super) async fn release(app: &App, arn: &str) -> Result<(), Error> {
    let scope: Option<(String, String)> = app
        .store
        .lock()?
        .query_row(
            "SELECT account,region FROM elbv2_roles r WHERE arn=?1 AND NOT EXISTS(SELECT 1 FROM elbv2_resources c WHERE c.kind='loadbalancer' AND c.arn=r.arn)",
            [arn],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let Some((account, region)) = scope else {
        return Ok(());
    };
    let ctx = Context {
        account,
        region,
        endpoint: app.endpoint.clone(),
        identity: None,
        access_key: String::new(),
    };
    let result = discovery(app)?
        .json(
            &ctx,
            "iam",
            "AwsEmulatedIam.ReleaseElbv2ServiceRole",
            &json!({"Owner":arn}),
        )
        .await?;
    if result["Owner"] != arn || result["Released"] != true {
        return Err(Error::internal(
            "Incorrect IAM role release acknowledgement",
        ));
    }
    app.store
        .lock()?
        .execute("DELETE FROM elbv2_roles WHERE arn=?1", [arn])?;
    Ok(())
}

async fn reconcile(app: &App) -> Result<(), Error> {
    // Admission and deletion use the same lock, so an orphan is never an
    // acquisition in flight. Listener metadata may change during IAM awaits;
    // only the separate ownership row is written after acknowledgement.
    let _guard = app.load_balancers.network_operations.lock().await;
    let rows = {
        let db = app.store.lock()?;
        let adopt = selected(app, &db)?;
        let mut query=db.prepare("SELECT c.arn,c.account,c.region FROM elbv2_resources c LEFT JOIN elbv2_roles r ON r.arn=c.arn WHERE c.kind='loadbalancer' AND r.role_id IS NULL AND (?1 OR r.arn IS NOT NULL)")?;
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
    for (arn, account, region) in rows {
        let ctx = Context {
            account,
            region,
            endpoint: app.endpoint.clone(),
            identity: None,
            access_key: String::new(),
        };
        let result=async {
            app.store.lock()?.execute("INSERT INTO elbv2_roles(arn,account,region) VALUES(?1,?2,?3) ON CONFLICT(arn) DO NOTHING",params![arn,ctx.account,ctx.region])?;
            acquire(app,&ctx,&arn).await
        }.await;
        if let Err(error) = result {
            let account_error = error.code == "InvalidInput";
            failure = Some(error);
            if !account_error {
                break;
            }
        }
    }
    let orphans = {
        let db = app.store.lock()?;
        let mut query=db.prepare("SELECT arn FROM elbv2_roles r WHERE NOT EXISTS(SELECT 1 FROM elbv2_resources c WHERE c.kind='loadbalancer' AND c.arn=r.arn)")?;
        query
            .query_map([], |r| r.get::<_, String>(0))?
            .collect::<Result<Vec<_>, _>>()?
    };
    for arn in orphans {
        if let Err(error) = release(app, &arn).await {
            if failure.is_none() {
                failure = Some(error);
            }
            break;
        }
    }
    failure.map_or(Ok(()), Err)
}

pub(crate) async fn monitor(app: std::sync::Weak<App>) {
    let mut interval = tokio::time::interval(std::time::Duration::from_secs(1));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        interval.tick().await;
        let Some(app) = app.upgrade() else {
            return;
        };
        if let Err(error) = reconcile(&app).await {
            tracing::warn!(%error,"Load balancer IAM ownership will retry");
        }
    }
}

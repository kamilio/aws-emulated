//! A cluster ARN identifies one lifetime, including interrupted creation.
use super::*;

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
            "MSK role ownership requires IAM discovery",
        )
    })
}

pub(super) async fn prepare(app: &App, ctx: &Context, arn: &str) -> Result<(), Error> {
    if !selected(app, &*app.store.lock()?)? {
        return Ok(());
    }
    app.store.lock()?.execute(
        "INSERT INTO msk_roles(arn,account,region) VALUES(?1,?2,?3)",
        params![arn, ctx.account, ctx.region],
    )?;
    acquire(app, ctx, arn).await
}
async fn acquire(app: &App, ctx: &Context, arn: &str) -> Result<(), Error> {
    let result = discovery(app)?
        .json(
            ctx,
            "iam",
            "AwsEmulatedIam.AcquireMskServiceRole",
            &json!({"Owner":arn}),
        )
        .await?;
    let role = format!(
        "arn:{}:iam::{}:role/aws-service-role/kafka.amazonaws.com/AWSServiceRoleForKafka",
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
        "UPDATE msk_roles SET role_id=?1,role_arn=?2 WHERE arn=?3",
        params![result["RoleId"].as_str(), role, arn],
    )?;
    Ok(())
}
pub(super) async fn release(app: &App, arn: &str) -> Result<(), Error> {
    let scope: Option<(String, String)> = app
        .store
        .lock()?
        .query_row(
            "SELECT account,region FROM msk_roles WHERE arn=?1",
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
            "AwsEmulatedIam.ReleaseMskServiceRole",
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
        .execute("DELETE FROM msk_roles WHERE arn=?1", [arn])?;
    Ok(())
}

pub(super) async fn reconcile(app: &App) -> Result<(), Error> {
    // Admission and deletion use the same lock, so an orphan is never an
    // acquisition in flight. Kafka metadata may still change during IAM awaits;
    // only the separate ownership row is written after acknowledgement.
    let _guard = app.brokers.scram_changes.lock().await;
    let rows = {
        let db = app.store.lock()?;
        let adopt = selected(app, &db)?;
        let mut query=db.prepare("SELECT c.arn,c.account,c.region FROM msk_clusters c LEFT JOIN msk_roles r ON r.arn=c.arn WHERE json_extract(c.info,'$.state')!='DELETING' AND r.role_id IS NULL AND (?1 OR r.arn IS NOT NULL)")?;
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
            app.store.lock()?.execute("INSERT INTO msk_roles(arn,account,region) VALUES(?1,?2,?3) ON CONFLICT(arn) DO NOTHING",params![arn,ctx.account,ctx.region])?;
            acquire(app,&ctx,&arn).await
        }.await;
        if let Err(error) = result {
            // An account's role collision must not starve unrelated owners.
            let account_error = error.code == "InvalidInput";
            failure = Some(error);
            if !account_error {
                break;
            }
        }
    }
    let orphans = {
        let db = app.store.lock()?;
        let mut query=db.prepare("SELECT arn FROM msk_roles r WHERE NOT EXISTS(SELECT 1 FROM msk_clusters c WHERE c.arn=r.arn)")?;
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

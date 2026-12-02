use super::*;
use crate::discovery::Discovery;

fn discovery(services: Option<&Discovery>) -> Result<&Discovery, Error> {
    services.ok_or_else(|| {
        Error::new(
            "ServiceDisabled",
            "This ECS network requires EC2 service discovery",
        )
    })
}

pub(in crate::ecs) async fn check(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
    services: Option<&Discovery>,
) -> Result<Option<Value>, Error> {
    if !matches!(action, "CreateService" | "UpdateService") {
        return Ok(None);
    }
    let (definition, configuration) = {
        let db = store.lock()?;
        let cluster = cluster(&db, ctx, input["cluster"].as_str().unwrap_or("default"))?;
        let existing = services::load_optional(
            &db,
            ctx,
            required(&cluster, "clusterArn")?,
            required(
                input,
                if action == "CreateService" {
                    "serviceName"
                } else {
                    "service"
                },
            )?,
        )?;
        if action == "CreateService"
            && existing
                .as_ref()
                .is_some_and(|(v, _)| v["status"] == "ACTIVE")
        {
            return Ok(None);
        }
        let saved = existing.as_ref().map(|v| &v.0);
        let selected = input
            .get("taskDefinition")
            .or_else(|| saved.and_then(|v| v.get("taskDefinition")))
            .and_then(Value::as_str)
            .ok_or_else(|| invalid("taskDefinition is required"))?;
        let definition = definitions::load(&db, ctx, selected)?;
        if definition["networkMode"] != "awsvpc" || source(&db, &definition)? == "local" {
            return Ok(None);
        }
        let configuration = input
            .get("networkConfiguration")
            .or_else(|| saved.and_then(|v| v.get("networkConfiguration")))
            .cloned()
            .unwrap_or(Value::Null);
        validate(&json!({"networkConfiguration":configuration}))?;
        (
            required(&definition, "taskDefinitionArn")?.to_owned(),
            configuration,
        )
    };
    let mut checked = discovery(services)?
        .json(
            ctx,
            "ec2",
            "AwsEmulatedEc2.ValidateEcsNetwork",
            &json!({"Configuration":configuration["awsvpcConfiguration"]}),
        )
        .await?;
    checked["Definition"] = json!(definition);
    Ok(Some(checked))
}

pub(in crate::ecs) async fn acquire(
    tasks: &Tasks,
    ctx: &Context,
    input: &Value,
    arns: &[String],
) -> Result<Value, Error> {
    validate(input)?;
    let services = discovery(tasks.discovered.as_ref())?;
    // The preparation guard excludes orphan cleanup until the caller commits
    // admission or drops its prepared request, including cancellation/unwinding.
    {
        let mut db = tasks.store.lock()?;
        let tx = db.transaction()?;
        for arn in arns {
            tx.execute(
                "INSERT INTO ecs_network_requests(task,account,region) VALUES(?1,?2,?3)",
                params![arn, ctx.account, ctx.region],
            )?;
        }
        tx.commit()?;
    }
    services.json(ctx,"ec2","AwsEmulatedEc2.AcquireEcsNetwork",&json!({"TaskArns":arns,"Configuration":input["networkConfiguration"]["awsvpcConfiguration"]})).await
}

pub(in crate::ecs) async fn recover(tasks: &Tasks) -> Result<(), Error> {
    let Ok(_guard) = tasks.network_operations.clone().try_lock_owned() else {
        return Ok(());
    };
    let rows = {
        let db = tasks.store.lock()?;
        let mut statement=db.prepare("SELECT task,account,region FROM ecs_network_requests n WHERE NOT EXISTS(SELECT 1 FROM ecs_tasks t WHERE t.arn=n.task) ORDER BY task LIMIT 10")?;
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
    for (arn, account, region) in rows {
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        let result = async {
            discovery(tasks.discovered.as_ref())?
                .json(
                    &ctx,
                    "ec2",
                    "AwsEmulatedEc2.ReleaseEcsNetwork",
                    &json!({"TaskArns":[arn]}),
                )
                .await
        }
        .await;
        match result {
            Ok(_) => {
                tasks
                    .store
                    .lock()?
                    .execute("DELETE FROM ecs_network_requests WHERE task=?1", [&arn])?;
            }
            Err(error) => {
                tracing::warn!(%arn,%error,"ECS orphan network release will retry");
                // A failed destination must not block existing native tasks.
                break;
            }
        }
    }
    Ok(())
}

pub(in crate::ecs) async fn release_discovered(
    tasks: &Tasks,
    task: &Value,
    network: &Value,
) -> Result<(), Error> {
    if network["source"] != "ec2" {
        return Ok(());
    }
    let arn = required(task, "taskArn")?;
    let released: bool = tasks.store.lock()?.query_row(
        "SELECT released FROM ecs_network_requests WHERE task=?1",
        [arn],
        |r| r.get(0),
    )?;
    if released {
        return Ok(());
    }
    let ctx = Context {
        account: required(network, "account")?.into(),
        region: required(network, "region")?.into(),
        endpoint: String::new(),
        identity: None,
        access_key: String::new(),
    };
    discovery(tasks.discovered.as_ref())?
        .json(
            &ctx,
            "ec2",
            "AwsEmulatedEc2.ReleaseEcsNetwork",
            &json!({"TaskArns":[arn]}),
        )
        .await?;
    tasks.store.lock()?.execute(
        "UPDATE ecs_network_requests SET released=1 WHERE task=?1",
        [arn],
    )?;
    Ok(())
}

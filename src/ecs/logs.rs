use super::*;
use runtime::Tasks;

pub(super) fn validate(container: &Value, launch: &str) -> Result<(), Error> {
    let Some(config) = container.get("logConfiguration") else {
        return Ok(());
    };
    if config["logDriver"] != "awslogs" {
        return Err(Error::unsupported("ECS log drivers other than awslogs"));
    }
    if !cfg!(feature = "logs") {
        return Err(Error::unsupported("ECS awslogs requires the logs module"));
    }
    if config
        .get("secretOptions")
        .is_some_and(|v| !v.as_array().is_some_and(Vec::is_empty))
    {
        return Err(Error::unsupported("ECS log driver secret options"));
    }
    let options = &config["options"];
    let values = options
        .as_object()
        .ok_or_else(|| invalid("awslogs options must be an object"))?;
    required(options, "awslogs-group")?;
    required(options, "awslogs-region")?;
    if launch == "FARGATE" {
        required(options, "awslogs-stream-prefix")?;
    }
    for (key, value) in values {
        if !matches!(
            key.as_str(),
            "awslogs-group"
                | "awslogs-region"
                | "awslogs-stream-prefix"
                | "awslogs-create-group"
                | "awslogs-create-stream"
                | "mode"
                | "max-buffer-size"
        ) {
            return Err(Error::unsupported(&format!("ECS awslogs option {key}")));
        }
        let value = value
            .as_str()
            .filter(|v| !v.is_empty())
            .ok_or_else(|| invalid("awslogs options must be nonempty strings"))?;
        if matches!(
            key.as_str(),
            "awslogs-create-group" | "awslogs-create-stream"
        ) && !matches!(value, "true" | "false")
        {
            return Err(invalid("Invalid awslogs creation flag"));
        }
        if key == "mode" && value != "non-blocking" {
            return Err(Error::unsupported("Blocking ECS awslogs delivery"));
        }
    }
    Ok(())
}

#[cfg(not(feature = "logs"))]
fn has_checkpoint(tasks: &Tasks, name: &str) -> Result<bool, Error> {
    let db = tasks.store.lock()?;
    let exists: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='ecs_log_sources')",
        [],
        |row| row.get(0),
    )?;
    Ok(exists
        && db.query_row(
            "SELECT EXISTS(SELECT 1 FROM ecs_log_sources WHERE container=?1)",
            [name],
            |row| row.get(0),
        )?)
}

#[cfg(not(feature = "logs"))]
pub(super) fn prepare(
    tasks: &Tasks,
    _task: &Value,
    container: &Value,
    name: &str,
    _native: &Value,
) -> Result<(), Error> {
    if container.get("logConfiguration").is_some() || has_checkpoint(tasks, name)? {
        return Err(Error::new(
            "TaskLogDeliveryUnavailable",
            "ECS awslogs requires the logs module; pending containers will be retried",
        ));
    }
    Ok(())
}

#[cfg(feature = "logs")]
pub(super) fn prepare(
    tasks: &Tasks,
    task: &Value,
    container: &Value,
    name: &str,
    native: &Value,
) -> Result<(), Error> {
    let arn = required(task, "taskArn")?;
    let defaults;
    let config = if let Some(config) = container.get("logConfiguration") {
        config
    } else {
        let family = required(task, "taskDefinitionArn")?
            .rsplit('/')
            .next()
            .expect("task definition")
            .split(':')
            .next()
            .expect("task family");
        defaults = json!({"options":{
            "awslogs-group":format!("/aws/ecs/{family}"),
            "awslogs-region":arn.split(':').nth(3).ok_or_else(|| invalid("Invalid task ARN"))?,
            "awslogs-stream-prefix":"ecs",
            "awslogs-create-group":"true"
        }});
        &defaults
    };
    if crate::container_logs::Source::restore(
        tasks.docker.clone(),
        tasks.store.clone(),
        name,
        "ecs_log_sources",
        container.get("logConfiguration").is_none(),
        false,
    )?
    .is_some()
    {
        return Ok(());
    }
    let options = &config["options"];
    let account = arn
        .split(':')
        .nth(4)
        .ok_or_else(|| invalid("Invalid task ARN"))?;
    let ctx = Context {
        account: account.into(),
        region: required(options, "awslogs-region")?.into(),
        endpoint: String::new(),
        identity: None,
        access_key: String::new(),
    };
    if arn.split(':').nth(1) != Some(ctx.partition()) {
        return Err(invalid(
            "The log destination must use the task's AWS partition",
        ));
    }
    let group = required(options, "awslogs-group")?;
    let stream = if let Some(prefix) = options["awslogs-stream-prefix"].as_str() {
        format!(
            "{prefix}/{}/{}",
            required(container, "name")?,
            arn.rsplit('/').next().expect("task ID")
        )
    } else {
        required(native, "Id")?.into()
    };
    let mut db = tasks.store.lock()?;
    let tx = db.transaction()?;
    if options["awslogs-create-group"] == "true"
        && let Err(error) =
            crate::logs::dispatch(&tx, &ctx, "CreateLogGroup", &json!({"logGroupName":group}))
        && error.code != "ResourceAlreadyExistsException"
    {
        return Err(error);
    }
    if options["awslogs-create-stream"] != "false" {
        if let Err(error) = crate::logs::dispatch(
            &tx,
            &ctx,
            "CreateLogStream",
            &json!({"logGroupName":group,"logStreamName":stream}),
        ) && error.code != "ResourceAlreadyExistsException"
        {
            return Err(error);
        }
    } else {
        let found = crate::logs::dispatch(
            &tx,
            &ctx,
            "DescribeLogStreams",
            &json!({"logGroupName":group,"logStreamNamePrefix":stream,"limit":1}),
        )?;
        if !found["logStreams"]
            .as_array()
            .is_some_and(|v| v.iter().any(|v| v["logStreamName"] == stream))
        {
            return Err(Error::new(
                "ResourceNotFoundException",
                "The configured ECS log stream does not exist",
            ));
        }
    }
    tx.execute("INSERT OR IGNORE INTO ecs_log_sources(container,account,region,log_group,log_stream,cursors) VALUES(?1,?2,?3,?4,?5,'{}')",params![name,ctx.account,ctx.region,group,stream])?;
    tx.commit()?;
    Ok(())
}

pub(super) async fn sync(
    tasks: &Tasks,
    task: &Value,
    container: &Value,
    name: &str,
    native: &Value,
    finalize: bool,
) -> Result<(), Error> {
    #[cfg(not(feature = "logs"))]
    {
        let _ = (task, native, finalize);
        if container.get("logConfiguration").is_none() && !has_checkpoint(tasks, name)? {
            return Ok(());
        }
        Err(Error::unsupported(
            "ECS log delivery requires the logs module; retained containers will be retried",
        ))
    }
    #[cfg(feature = "logs")]
    {
        if container.get("logConfiguration").is_none() {
            // Also adopt writers started while the Logs module was absent.
            prepare(tasks, task, container, name, native)?;
        }
        if let Some(source) = crate::container_logs::Source::restore(
            tasks.docker.clone(),
            tasks.store.clone(),
            name,
            "ecs_log_sources",
            container.get("logConfiguration").is_none(),
            false,
        )? {
            source.sync(finalize).await?;
            Ok(())
        } else {
            Err(Error::internal("Missing ECS container log checkpoint"))
        }
    }
}

pub(super) fn forget(tasks: &Tasks, name: &str) -> Result<(), Error> {
    let db = tasks.store.lock()?;
    let exists: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='ecs_log_sources')",
        [],
        |row| row.get(0),
    )?;
    if exists {
        db.execute("DELETE FROM ecs_log_sources WHERE container=?1", [name])?;
    }
    Ok(())
}

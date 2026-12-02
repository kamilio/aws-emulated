use super::*;

pub(in crate::ecs) async fn sync(
    tasks: &Tasks,
    task: &Value,
    internal: &Value,
) -> Result<(), Error> {
    if !remote(internal) || !configured(internal) {
        return Ok(());
    }
    let request = {
        let mut db = tasks.store.lock()?;
        let tx = db.transaction()?;
        let (doc, saved): (String, String) = tx.query_row(
            "SELECT document,internal FROM ecs_tasks WHERE arn=?1",
            [required(task, "taskArn")?],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        let task: Value = serde_json::from_str(&doc)?;
        let internal: Value = serde_json::from_str(&saved)?;
        if task["desiredStatus"] != "RUNNING"
            || task["lastStatus"] != "RUNNING"
            || internal["cleaned"] == true
        {
            return Ok(());
        }
        let mut request = json!({"TaskArn":task["taskArn"],"ServiceArn":internal["serviceRegistries"][0]["registryArn"],"Attributes":attributes(&task,&internal)?,"Health":health_status(&task,&internal),"Revision":internal["registryRequest"]["Revision"].as_u64().unwrap_or(0)});
        if request != internal["registryRequest"] {
            request["Revision"] = json!(
                request["Revision"]
                    .as_u64()
                    .expect("revision")
                    .checked_add(1)
                    .ok_or_else(|| Error::internal("Cloud Map revision overflow"))?
            );
            tx.execute("UPDATE ecs_tasks SET internal=json_set(internal,'$.registryRequest',json(?2)) WHERE arn=?1",params![required(&task,"taskArn")?,request.to_string()])?;
        }
        tx.commit()?;
        request
    };
    let endpoints = tasks.discovered.as_ref().ok_or_else(|| {
        Error::new(
            "ServiceDisabled",
            "This ECS task requires Cloud Map service discovery",
        )
    })?;
    endpoints
        .json(
            &context(task),
            "servicediscovery",
            "AwsEmulatedCloudMap.SyncEcsInstance",
            &request,
        )
        .await?;
    Ok(())
}
pub(in crate::ecs) async fn release(
    tasks: &Tasks,
    task: &Value,
    internal: &Value,
) -> Result<bool, Error> {
    if !remote(internal)
        || !configured(internal)
        || task["desiredStatus"] != "STOPPED"
        || internal["registryReleased"] == true
    {
        return Ok(false);
    }
    let result=async {
        let endpoints=tasks.discovered.as_ref().ok_or_else(||Error::new("ServiceDisabled","This ECS task requires Cloud Map service discovery"))?;
        endpoints.json(&context(task),"servicediscovery","AwsEmulatedCloudMap.ReleaseEcsInstance",&json!({"TaskArn":task["taskArn"],"ServiceArn":internal["serviceRegistries"][0]["registryArn"]})).await
    }.await;
    let result = match result {
        Ok(v) => v,
        Err(error) => {
            tracing::warn!(task=%task["taskArn"],%error,"ECS Cloud Map release will retry");
            return Ok(true);
        }
    };
    let released = result["released"]
        .as_bool()
        .ok_or_else(|| Error::internal("Cloud Map did not return release status"))?;
    if released {
        tasks.store.lock()?.execute("UPDATE ecs_tasks SET internal=json_set(internal,'$.registryReleased',json('true')) WHERE arn=?1",[required(task,"taskArn")?])?;
    }
    Ok(!released)
}

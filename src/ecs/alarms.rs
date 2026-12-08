//! Observe deployment alarms through the same CloudWatch API used by AWS ECS.
use super::*;

pub(super) fn validate(config: &Value) -> Result<(), Error> {
    if let Some(alarms) = config.get("alarms") {
        if !alarms.is_object()
            || ["enable", "rollback"]
                .iter()
                .any(|key| !alarms[*key].is_boolean())
        {
            return Err(invalid(
                "Deployment alarms require enable and rollback booleans",
            ));
        }
        let names = strings(&alarms["alarmNames"], 10)?;
        if alarms["enable"] == true && names.is_empty()
            || names.iter().any(|name| name.is_empty() || name.len() > 255)
            || names.iter().collect::<BTreeSet<_>>().len() != names.len()
        {
            return Err(invalid(
                "Specify at most 10 distinct deployment alarm names, and at least one when enabled",
            ));
        }
    }
    if config
        .get("bakeTimeInMinutes")
        .is_some_and(|value| !value.as_u64().is_some_and(|v| v <= 1440))
    {
        return Err(invalid("bakeTimeInMinutes must be between 0 and 1440"));
    }
    Ok(())
}

#[cfg(any(feature = "cloudwatch", feature = "discovery"))]
pub(super) async fn observe(
    tasks: &Tasks,
    ctx: &Context,
    cluster: &str,
    arn: &str,
) -> Result<(), Error> {
    let (service, internal) = services::load(&*tasks.store.lock()?, ctx, cluster, arn)?;
    let config = &service["deploymentConfiguration"]["alarms"];
    let deployment = &service["deployments"][0]["id"];
    if service["status"] != "ACTIVE"
        || service["deployments"][0]["rolloutState"] != "IN_PROGRESS"
        || config["enable"] != true
        || internal["alarmDeployment"] == *deployment
            && internal["alarmConfiguration"] == *config
            && (internal["alarmIgnored"] == true
                || internal["alarmCheckAt"].as_f64().unwrap_or(0.0) > now())
    {
        return Ok(());
    }
    let input =
        json!({"AlarmNames":config["alarmNames"],"AlarmTypes":["MetricAlarm","CompositeAlarm"]});
    let local: bool = tasks.store.lock()?.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='cloudwatch_alarms')",
        [],
        |row| row.get(0),
    )?;
    let result: Value = if local {
        #[cfg(feature = "cloudwatch")]
        {
            crate::cloudwatch::handle(&tasks.store, ctx, "DescribeAlarms", &input)?
        }
        #[cfg(not(feature = "cloudwatch"))]
        {
            return Err(Error::unsupported(
                "Deployment alarms require the CloudWatch module",
            ));
        }
    } else {
        #[cfg(feature = "discovery")]
        {
            tasks
                .discovered
                .as_ref()
                .ok_or_else(|| {
                    Error::unsupported("Deployment alarms require discovered CloudWatch")
                })?
                .json(
                    ctx,
                    "cloudwatch",
                    "GraniteServiceVersion20100801.DescribeAlarms",
                    &input,
                )
                .await?
        }
        #[cfg(not(feature = "discovery"))]
        {
            return Err(Error::unsupported("Deployment alarms require CloudWatch"));
        }
    };
    let failed = ["MetricAlarms", "CompositeAlarms"]
        .iter()
        .flat_map(|key| result[*key].as_array().into_iter().flatten())
        .find(|alarm| alarm["StateValue"] == "ALARM")
        .map(|alarm| alarm["AlarmName"].clone());
    let db = tasks.store.lock()?;
    let (current, mut internal) = services::load(&db, ctx, cluster, arn)?;
    // An API update or recreation while CloudWatch was being called cannot
    // apply the observation to another deployment or another alarm selection.
    if current["deployments"][0]["id"] != *deployment
        || current["deploymentConfiguration"]["alarms"] != *config
    {
        return Ok(());
    }
    if internal["alarmDeployment"] != *deployment || internal["alarmConfiguration"] != *config {
        internal["alarmDeployment"] = deployment.clone();
        internal["alarmConfiguration"] = config.clone();
        // AWS ignores all deployment alarms when any is ALARM at startup,
        // permitting a corrective release to recover an unhealthy service.
        internal["alarmIgnored"] = json!(failed.is_some());
        internal
            .as_object_mut()
            .expect("internal")
            .remove("alarmFailure");
        internal
            .as_object_mut()
            .expect("internal")
            .remove("alarmBakeAt");
    } else if let Some(name) = failed {
        internal["alarmFailure"] = name;
    }
    internal["alarmCheckAt"] = json!(now() + 1.0);
    db.execute(
        "UPDATE ecs_services SET internal=?1 WHERE account=?2 AND region=?3 AND arn=?4",
        params![internal.to_string(), ctx.account, ctx.region, arn],
    )?;
    Ok(())
}

pub(super) fn complete(service: &Value, internal: &mut Value, ready: bool) -> bool {
    let deployment = &service["deployments"][0]["id"];
    let observed = internal["alarmDeployment"] == *deployment
        && internal["alarmConfiguration"] == service["deploymentConfiguration"]["alarms"];
    if service["deploymentConfiguration"]["alarms"]["enable"] != true
        || observed && internal["alarmIgnored"] == true
    {
        return ready;
    }
    if observed && internal["alarmFailure"].is_string() {
        return false;
    }
    if !ready || internal["alarmBakeDeployment"] != *deployment {
        internal["alarmBakeDeployment"] = deployment.clone();
        internal
            .as_object_mut()
            .expect("internal")
            .remove("alarmBakeAt");
    }
    if !ready {
        return false;
    }
    if internal["alarmBakeAt"].as_f64().is_none() {
        internal["alarmBakeAt"] = json!(now());
    }
    now()
        >= internal["alarmBakeAt"].as_f64().expect("bake start")
            + 60.0
                * service["deploymentConfiguration"]["bakeTimeInMinutes"]
                    .as_u64()
                    .unwrap_or(3) as f64
}

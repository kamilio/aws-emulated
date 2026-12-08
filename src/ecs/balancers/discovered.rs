use super::*;
use crate::discovery::Discovery;

pub(in crate::ecs) struct Prepared<'a> {
    pub(in crate::ecs) checked: Value,
    _guard: tokio::sync::MutexGuard<'a, ()>,
}
fn discovery(services: Option<&Discovery>) -> Result<&Discovery, Error> {
    services.ok_or_else(|| {
        Error::new(
            "ServiceDisabled",
            "This ECS service requires ELB service discovery",
        )
    })
}
pub(in crate::ecs) async fn check<'a>(
    store: &'a Store,
    ctx: &Context,
    action: &str,
    input: &Value,
    network: Option<&Value>,
    services: Option<&Discovery>,
) -> Result<Option<Prepared<'a>>, Error> {
    if !matches!(action, "CreateService" | "UpdateService") {
        return Ok(None);
    }
    let guard = store.ecs_balancers.lock().await;
    let (request, definition, configuration, bindings, lifetime) = {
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
                .is_some_and(|(v, _)| v["status"] != "INACTIVE")
        {
            return Ok(None);
        }
        let existing = if action == "CreateService" {
            None
        } else {
            existing.as_ref()
        };
        let source = source(&db, existing.map(|(_, v)| v))?;
        if source != "elbv2" {
            return Ok(None);
        }
        let saved = existing.map(|(v, _)| v);
        let bindings = input
            .get("loadBalancers")
            .or_else(|| saved.and_then(|v| v.get("loadBalancers")))
            .cloned()
            .unwrap_or(json!([]));
        if bindings.as_array().is_some_and(Vec::is_empty) {
            return Ok(None);
        }
        let selected = input
            .get("taskDefinition")
            .or_else(|| saved.and_then(|v| v.get("taskDefinition")))
            .and_then(Value::as_str)
            .ok_or_else(|| invalid("taskDefinition is required"))?;
        let definition = definitions::load(&db, ctx, selected)?;
        if definition["networkMode"] != "awsvpc" {
            return Err(Error::unsupported(
                "ECS load balancers currently require awsvpc IP targets",
            ));
        }
        let configuration = input
            .get("networkConfiguration")
            .or_else(|| saved.and_then(|v| v.get("networkConfiguration")))
            .cloned()
            .unwrap_or(Value::Null);
        let subnets = network::resources(
            &db,
            ctx,
            &json!({"networkConfiguration":configuration}),
            network,
        )?;
        let selected = bindings
            .as_array()
            .filter(|v| !v.is_empty() && v.len() <= 5)
            .ok_or_else(|| invalid("Specify at most five service load balancers"))?;
        let mut groups = selected
            .iter()
            .map(|v| required(v, "targetGroupArn").map(str::to_owned))
            .collect::<Result<Vec<_>, _>>()?;
        let advanced = selected.iter().any(|v| v.get("advancedConfiguration").is_some());
        if advanced {
            groups.extend(selected.iter().map(|binding| required(&binding["advancedConfiguration"], "alternateTargetGroupArn").map(str::to_owned)).collect::<Result<Vec<_>, _>>()?);
        }
        let owner = if let Some(saved) = saved {
            required(saved, "serviceArn")?.to_owned()
        } else {
            arn(
                ctx,
                "service",
                &format!(
                    "{}/{}",
                    required(&cluster, "clusterName")?,
                    required(input, "serviceName")?
                ),
            )
        };
        let mut request = json!({"owner":owner,"vpc":subnets[0]["vpcId"],"groups":groups,"token":uuid::Uuid::new_v4().simple().to_string()});
        if advanced { request["bindings"] = bindings.clone(); }
        if let Some((_, internal)) = existing
            && let Some(token) = internal["balancerToken"].as_str()
        {
            let raw: String = db.query_row(
                "SELECT request FROM ecs_balancer_requests WHERE token=?1",
                [token],
                |r| r.get(0),
            )?;
            let previous: Value = serde_json::from_str(&raw)?;
            if ["owner", "vpc", "groups", "bindings"]
                .iter()
                .all(|key| previous[*key] == request[*key])
            {
                request["token"] = json!(token);
            }
        }
        (
            request,
            definition["taskDefinitionArn"].clone(),
            configuration,
            bindings,
            existing
                .map(|(_, v)| v["scalingLifetime"].clone())
                .unwrap_or(Value::Null),
        )
    };
    let services = discovery(services)?;
    store.lock()?.execute("INSERT OR IGNORE INTO ecs_balancer_requests(token,account,region,owner,request) VALUES(?1,?2,?3,?4,?5)",params![required(&request,"token")?,ctx.account,ctx.region,required(&request,"owner")?,request.to_string()])?;
    let mut checked = services
        .json(
            ctx,
            "elasticloadbalancing",
            "AwsEmulatedElbv2.AcquireEcsTargets",
            &request,
        )
        .await?;
    checked["definition"] = definition;
    checked["networkConfiguration"] = configuration;
    checked["bindings"] = bindings;
    checked["lifetime"] = lifetime;
    Ok(Some(Prepared {
        checked,
        _guard: guard,
    }))
}
pub(in crate::ecs) async fn recover(tasks: &Tasks) -> Result<(), Error> {
    let Ok(_guard) = tasks.store.ecs_balancers.try_lock() else {
        return Ok(());
    };
    let rows = {
        let db = tasks.store.lock()?;
        let mut q=db.prepare("SELECT token,account,region,owner FROM ecs_balancer_requests r WHERE NOT EXISTS(SELECT 1 FROM ecs_services s WHERE json_extract(s.internal,'$.balancerToken')=r.token AND json_extract(s.document,'$.status')='ACTIVE') AND NOT EXISTS(SELECT 1 FROM ecs_tasks t WHERE json_extract(t.internal,'$.balancerToken')=r.token AND json_extract(t.internal,'$.cleaned')=0) ORDER BY token LIMIT 10")?;
        q.query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    for (token, account, region, owner) in rows {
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
                    "elasticloadbalancing",
                    "AwsEmulatedElbv2.ReleaseEcsTargets",
                    &json!({"owner":owner,"token":token}),
                )
                .await
        }
        .await;
        match result {
            Ok(_) => {
                tasks
                    .store
                    .lock()?
                    .execute("DELETE FROM ecs_balancer_requests WHERE token=?1", [&token])?;
            }
            Err(error) => {
                tracing::warn!(%owner,%error,"ECS load balancer reference release will retry");
                break;
            }
        }
    }
    Ok(())
}
pub(in crate::ecs) async fn refresh(tasks: &Tasks) -> Result<(), Error> {
    let rows = {
        let db = tasks.store.lock()?;
        let mut q=db.prepare("SELECT document FROM ecs_tasks WHERE json_extract(internal,'$.balancerSource')='elbv2' AND json_array_length(internal,'$.loadBalancers')>0 AND json_extract(internal,'$.cleaned')=0")?;
        q.query_map([], |r| r.get::<_, String>(0))?
            .collect::<Result<Vec<_>, _>>()?
    };
    for raw in rows {
        let task: Value = serde_json::from_str(&raw)?;
        let result = async {
            discovery(tasks.discovered.as_ref())?
                .json(
                    &context(&task),
                    "elasticloadbalancing",
                    "AwsEmulatedElbv2.GetEcsTaskTargets",
                    &json!({"task":task["taskArn"]}),
                )
                .await
        }
        .await;
        let health = match result {
            Ok(v) => v["health"]
                .as_str()
                .filter(|v| matches!(*v, "HEALTHY" | "UNHEALTHY" | "UNKNOWN"))
                .unwrap_or("UNKNOWN")
                .to_owned(),
            Err(error) => {
                tracing::warn!(task=%task["taskArn"],%error,"ECS target health will retry");
                "UNKNOWN".into()
            }
        };
        tasks.store.lock()?.execute("UPDATE ecs_tasks SET internal=json_set(internal,'$.balancerHealth',?2) WHERE arn=?1 AND json_extract(internal,'$.cleaned')=0",params![required(&task,"taskArn")?,health])?;
    }
    Ok(())
}
pub(in crate::ecs) async fn register(
    tasks: &Tasks,
    task: &Value,
    internal: &Value,
) -> Result<(), Error> {
    if !remote(internal)
        || !configured(internal)
        || task["lastStatus"] != "RUNNING"
        || task["desiredStatus"] != "RUNNING"
    {
        return Ok(());
    }
    let targets=internal["loadBalancers"].as_array().expect("bindings").iter().map(|b|json!({"group":b["targetGroupArn"],"ip":internal["network"]["privateIp"],"port":b["containerPort"].as_u64().expect("port").to_string()})).collect::<Vec<_>>();
    discovery(tasks.discovered.as_ref())?
        .json(
            &context(task),
            "elasticloadbalancing",
            "AwsEmulatedElbv2.RegisterEcsTaskTargets",
            &json!({"task":task["taskArn"],"token":internal["balancerToken"],"targets":targets}),
        )
        .await?;
    Ok(())
}
pub(in crate::ecs) async fn drain(
    tasks: &Tasks,
    task: &Value,
    internal: &Value,
) -> Result<bool, Error> {
    if !remote(internal) {
        return super::drain(tasks, task, internal);
    }
    if !configured(internal)
        || task["desiredStatus"] != "STOPPED"
        || internal["balancerReleased"] == true
    {
        return Ok(false);
    }
    let result = async {
        discovery(tasks.discovered.as_ref())?
            .json(
                &context(task),
                "elasticloadbalancing",
                "AwsEmulatedElbv2.ReleaseEcsTaskTargets",
                &json!({"task":task["taskArn"]}),
            )
            .await
    }
    .await;
    let result = match result {
        Ok(value) => value,
        Err(error) => {
            tracing::warn!(task=%task["taskArn"],%error,"ECS target draining will retry");
            return Ok(true);
        }
    };
    let draining = result["draining"]
        .as_bool()
        .ok_or_else(|| Error::internal("ELB did not return target drain state"))?;
    if !draining {
        tasks.store.lock()?.execute("UPDATE ecs_tasks SET internal=json_set(internal,'$.balancerReleased',json('true')) WHERE arn=?1",[required(task,"taskArn")?])?;
    }
    Ok(draining)
}

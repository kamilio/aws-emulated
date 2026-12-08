//! Durable lifecycle stages for deployments which switch between two target groups.
use super::*;
pub(super) mod events;

pub(super) fn configured(service: &Value) -> bool {
    matches!(
        service["deploymentConfiguration"]["strategy"].as_str(),
        Some("BLUE_GREEN" | "CANARY" | "LINEAR")
    )
}

pub(super) fn validate(service: &mut Value) -> Result<(), Error> {
    let config = &mut service["deploymentConfiguration"];
    let strategy = config
        .get("strategy")
        .map_or(Ok("ROLLING"), |_| required(config, "strategy"))?
        .to_owned();
    if !matches!(
        strategy.as_str(),
        "ROLLING" | "BLUE_GREEN" | "CANARY" | "LINEAR"
    ) {
        return Err(invalid("Invalid ECS deployment strategy"));
    }
    for (name, expected, percent, min, default_percent, bake, default_bake) in [
        (
            "canaryConfiguration",
            "CANARY",
            "canaryPercent",
            1,
            50,
            "canaryBakeTimeInMinutes",
            10,
        ),
        (
            "linearConfiguration",
            "LINEAR",
            "stepPercent",
            30,
            100,
            "stepBakeTimeInMinutes",
            6,
        ),
    ] {
        if config.get(name).is_some() && strategy != expected {
            return Err(invalid(format!("{name} requires the {expected} strategy")));
        }
        if strategy == expected {
            if config.get(name).is_none() {
                config[name] = json!({});
            }
            if config[name]
                .as_object()
                .is_none_or(|v| v.keys().any(|k| k != percent && k != bake))
            {
                return Err(invalid(format!("Invalid {name}")));
            }
            if config[name].get(percent).is_none() {
                config[name][percent] = json!(default_percent as f64 / 10.0);
            }
            percentage(&config[name][percent], min)?;
            if config[name].get(bake).is_none() {
                config[name][bake] = json!(default_bake);
            }
            if !config[name][bake].as_u64().is_some_and(|v| v <= 1440) {
                return Err(invalid(format!("{bake} must be between 0 and 1440")));
            }
        }
    }
    if let Some(hooks) = config.get("lifecycleHooks") {
        let hooks = hooks
            .as_array()
            .filter(|v| v.len() <= 10)
            .ok_or_else(|| invalid("Specify at most ten pause hooks"))?;
        if strategy == "ROLLING" && !hooks.is_empty() {
            return Err(Error::unsupported(
                "Lifecycle hooks for rolling deployments",
            ));
        }
        for hook in hooks {
            if hook["targetType"] != "PAUSE" {
                return Err(Error::unsupported("Lambda deployment lifecycle hooks"));
            }
            if hook.as_object().is_none_or(|v| {
                v.keys().any(|k| {
                    !matches!(
                        k.as_str(),
                        "targetType" | "lifecycleStages" | "timeoutConfiguration"
                    )
                })
            }) {
                return Err(invalid(
                    "Pause hooks only accept targetType, lifecycleStages and timeoutConfiguration",
                ));
            }
            let stages = strings(&hook["lifecycleStages"], 6)?;
            if stages.is_empty()
                || stages.iter().collect::<BTreeSet<_>>().len() != stages.len()
                || stages.iter().any(|s| {
                    !matches!(
                        s.as_str(),
                        "RECONCILE_SERVICE"
                            | "PRE_SCALE_UP"
                            | "POST_SCALE_UP"
                            | "POST_TEST_TRAFFIC_SHIFT"
                            | "PRE_PRODUCTION_TRAFFIC_SHIFT"
                            | "POST_PRODUCTION_TRAFFIC_SHIFT"
                    )
                })
            {
                return Err(invalid("Invalid pause lifecycle stage"));
            }
            if let Some(timeout) = hook.get("timeoutConfiguration") {
                if timeout.as_object().is_none_or(|v| {
                    v.keys()
                        .any(|k| !matches!(k.as_str(), "timeoutInMinutes" | "action"))
                }) || timeout
                    .get("timeoutInMinutes")
                    .is_some_and(|v| !v.as_u64().is_some_and(|v| (1..=20160).contains(&v)))
                    || timeout
                        .get("action")
                        .is_some_and(|v| !matches!(v.as_str(), Some("CONTINUE" | "ROLLBACK")))
                {
                    return Err(invalid("Invalid pause timeout configuration"));
                }
            }
        }
    }
    if strategy != "ROLLING" {
        if config["deploymentCircuitBreaker"]["enable"] == true {
            return Err(invalid(
                "Deployment circuit breakers require the ROLLING strategy",
            ));
        }
        if strategy == "BLUE_GREEN" && config.get("bakeTimeInMinutes").is_none() {
            return Err(invalid("BLUE_GREEN requires bakeTimeInMinutes"));
        }
        if service["loadBalancers"].as_array().is_none_or(|v| {
            v.is_empty() || v.iter().any(|v| !v["advancedConfiguration"].is_object())
        }) {
            return Err(invalid(
                "Traffic shifting requires advancedConfiguration for each load balancer",
            ));
        }
    } else if service["loadBalancers"]
        .as_array()
        .into_iter()
        .flatten()
        .any(|b| b.get("advancedConfiguration").is_some())
    {
        return Err(invalid(
            "Advanced load balancer configuration requires a traffic shifting strategy",
        ));
    }
    Ok(())
}

fn percentage(value: &Value, minimum: u64) -> Result<u64, Error> {
    let number = value
        .as_f64()
        .ok_or_else(|| invalid("Invalid traffic percentage"))?
        * 10.0;
    if !number.is_finite()
        || number < minimum as f64
        || number > 1000.0
        || (number - number.round()).abs() > 1e-8
    {
        return Err(invalid(
            "Traffic percentages must be valid multiples of 0.1",
        ));
    }
    Ok(number.round() as u64)
}

pub(super) fn begin(service: &Value, internal: &mut Value, source: Option<&Value>) {
    if !configured(service) {
        internal
            .as_object_mut()
            .expect("internal")
            .remove("traffic");
        return;
    }
    let source = source.filter(|s| !s["deployments"].as_array().is_none_or(Vec::is_empty));
    let alternate = if source.is_some() {
        internal["traffic"]["alternate"] != true
    } else {
        false
    };
    internal["traffic"] = json!({"deployment":service["deployments"][0]["id"],"alternate":alternate,
        "source":source,"stage":"PRE_SCALE_UP","stageAt":now(),"weight":0,"test":false,
        "configuration":service["deploymentConfiguration"],"hooks":null});
}

pub(super) fn active(service: &Value, internal: &Value) -> bool {
    configured(service)
        && internal["traffic"]["deployment"] == service["deployments"][0]["id"]
        && service["deployments"][0]["rolloutState"] == "IN_PROGRESS"
}

pub(super) fn task_bindings(service: &Value, internal: &Value, deployment: &Value) -> Value {
    let state = &internal["traffic"];
    let mut bindings = service["loadBalancers"].clone();
    if configured(service) {
        let candidate = state["deployment"] == *deployment;
        let alternate = if candidate {
            state["alternate"] == true
        } else {
            state["alternate"] != true
        };
        for binding in bindings.as_array_mut().expect("bindings") {
            if alternate {
                binding["targetGroupArn"] =
                    binding["advancedConfiguration"]["alternateTargetGroupArn"].clone();
            }
            binding
                .as_object_mut()
                .expect("binding")
                .remove("advancedConfiguration");
        }
    }
    bindings
}

fn stage(state: &mut Value, name: &str) {
    state["stage"] = json!(name);
    state["stageAt"] = json!(now());
    state["hooks"] = Value::Null;
}

fn hooks(
    db: &Connection,
    ctx: &Context,
    service: &Value,
    state: &mut Value,
) -> Result<bool, Error> {
    if state["hooks"].is_null() {
        let hooks = state["configuration"]["lifecycleHooks"].as_array().into_iter().flatten()
            .filter(|hook| hook["lifecycleStages"].as_array().is_some_and(|v| v.contains(&state["stage"])))
            .map(|hook| json!({"hookId":format!("ecs-pause-{}",uuid::Uuid::new_v4().simple()),"targetType":"PAUSE",
                "status":"AWAITING_ACTION","expiresAt":now() + 60.0 * hook["timeoutConfiguration"]["timeoutInMinutes"].as_u64().unwrap_or(1440) as f64,
                "timeoutAction":hook["timeoutConfiguration"]["action"].as_str().unwrap_or("ROLLBACK")}))
            .collect::<Vec<_>>();
        for hook in &hooks {
            events::emit(db, ctx, service, required(state, "stage")?, hook)?;
        }
        state["hooks"] = json!(hooks);
    }
    let stage = required(state, "stage")?.to_owned();
    let mut rollback = false;
    let mut waiting = false;
    for hook in state["hooks"].as_array_mut().expect("hooks") {
        if hook["status"] == "AWAITING_ACTION"
            && now() >= hook["expiresAt"].as_f64().expect("expiry")
        {
            hook["status"] = json!("TIMED_OUT");
            events::emit(db, ctx, service, &stage, hook)?;
            rollback |= hook["timeoutAction"] == "ROLLBACK";
        }
        waiting |= hook["status"] == "AWAITING_ACTION";
    }
    if rollback {
        state["rollbackReason"] = json!("A deployment pause hook timed out");
    }
    Ok(!waiting && !rollback)
}

/// Commit desired traffic before talking to an independent ELB. Replays retain
/// the sequence so a lost acknowledgement cannot repeat an older traffic shift.
fn apply(
    db: &Connection,
    ctx: &Context,
    service: &Value,
    internal: &mut Value,
    weight: u64,
    test: bool,
) -> Result<bool, Error> {
    let desired = json!({"alternate":internal["traffic"]["alternate"],"weight":weight,"test":test});
    if internal["traffic"]["applied"] == desired {
        return Ok(true);
    }
    if balancers::remote(internal) {
        if !internal["trafficPending"].is_object() {
            let sequence = internal["trafficSequence"]
                .as_i64()
                .unwrap_or(0)
                .checked_add(1)
                .ok_or_else(|| Error::internal("Deployment traffic sequence exhausted"))?;
            let mut request = desired;
            request["owner"] = service["serviceArn"].clone();
            request["token"] = internal["balancerToken"].clone();
            request["sequence"] = json!(sequence);
            internal["trafficSequence"] = json!(sequence);
            internal["trafficPending"] = request;
        }
        return Ok(false);
    }
    let (group, _) = crate::elbv2_catalog::load(
        db,
        ctx,
        "targetgroup",
        required(&service["loadBalancers"][0], "targetGroupArn")?,
    )?;
    crate::elbv2_catalog::deployments::apply(
        db,
        ctx,
        &service["loadBalancers"],
        required(&group, "VpcId")?,
        &desired,
    )?;
    internal["traffic"]["applied"] = desired;
    Ok(true)
}

#[cfg(feature = "discovery")]
pub(super) async fn deliver(
    tasks: &Tasks,
    ctx: &Context,
    cluster: &str,
    arn: &str,
) -> Result<(), Error> {
    let _guard = tasks.store.ecs_balancers.lock().await;
    let (service, internal) = services::load(&*tasks.store.lock()?, ctx, cluster, arn)?;
    let pending = &internal["trafficPending"];
    if service["status"] != "ACTIVE" || !pending.is_object() {
        return Ok(());
    }
    tasks
        .discovered
        .as_ref()
        .ok_or_else(|| Error::unsupported("Deployment traffic requires ELB discovery"))?
        .json(
            ctx,
            "elasticloadbalancing",
            "AwsEmulatedElbv2.ApplyEcsDeploymentTraffic",
            pending,
        )
        .await?;
    let mut db = tasks.store.lock()?;
    let tx = db.transaction()?;
    let (current, mut internal) = services::load(&tx, ctx, cluster, arn)?;
    if current["deployments"][0]["id"] == service["deployments"][0]["id"]
        && internal["trafficPending"] == *pending
    {
        internal["traffic"]["applied"] = json!({"alternate":pending["alternate"],"weight":pending["weight"],"test":pending["test"]});
        internal["trafficPending"] = Value::Null;
        services::save(&tx, ctx, &current, &internal)?;
    }
    tx.commit()?;
    Ok(())
}

/// Advance at most one stage per scheduler tick. Keep the source until all
/// shifts, approvals and the final bake have finished.
pub(super) fn advance(
    db: &Connection,
    ctx: &Context,
    service: &Value,
    internal: &mut Value,
    ready: bool,
) -> Result<(), Error> {
    if !active(service, internal) || internal["traffic"]["rollbackReason"].is_string() {
        return Ok(());
    }
    let current = internal["traffic"]["stage"]
        .as_str()
        .unwrap_or("PRE_SCALE_UP")
        .to_owned();
    let waiting_for_hook = internal["traffic"]["hooks"]
        .as_array()
        .into_iter()
        .flatten()
        .any(|hook| hook["status"] == "AWAITING_ACTION");
    if now()
        >= service["deployments"][0]["createdAt"]
            .as_f64()
            .unwrap_or_else(now)
            + 30.0 * 86400.0
        || !waiting_for_hook
            && now() >= internal["traffic"]["stageAt"].as_f64().unwrap_or_else(now) + 86400.0
    {
        internal["traffic"]["rollbackReason"] = json!("The deployment lifecycle stage timed out");
        return Ok(());
    }
    if !hooks(db, ctx, service, &mut internal["traffic"])? {
        return Ok(());
    }
    let next = match current.as_str() {
        "PRE_SCALE_UP" => {
            // A new service starts in its configured primary group. Existing
            // production remains on the source while candidate tasks start.
            let initial = internal["traffic"]["source"].is_null();
            if !apply(
                db,
                ctx,
                service,
                internal,
                if initial { 1000 } else { 0 },
                false,
            )? {
                return Ok(());
            }
            if initial {
                internal["traffic"]["weight"] = json!(1000);
            }
            "SCALE_UP"
        }
        "SCALE_UP" if ready => "POST_SCALE_UP",
        "POST_SCALE_UP" => "TEST_TRAFFIC_SHIFT",
        "TEST_TRAFFIC_SHIFT" => {
            let weight = if internal["traffic"]["source"].is_null() {
                1000
            } else {
                0
            };
            if !apply(db, ctx, service, internal, weight, true)? {
                return Ok(());
            }
            internal["traffic"]["test"] = json!(true);
            "POST_TEST_TRAFFIC_SHIFT"
        }
        "POST_TEST_TRAFFIC_SHIFT" => "PRE_PRODUCTION_TRAFFIC_SHIFT",
        "PRE_PRODUCTION_TRAFFIC_SHIFT" if ready => "PRODUCTION_TRAFFIC_SHIFT",
        "PRODUCTION_TRAFFIC_SHIFT" if ready => {
            let state = &internal["traffic"];
            let weight = state["weight"].as_u64().unwrap_or(0);
            let config = &state["configuration"];
            let next = if state["source"].is_null() {
                1000
            } else {
                match config["strategy"].as_str() {
                    Some("CANARY") if weight == 0 => {
                        percentage(&config["canaryConfiguration"]["canaryPercent"], 1)?
                    }
                    Some("LINEAR") => (weight
                        + percentage(&config["linearConfiguration"]["stepPercent"], 30)?)
                    .min(1000),
                    _ => 1000,
                }
            };
            if !apply(db, ctx, service, internal, next, true)? {
                return Ok(());
            }
            internal["traffic"]["weight"] = json!(next);
            if next == 1000 {
                "POST_PRODUCTION_TRAFFIC_SHIFT"
            } else {
                "STEP_BAKE"
            }
        }
        "STEP_BAKE" => {
            let state = &internal["traffic"];
            let config = &state["configuration"];
            let minutes = if config["strategy"] == "CANARY" {
                &config["canaryConfiguration"]["canaryBakeTimeInMinutes"]
            } else {
                &config["linearConfiguration"]["stepBakeTimeInMinutes"]
            };
            if now()
                < state["stageAt"].as_f64().expect("stage time")
                    + 60.0 * minutes.as_u64().expect("bake time") as f64
            {
                return Ok(());
            }
            "PRE_PRODUCTION_TRAFFIC_SHIFT"
        }
        "POST_PRODUCTION_TRAFFIC_SHIFT" => "BAKE_TIME",
        "BAKE_TIME" => {
            let state = &internal["traffic"];
            let minutes = if state["source"].is_null() {
                0
            } else {
                state["configuration"]["bakeTimeInMinutes"]
                    .as_u64()
                    .unwrap_or(3)
            };
            if !ready
                || now() < state["stageAt"].as_f64().expect("stage time") + 60.0 * minutes as f64
            {
                return Ok(());
            }
            "CLEAN_UP"
        }
        _ => return Ok(()),
    };
    stage(&mut internal["traffic"], next);
    Ok(())
}

pub(super) fn launch(internal: &Value) -> bool {
    internal["traffic"]["stage"] != "PRE_SCALE_UP"
        && !internal["traffic"]["rollbackReason"].is_string()
}
pub(super) fn retain_source(service: &Value, internal: &Value) -> bool {
    configured(service)
        && internal["traffic"]["deployment"] == service["deployments"][0]["id"]
        && service["deployments"][0]["rolloutState"] != "COMPLETED"
        && (internal["traffic"]["stage"] != "CLEAN_UP"
            || service["deployments"][0]["rolloutState"] == "FAILED")
}

pub(super) fn rollback(
    db: &Connection,
    ctx: &Context,
    service: &mut Value,
    internal: &mut Value,
) -> Result<bool, Error> {
    let Some(reason) = internal["traffic"]["rollbackReason"]
        .as_str()
        .map(str::to_owned)
    else {
        return Ok(false);
    };
    if internal["rollbackDeployment"].is_string() {
        return Ok(false);
    }
    let source = internal["traffic"]["source"].clone();
    let failed = service["deployments"][0]["id"].clone();
    if source.is_null() {
        service["deployments"][0]["rolloutState"] = json!("FAILED");
        service["deployments"][0]["rolloutStateReason"] =
            json!("No completed service revision is available for rollback");
        internal["rollbackDeployment"] = failed;
        internal["rollbackStatus"] = json!("ROLLBACK_FAILED");
    } else {
        // Never stop or relabel candidate tasks until ELB acknowledges restoration.
        if !apply(db, ctx, service, internal, 0, false)? {
            return Ok(false);
        }
        let source_id = &source["deployments"][0]["id"];
        let entries = service["deployments"].as_array_mut().expect("deployments");
        let position = entries
            .iter()
            .position(|d| d["id"] == *source_id)
            .ok_or_else(|| Error::internal("Rollback source deployment was removed"))?;
        entries[0]["rolloutState"] = json!("FAILED");
        entries[0]["rolloutStateReason"] = json!(reason);
        entries[0]["status"] = json!("ACTIVE");
        entries[0]["desiredCount"] = json!(0);
        let mut previous = entries.remove(position);
        previous["status"] = json!("PRIMARY");
        entries.insert(0, previous);
        for field in [
            "taskDefinition",
            "launchType",
            "networkConfiguration",
            "platformVersion",
            "loadBalancers",
            "serviceRegistries",
            "capacityProviderStrategy",
        ] {
            if let Some(value) = source.get(field) {
                service[field] = value.clone();
            } else {
                service.as_object_mut().expect("service").remove(field);
            }
        }
        service["deployments"][0]["desiredCount"] = service["desiredCount"].clone();
        internal["rollbackDeployment"] = failed;
        internal["rollbackSource"] = source_id.clone();
        internal["rollbackStatus"] = json!("ROLLBACK_IN_PROGRESS");
        internal["traffic"]["deployment"] = source_id.clone();
        internal["traffic"]["alternate"] = json!(internal["traffic"]["alternate"] != true);
        internal["traffic"]["weight"] = json!(1000);
        internal["traffic"]["test"] = json!(true);
        internal["traffic"]["source"] = Value::Null;
        internal["traffic"]["rollbackReason"] = Value::Null;
        stage(&mut internal["traffic"], "CLEAN_UP");
        internal["pending"] = Value::Null;
        internal["retryAt"] = json!(0);
        internal["launchFailures"] = json!(0);
    }
    internal["rollbackReason"] = json!(reason);
    internal["rollbackAt"] = json!(now());
    Ok(true)
}

pub(super) fn control(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let id = required(input, "serviceDeploymentArn")?;
    let saved: Option<String> = db.query_row("SELECT document FROM ecs_service_deployments WHERE account=?1 AND region=?2 AND arn=?3", params![ctx.account,ctx.region,id], |r| r.get(0)).optional()?;
    let saved: Value = serde_json::from_str(&saved.ok_or_else(|| {
        Error::new(
            "ServiceDeploymentNotFoundException",
            "Service deployment does not exist",
        )
    })?)?;
    let (service, mut internal) = services::load(
        db,
        ctx,
        required(&saved, "clusterArn")?,
        required(&saved, "serviceArn")?,
    )?;
    if !configured(&service)
        || !matches!(
            service["deployments"][0]["rolloutState"].as_str(),
            Some("IN_PROGRESS" | "FAILED")
        )
        || service["status"] != "ACTIVE"
        || id
            != format!(
                "{}/{}",
                required(&service, "serviceArn")?.replacen(":service/", ":service-deployment/", 1),
                required(&service["deployments"][0], "id")?.trim_start_matches("ecs-svc/")
            )
    {
        return Err(Error::new(
            "ConflictException",
            "The service deployment is not active",
        ));
    }
    if action == "StopServiceDeployment" {
        if input.get("stopType").is_some_and(|v| v != "ROLLBACK") {
            return Err(invalid("stopType must be ROLLBACK"));
        }
        internal["traffic"]["rollbackReason"] =
            json!("Rollback requested with StopServiceDeployment");
    } else {
        let choice = input
            .get("action")
            .map_or(Ok("CONTINUE"), |_| required(input, "action"))?;
        if !matches!(choice, "CONTINUE" | "ROLLBACK") {
            return Err(invalid("Invalid pause action"));
        }
        let hook_id = required(input, "hookId")?;
        let stage = required(&internal["traffic"], "stage")?.to_owned();
        let hook = internal["traffic"]["hooks"]
            .as_array_mut()
            .into_iter()
            .flatten()
            .find(|v| v["hookId"] == hook_id)
            .ok_or_else(|| invalid("The pause hook is not active in this lifecycle stage"))?;
        if hook["status"] != "AWAITING_ACTION" || now() >= hook["expiresAt"].as_f64().unwrap_or(0.0)
        {
            return Err(Error::new(
                "ConflictException",
                "The pause hook was already completed or expired",
            ));
        }
        hook["status"] = json!(if choice == "CONTINUE" {
            "SUCCEEDED"
        } else {
            "FAILED"
        });
        events::emit(db, ctx, &service, &stage, hook)?;
        if choice == "ROLLBACK" {
            internal["traffic"]["rollbackReason"] =
                json!("Rollback requested by a deployment pause hook");
        }
    }
    if internal["traffic"]["rollbackReason"].is_string() {
        // A prior request might have reached ELB before its acknowledgement was
        // lost. Always send an ordered restoration, even if our last receipt was 0%.
        internal["trafficPending"] = Value::Null;
        internal["traffic"]["applied"] = Value::Null;
    }
    services::save(db, ctx, &service, &internal)?;
    Ok(json!({"serviceDeploymentArn":id}))
}

pub(super) fn record(
    db: &Connection,
    ctx: &Context,
    service: &Value,
    internal: &Value,
) -> Result<(), Error> {
    let state = &internal["traffic"];
    for (deployment, rollback) in [
        (&state["deployment"], false),
        (&internal["rollbackDeployment"], true),
    ] {
        let Some(deployment) = deployment.as_str() else {
            continue;
        };
        let id = format!(
            "{}/{}",
            required(service, "serviceArn")?.replacen(":service/", ":service-deployment/", 1),
            deployment.trim_start_matches("ecs-svc/")
        );
        let row: Option<String> = db.query_row("SELECT document FROM ecs_service_deployments WHERE account=?1 AND region=?2 AND arn=?3", params![ctx.account,ctx.region,id], |r| r.get(0)).optional()?;
        let Some(row) = row else {
            continue;
        };
        let mut doc: Value = serde_json::from_str(&row)?;
        let previous = doc.clone();
        if rollback {
            doc["status"] = internal["rollbackStatus"].clone();
            doc["statusReason"] = internal["rollbackReason"].clone();
            doc["rollback"] =
                json!({"reason":internal["rollbackReason"],"startedAt":internal["rollbackAt"]});
            if let Some(source) = internal["rollbackSource"].as_str() {
                doc["rollback"]["serviceRevisionArn"] = json!(format!(
                    "{}/{}",
                    required(service, "serviceArn")?.replacen(":service/", ":service-revision/", 1),
                    source.trim_start_matches("ecs-svc/")
                ));
                doc["targetServiceRevision"]["requestedProductionTrafficWeight"] = json!(0);
                doc["targetServiceRevision"]["requestedTestTrafficWeight"] = json!(0);
                let restored_arn = doc["rollback"]["serviceRevisionArn"].clone();
                for revision in doc["sourceServiceRevisions"].as_array_mut().into_iter().flatten() {
                    let restored = revision["arn"] == restored_arn;
                    revision["requestedProductionTrafficWeight"] = json!(if restored { 100 } else { 0 });
                    revision["requestedTestTrafficWeight"] = json!(if restored { 100 } else { 0 });
                }
            }
            if internal["rollbackStatus"] == "ROLLBACK_IN_PROGRESS" {
                doc.as_object_mut()
                    .expect("deployment")
                    .remove("finishedAt");
                doc.as_object_mut().expect("deployment").remove("stoppedAt");
            } else if doc.get("finishedAt").is_none() {
                doc["finishedAt"] = json!(now());
            }
        } else if matches!(
            doc["status"].as_str(),
            Some("IN_PROGRESS" | "SUCCESSFUL" | "STOPPED")
        ) {
            doc["lifecycleStage"] = if state["stage"] == "STEP_BAKE" {
                json!("PRODUCTION_TRAFFIC_SHIFT")
            } else {
                state["stage"].clone()
            };
            doc["lifecycleHookDetails"] = state["hooks"].as_array().map_or(json!([]), |v| json!(v));
            let percent = state["weight"].as_u64().unwrap_or(0) as f64 / 10.0;
            doc["targetServiceRevision"]["requestedProductionTrafficWeight"] = json!(percent);
            doc["targetServiceRevision"]["requestedTestTrafficWeight"] =
                json!(if state["test"] == true { 100 } else { 0 });
            for source in doc["sourceServiceRevisions"]
                .as_array_mut()
                .into_iter()
                .flatten()
            {
                source["requestedProductionTrafficWeight"] = json!(100.0 - percent);
                source["requestedTestTrafficWeight"] = json!(if state["test"] == true { 0 } else { 100 });
            }
        }
        if doc != previous {
            doc["updatedAt"] = json!(now());
            db.execute("UPDATE ecs_service_deployments SET document=?1 WHERE account=?2 AND region=?3 AND arn=?4", params![doc.to_string(),ctx.account,ctx.region,id])?;
        }
    }
    Ok(())
}

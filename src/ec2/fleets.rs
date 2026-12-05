use super::*;
use std::sync::Arc;

pub(super) fn handles(action: &str) -> bool {
    matches!(
        action,
        "CreateFleet" | "DescribeFleets" | "DeleteFleets" | "ModifyFleet"
    )
}

// Called under ec2_operations for mutations, just like launch templates.
pub(super) async fn handle(
    app: &Arc<App>,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let input = normalized(input);
    match action {
        "CreateFleet" => create(app, ctx, &input).await,
        "DescribeFleets" => describe(&*app.store.lock()?, ctx, &input),
        "DeleteFleets" => delete(app, ctx, &input).await,
        "ModifyFleet" => modify(&*app.store.lock()?, ctx, &input),
        _ => unreachable!(),
    }
}

fn normalized(input: &Value) -> Value {
    Value::Object(
        input
            .as_object()
            .into_iter()
            .flatten()
            .filter(|(key, _)| {
                !matches!(
                    key.as_str(),
                    "Action"
                        | "Version"
                        | "Signature"
                        | "SignatureMethod"
                        | "SignatureVersion"
                        | "AWSAccessKeyId"
                        | "SecurityToken"
                        | "Timestamp"
                        | "Expires"
                ) && !key.starts_with("X-Amz-")
            })
            .map(|(key, value)| {
                (
                    key.replacen("LaunchTemplateConfigs.", "LaunchTemplateConfig.", 1)
                        .replacen("TagSpecifications.", "TagSpecification.", 1),
                    value.clone(),
                )
            })
            .collect(),
    )
}

fn plans(db: &Connection, ctx: &Context, input: &Value) -> Result<Vec<Value>, Error> {
    if input["Type"].as_str().unwrap_or("instant") != "instant" {
        return Err(invalid(
            "Only instant fleets are supported for local EC2 launches",
        ));
    }
    let lifecycle = input["TargetCapacitySpecification.DefaultTargetCapacityType"]
        .as_str()
        .unwrap_or("on-demand");
    if !matches!(lifecycle, "on-demand" | "spot") {
        return Err(invalid(
            "DefaultTargetCapacityType must be on-demand or spot",
        ));
    }
    required(input, "TargetCapacitySpecification.TotalTargetCapacity")?
        .parse::<usize>()
        .ok()
        .filter(|n| *n > 0 && *n <= i32::MAX as usize)
        .ok_or_else(|| invalid("TotalTargetCapacity must be positive"))?;
    // Do not silently accept scheduling, pricing, weighting or capacity maintenance.
    for (key, value) in input.as_object().into_iter().flatten() {
        if matches!(
            key.as_str(),
            "Type"
                | "ClientToken"
                | "Context"
                | "DryRun"
                | "TargetCapacitySpecification.TotalTargetCapacity"
                | "TargetCapacitySpecification.DefaultTargetCapacityType"
        ) || key.starts_with("TagSpecification.")
            || key.starts_with("LaunchTemplateConfig.")
        {
            continue;
        }
        if key == "TargetCapacitySpecification.TargetCapacityUnitType" && value == "units" {
            continue;
        }
        if matches!(
            key.as_str(),
            "ReplaceUnhealthyInstances" | "TerminateInstancesWithExpiration"
        ) && value == "false"
        {
            continue;
        }
        if matches!(
            key.as_str(),
            "TargetCapacitySpecification.OnDemandTargetCapacity"
                | "TargetCapacitySpecification.SpotTargetCapacity"
        ) && value == "0"
        {
            continue;
        }
        return Err(Error::unsupported(key));
    }
    let configs = indexed(input, "LaunchTemplateConfig");
    if configs.is_empty() {
        return Err(Error::new(
            "MissingParameter",
            "LaunchTemplateConfigs is required",
        ));
    }
    if configs.len() > 50 {
        return Err(invalid(
            "At most 50 launch template configurations are allowed",
        ));
    }
    let mut result = Vec::new();
    for config in configs {
        let mut request = json!({"MinCount":"1","MaxCount":"1"});
        for (key, value) in config.as_object().into_iter().flatten() {
            if let Some(field) = key.strip_prefix("LaunchTemplateSpecification.") {
                request[format!("LaunchTemplate.{field}")] = value.clone();
            } else if !key.starts_with("Overrides.") {
                return Err(Error::unsupported(key));
            }
        }
        if request["LaunchTemplate.LaunchTemplateId"].is_null()
            && request["LaunchTemplate.LaunchTemplateName"].is_null()
        {
            return Err(Error::new(
                "MissingParameter",
                "LaunchTemplateSpecification is required",
            ));
        }
        for (key, value) in input
            .as_object()
            .into_iter()
            .flatten()
            .filter(|(k, _)| k.starts_with("TagSpecification."))
        {
            request[key] = value.clone();
        }
        let (base, template) = templates::resolve(db, ctx, &request)?;
        let mut overrides = indexed(&config, "Overrides");
        if overrides.is_empty() {
            overrides.push(json!({}));
        }
        if overrides.len() > 300 {
            return Err(invalid(
                "At most 300 overrides are allowed per launch template",
            ));
        }
        for changes in overrides {
            let mut request = base.clone();
            for key in changes
                .as_object()
                .into_iter()
                .flatten()
                .map(|(k, _)| k.as_str())
            {
                if !matches!(
                    key,
                    "ImageId" | "InstanceType" | "SubnetId" | "AvailabilityZone"
                ) {
                    return Err(Error::unsupported(key));
                }
            }
            for key in ["ImageId", "InstanceType"] {
                if let Some(v) = changes.get(key) {
                    request[key] = v.clone();
                }
                required(&request, key)?;
            }
            if let Some(subnet) = changes.get("SubnetId") {
                let interface_key = request.as_object().unwrap().iter().find_map(|(k, v)| {
                    (k.starts_with("NetworkInterface.") && k.ends_with(".DeviceIndex") && v == "0")
                        .then(|| k.trim_end_matches("DeviceIndex").to_owned())
                });
                request
                    [interface_key.map_or_else(|| "SubnetId".into(), |k| format!("{k}SubnetId"))] =
                    subnet.clone();
                request
                    .as_object_mut()
                    .unwrap()
                    .remove("Placement.AvailabilityZone");
            }
            if let Some(zone) = changes.get("AvailabilityZone") {
                request["Placement.AvailabilityZone"] = zone.clone();
            }
            if lifecycle == "spot" {
                let spec = reservations::specification(&request)?;
                if spec["capacityReservationTarget"].is_object()
                    || spec["capacityReservationPreference"] == "capacity-reservations-only"
                {
                    return Err(invalid("Spot instances cannot use capacity reservations"));
                }
                request["CapacityReservationSpecification.CapacityReservationPreference"] =
                    json!("none");
            }
            let subnet = request["SubnetId"].as_str().or_else(|| {
                request.as_object().unwrap().iter().find_map(|(k, v)| {
                    (k.starts_with("NetworkInterface.") && k.ends_with(".SubnetId"))
                        .then(|| v.as_str())
                        .flatten()
                })
            });
            let response = json!({"launchTemplateSpecification":template,"overrides":{
                "imageId":request["ImageId"],"instanceType":request["InstanceType"],"subnetId":subnet,
                "availabilityZone":request["Placement.AvailabilityZone"]}});
            result.push(json!({"request":request,"template":template,"lifecycle":lifecycle,"response":response}));
        }
    }
    Ok(result)
}

fn attributes(db: &Connection, ctx: &Context, id: &str) -> Result<Value, Error> {
    let value: String = db.query_row("SELECT attributes FROM ec2_resources WHERE account=?1 AND region=?2 AND kind='fleet' AND id=?3",
        params![ctx.account,ctx.region,id], |row|row.get(0))?;
    Ok(serde_json::from_str(&value)?)
}

fn checkpoint(app: &App, ctx: &Context, fleet: &Value, attrs: &Value) -> Result<(), Error> {
    let mut db = app.store.lock()?;
    let tx = db.transaction()?;
    let id = required(fleet, "fleetId")?;
    save(&tx, ctx, "fleet", id, fleet)?;
    tx.execute("UPDATE ec2_resources SET attributes=?1 WHERE account=?2 AND region=?3 AND kind='fleet' AND id=?4",
        params![attrs.to_string(),ctx.account,ctx.region,id])?;
    tx.commit()?;
    Ok(())
}

async fn create(app: &Arc<App>, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let previous = {
        let db = app.store.lock()?;
        let token = input["ClientToken"].as_str();
        if token.is_some_and(|v| v.is_empty() || v.len() > 64 || !v.is_ascii()) {
            return Err(invalid("ClientToken must contain 1–64 ASCII characters"));
        }
        db.query_row("SELECT id FROM ec2_resources WHERE account=?1 AND region=?2 AND kind='fleet' AND json_extract(attributes,'$.request.ClientToken')=?3",
            params![ctx.account,ctx.region,token], |row|row.get::<_,String>(0)).optional()?
    };
    if let Some(id) = previous {
        let attrs = attributes(&*app.store.lock()?, ctx, &id)?;
        if attrs["request"] != *input {
            return Err(Error::new(
                "IdempotentParameterMismatch",
                "Client token was used with different fleet parameters",
            ));
        }
        let result = advance(app, ctx, &id).await?;
        // Deleting a failed fleet must not turn its creation receipt into success.
        if attrs["error"].is_object() {
            return Err(failure(&attrs));
        }
        return Ok(result);
    }
    let plans = plans(&*app.store.lock()?, ctx, &input)?;
    let tag_set = tags(&input, "fleet")?;
    if input["DryRun"] == "true" {
        let mut error = Error::new(
            "DryRunOperation",
            "Request would have succeeded, but DryRun flag is set",
        );
        error.status = StatusCode::PRECONDITION_FAILED;
        return Err(error);
    }
    let id = new_id("fleet");
    let count = required(&input, "TargetCapacitySpecification.TotalTargetCapacity")?
        .parse::<usize>()
        .unwrap();
    let lifecycle = input["TargetCapacitySpecification.DefaultTargetCapacityType"]
        .as_str()
        .unwrap_or("on-demand");
    let configs: Vec<Value> = indexed(&input, "LaunchTemplateConfig")
        .iter()
        .map(|config| {
            let mut spec = json!({});
            for (from, to) in [
                ("LaunchTemplateId", "launchTemplateId"),
                ("LaunchTemplateName", "launchTemplateName"),
                ("Version", "version"),
            ] {
                if let Some(v) = config.get(format!("LaunchTemplateSpecification.{from}")) {
                    spec[to] = v.clone();
                }
            }
            let overrides: Vec<Value> = indexed(config, "Overrides")
                .iter()
                .map(|value| {
                    let mut result = json!({});
                    for (from, to) in [
                        ("InstanceType", "instanceType"),
                        ("ImageId", "imageId"),
                        ("SubnetId", "subnetId"),
                        ("AvailabilityZone", "availabilityZone"),
                    ] {
                        if let Some(v) = value.get(from) {
                            result[to] = v.clone();
                        }
                    }
                    result
                })
                .collect();
            json!({"launchTemplateSpecification":spec,"overrides":overrides})
        })
        .collect();
    let fleet = json!({"fleetId":id,"type":"instant","fleetState":"submitted","activityStatus":"pending_fulfillment",
        "createTime":chrono::Utc::now().to_rfc3339(),"tagSet":tag_set,"clientToken":input["ClientToken"],"context":input["Context"],
        "launchTemplateConfigs":configs,"targetCapacitySpecification":{"totalTargetCapacity":count,"defaultTargetCapacityType":lifecycle,
            "onDemandTargetCapacity":0,"spotTargetCapacity":0,"targetCapacityUnitType":input["TargetCapacitySpecification.TargetCapacityUnitType"]},
        "fulfilledCapacity":0,"fulfilledOnDemandCapacity":0,"replaceUnhealthyInstances":false,"terminateInstancesWithExpiration":false});
    let attrs = json!({"request":input,"plans":plans,"phase":"launching","count":count});
    checkpoint(app, ctx, &fleet, &attrs)?;
    advance(app, ctx, &id).await
}

fn members(db: &Connection, ctx: &Context, id: &str) -> Result<Vec<Value>, Error> {
    let mut stmt = db.prepare("SELECT document FROM ec2_resources WHERE account=?1 AND region=?2 AND kind='instance' AND json_extract(attributes,'$.fleetId')=?3 ORDER BY json_extract(attributes,'$.fleetIndex')")?;
    stmt.query_map(params![ctx.account, ctx.region, id], |row| {
        row.get::<_, String>(0)
    })?
    .map(|r| Ok(serde_json::from_str(&r?)?))
    .collect()
}

async fn advance(app: &Arc<App>, ctx: &Context, id: &str) -> Result<Value, Error> {
    let (mut fleet, mut attrs) = {
        let db = app.store.lock()?;
        (load(&db, ctx, "fleet", id)?, attributes(&db, ctx, id)?)
    };
    if attrs["phase"] == "launching" {
        let plans = attrs["plans"]
            .as_array()
            .ok_or_else(|| Error::internal("Missing fleet launch plans"))?
            .clone();
        let mut groups: Vec<Value> = Vec::new();
        for index in 0..attrs["count"].as_u64().unwrap_or(0) as usize {
            let plan = &plans[index % plans.len()];
            match instances::run_fleet(app, ctx, id, index, plan).await {
                Ok(instance) => {
                    let mut launch = plan["response"].clone();
                    launch["overrides"]["subnetId"] = instance["subnetId"].clone();
                    launch["overrides"]["availabilityZone"] =
                        instance["placement"]["availabilityZone"].clone();
                    if let Some(group) = groups
                        .iter_mut()
                        .find(|g| g["launchTemplateAndOverrides"] == launch)
                    {
                        group["instanceIds"]
                            .as_array_mut()
                            .unwrap()
                            .push(instance["instanceId"].clone());
                    } else {
                        groups.push(json!({"instanceIds":[instance["instanceId"]],"instanceType":instance["instanceType"],
                            "availabilityZone":instance["placement"]["availabilityZone"],"subnetId":instance["subnetId"],
                            "lifecycle":plan["lifecycle"],"launchTemplateAndOverrides":launch}));
                    }
                }
                Err(error) => {
                    attrs["phase"] = json!("rollback");
                    attrs["error"] = json!({"code":error.code,"message":error.message,"status":error.status.as_u16()});
                    fleet["fleetState"] = json!("failed");
                    fleet["activityStatus"] = json!("error");
                    checkpoint(app, ctx, &fleet, &attrs)?;
                    break;
                }
            }
        }
        if attrs["phase"] == "launching" {
            attrs["phase"] = json!("complete");
            attrs["response"] = json!({"fleetId":id,"fleetInstanceSet":groups});
            fleet["fleetState"] = json!("active");
            fleet["activityStatus"] = json!("fulfilled");
            fleet["fulfilledCapacity"] = attrs["count"].clone();
            fleet["fulfilledOnDemandCapacity"] = if fleet["targetCapacitySpecification"]["defaultTargetCapacityType"]
                == "on-demand"
            {
                attrs["count"].clone()
            } else {
                json!(0)
            };
            fleet["fleetInstanceSet"] = json!(groups);
            checkpoint(app, ctx, &fleet, &attrs)?;
        }
    }
    if attrs["phase"] == "rollback" || attrs["phase"] == "deleting" {
        let rollback = attrs["phase"] == "rollback";
        let rows = members(&*app.store.lock()?, ctx, id)?;
        let mut failures = Vec::new();
        for instance in rows {
            if instance["instanceState"]["name"] == "terminated" {
                continue;
            }
            let iid = required(&instance, "instanceId")?;
            let result = if rollback {
                instances::rollback_launch(app, ctx, iid).await
            } else {
                instances::transition_locked(
                    app,
                    ctx,
                    "TerminateInstances",
                    &json!({"InstanceId.1":iid,"Force":"true"}),
                )
                .await
                .map(|_| ())
            };
            if let Err(error) = result {
                tracing::warn!(%id,%iid,%error,"Fleet instance cleanup will retry");
                failures.push(iid.to_owned());
            }
        }
        if failures.is_empty() {
            attrs["phase"] = json!(if rollback { "failed" } else { "deleted" });
            if !rollback {
                fleet["fleetState"] = json!("deleted");
            }
            checkpoint(app, ctx, &fleet, &attrs)?;
        } else {
            let mut error = failure(&attrs);
            error.message += &format!(
                " {} incomplete for instance(s): {}",
                if rollback {
                    "CreateFleet rollback"
                } else {
                    "Fleet cleanup"
                },
                failures.join(", ")
            );
            return Err(error);
        }
    }
    if attrs["phase"] == "failed" {
        return Err(failure(&attrs));
    }
    Ok(attrs["response"].clone())
}

fn failure(attrs: &Value) -> Error {
    let mut error = Error::new(
        attrs["error"]["code"].as_str().unwrap_or("InternalError"),
        attrs["error"]["message"]
            .as_str()
            .unwrap_or("Fleet cleanup is pending"),
    );
    error.status = attrs["error"]["status"]
        .as_u64()
        .and_then(|s| StatusCode::from_u16(s as u16).ok())
        .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    error
}

// Recovery runs under ec2_operations. The ordinary instance worker must not boot
// a member whose fleet has committed rollback intent, even after a cleanup failure.
pub(super) fn owns_recovery(db: &Connection, ctx: &Context, attrs: &Value) -> Result<bool, Error> {
    let Some(id) = attrs["fleetId"].as_str() else {
        return Ok(false);
    };
    let fleet = attributes(db, ctx, id)?;
    Ok(matches!(
        fleet["phase"].as_str(),
        Some("launching" | "rollback" | "deleting")
    ))
}

pub(super) async fn reconcile(app: &Arc<App>) -> Result<(), Error> {
    let rows = {
        let db = app.store.lock()?;
        let mut stmt = db.prepare("SELECT account,region,id FROM ec2_resources WHERE kind='fleet' AND json_extract(attributes,'$.phase') IN ('launching','rollback','deleting')")?;
        stmt.query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    for (account, region, id) in rows {
        let ctx = Context {
            account,
            region,
            endpoint: app.endpoint.clone(),
            identity: None,
            access_key: String::new(),
        };
        if let Err(error) = advance(app, &ctx, &id).await {
            tracing::warn!(%id,%error,"EC2 fleet recovery");
        }
    }
    Ok(())
}

fn describe(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
    let rows = super::selected(db, ctx, "fleet", "FleetId", input)?;
    let limit = input["MaxResults"]
        .as_str()
        .unwrap_or("1000")
        .parse::<usize>()
        .ok()
        .filter(|n| (1..=1000).contains(n))
        .ok_or_else(|| invalid("MaxResults must be between 1 and 1000"))?;
    let mut query = input.clone();
    query.as_object_mut().unwrap().remove("NextToken");
    query.as_object_mut().unwrap().remove("MaxResults");
    let scope =
        json!({"account":ctx.account,"region":ctx.region,"action":"DescribeFleets","query":query});
    let offset = if let Some(token) = input["NextToken"].as_str() {
        let bad = || Error::new("InvalidNextToken", "Invalid fleet continuation token");
        let cursor: Value =
            serde_json::from_slice(&URL_SAFE_NO_PAD.decode(token).map_err(|_| bad())?)
                .map_err(|_| bad())?;
        if cursor["scope"] != scope {
            return Err(bad());
        }
        cursor["offset"]
            .as_u64()
            .and_then(|n| usize::try_from(n).ok())
            .filter(|n| *n > 0 && *n <= rows.len())
            .ok_or_else(bad)?
    } else {
        0
    };
    let end = (offset + limit).min(rows.len());
    let mut result = json!({"fleetSet":rows[offset..end]});
    if end < rows.len() {
        result["nextToken"] =
            json!(URL_SAFE_NO_PAD.encode(json!({"scope":scope,"offset":end}).to_string()));
    }
    Ok(result)
}

// Terraform sends ModifyFleet when reconciling its local terminate_instances
// preference after import. An unchanged instant fleet needs no capacity operation.
fn modify(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let id = required(input, "FleetId")?;
    let fleet = load(db, ctx, "fleet", id)?;
    let attrs = attributes(db, ctx, id)?;
    if attrs["phase"] != "complete" {
        return Err(Error::new("IncorrectState", "The fleet is not active"));
    }
    for (key, value) in input.as_object().into_iter().flatten() {
        if matches!(key.as_str(), "FleetId" | "ClientToken" | "DryRun") {
            continue;
        }
        if key.starts_with("LaunchTemplateConfig.") {
            continue;
        }
        if key == "TargetCapacitySpecification.TotalTargetCapacity" {
            if value.as_str().and_then(|v| v.parse::<u64>().ok()) == attrs["count"].as_u64() {
                continue;
            }
        } else if key == "Context" && *value == fleet["context"] {
            continue;
        }
        return Err(Error::unsupported(
            "Changing an instant fleet configuration",
        ));
    }
    let configs = indexed(input, "LaunchTemplateConfig");
    if !configs.is_empty() && configs != indexed(&attrs["request"], "LaunchTemplateConfig") {
        return Err(Error::unsupported(
            "Changing an instant fleet launch template",
        ));
    }
    if input["DryRun"] == "true" {
        let mut error = Error::new(
            "DryRunOperation",
            "Request would have succeeded, but DryRun flag is set",
        );
        error.status = StatusCode::PRECONDITION_FAILED;
        return Err(error);
    }
    Ok(json!({"return":true}))
}

async fn delete(app: &Arc<App>, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let ids = values(input, "FleetId");
    if ids.is_empty() {
        return Err(invalid("FleetIds is required"));
    }
    let terminate = boolean(required(input, "TerminateInstances")?)?;
    if input["DryRun"] == "true" {
        let mut error = Error::new(
            "DryRunOperation",
            "Request would have succeeded, but DryRun flag is set",
        );
        error.status = StatusCode::PRECONDITION_FAILED;
        return Err(error);
    }
    let mut successful = Vec::new();
    let mut unsuccessful = Vec::new();
    for id in ids {
        let record = {
            let db = app.store.lock()?;
            load(&db, ctx, "fleet", &id).and_then(|f| Ok((f, attributes(&db, ctx, &id)?)))
        };
        let (mut fleet, mut attrs) = match record {
            Ok(record) => record,
            Err(e) if e.code == "InvalidFleetId.NotFound" => {
                unsuccessful
                    .push(json!({"fleetId":id,"error":{"code":e.code,"message":e.message}}));
                continue;
            }
            Err(e) => return Err(e),
        };
        if matches!(attrs["phase"].as_str(), Some("launching" | "rollback")) {
            unsuccessful.push(json!({"fleetId":id,"error":{"code":"IncorrectState","message":"Fleet admission or rollback is in progress"}}));
            continue;
        }
        let previous = fleet["fleetState"].clone();
        if attrs["phase"] != "deleted" {
            attrs["phase"] = json!(if terminate { "deleting" } else { "deleted" });
            let retained = members(&*app.store.lock()?, ctx, &id)?
                .iter()
                .any(|instance| instance["instanceState"]["name"] != "terminated");
            fleet["fleetState"] = json!(if terminate {
                "deleted_terminating"
            } else if retained {
                "deleted_running"
            } else {
                "deleted"
            });
            checkpoint(app, ctx, &fleet, &attrs)?;
            if terminate {
                advance(app, ctx, &id).await?;
                fleet = load(&*app.store.lock()?, ctx, "fleet", &id)?;
            }
        }
        successful.push(json!({"fleetId":id,"previousFleetState":previous,"currentFleetState":fleet["fleetState"]}));
    }
    Ok(json!({"successfulFleetDeletionSet":successful,"unsuccessfulFleetDeletionSet":unsuccessful}))
}

#[cfg(test)]
mod tests;

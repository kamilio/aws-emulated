use super::*;

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if action == "ListServiceDeployments" {
        let cluster = cluster(
            db,
            ctx,
            input
                .get("cluster")
                .map_or(Ok("default"), |_| required(input, "cluster"))?,
        )?;
        let (service, _) = services::load(
            db,
            ctx,
            required(&cluster, "clusterArn")?,
            required(input, "service")?,
        )?;
        let statuses = input
            .get("status")
            .map(|v| strings(v, 9))
            .transpose()?
            .unwrap_or_default();
        if statuses.iter().any(|v| {
            ![
                "PENDING",
                "SUCCESSFUL",
                "STOPPED",
                "STOP_REQUESTED",
                "IN_PROGRESS",
                "ROLLBACK_REQUESTED",
                "ROLLBACK_IN_PROGRESS",
                "ROLLBACK_SUCCESSFUL",
                "ROLLBACK_FAILED",
            ]
            .contains(&v.as_str())
        }) {
            return Err(invalid("Invalid service deployment status"));
        }
        let mut before = None;
        let mut after = None;
        if let Some(filter) = input.get("createdAt") {
            if !filter.is_object() {
                return Err(invalid("Invalid createdAt filter"));
            }
            for (key, target) in [("before", &mut before), ("after", &mut after)] {
                if let Some(value) = filter.get(key) {
                    *target = Some(
                        value
                            .as_f64()
                            .ok_or_else(|| invalid("Invalid deployment timestamp"))?,
                    );
                }
            }
        }
        if before.zip(after).is_some_and(|(b, a)| a > b) {
            return Err(invalid("createdAt.after exceeds before"));
        }
        let mut stmt = db.prepare("SELECT document FROM ecs_service_deployments WHERE account=?1 AND region=?2 AND service=?3 ORDER BY json_extract(document,'$.createdAt') DESC,arn")?;
        let rows = stmt
            .query_map(
                params![ctx.account, ctx.region, required(&service, "serviceArn")?],
                |r| r.get::<_, String>(0),
            )?
            .collect::<Result<Vec<_>, _>>()?;
        let mut values = vec![];
        for row in rows {
            let doc: Value = serde_json::from_str(&row)?;
            if !statuses.is_empty() && !statuses.iter().any(|v| doc["status"] == *v) {
                continue;
            }
            let created = doc["createdAt"].as_f64().unwrap_or(0.0);
            if before.is_some_and(|b| created > b) || after.is_some_and(|a| created < a) {
                continue;
            }
            let mut brief = json!({"targetServiceRevisionArn":doc["targetServiceRevision"]["arn"]});
            for key in [
                "serviceDeploymentArn",
                "serviceArn",
                "clusterArn",
                "startedAt",
                "createdAt",
                "finishedAt",
                "status",
                "statusReason",
            ] {
                if let Some(value) = doc.get(key) {
                    brief[key] = value.clone();
                }
            }
            values.push(brief);
        }
        return page(ctx, action, input, "serviceDeployments", values);
    }
    let revisions = action == "DescribeServiceRevisions";
    let names = strings(
        &input[if revisions {
            "serviceRevisionArns"
        } else {
            "serviceDeploymentArns"
        }],
        20,
    )?;
    if names.is_empty() {
        return Err(invalid("At least one ARN is required"));
    }
    let mut values = vec![];
    let mut failures = vec![];
    for name in names {
        let saved: Option<String> = if revisions {
            db.query_row("SELECT revision FROM ecs_service_deployments WHERE account=?1 AND region=?2 AND json_extract(revision,'$.serviceRevisionArn')=?3", params![ctx.account, ctx.region, name], |r| r.get(0)).optional()?
        } else {
            db.query_row("SELECT document FROM ecs_service_deployments WHERE account=?1 AND region=?2 AND arn=?3", params![ctx.account, ctx.region, name], |r| r.get(0)).optional()?
        };
        if let Some(saved) = saved {
            values.push(serde_json::from_str::<Value>(&saved)?);
        } else {
            failures.push(json!({"arn":name,"reason":"MISSING"}));
        }
    }
    Ok(
        json!({if revisions { "serviceRevisions" } else { "serviceDeployments" }:values,"failures":failures}),
    )
}

pub(super) fn revision_arn(service: &Value, deployment: &Value) -> Result<String, Error> {
    Ok(format!(
        "{}/{}",
        required(service, "serviceArn")?.replacen(":service/", ":service-revision/", 1),
        required(deployment, "id")?
            .strip_prefix("ecs-svc/")
            .ok_or_else(|| invalid("Invalid deployment ID"))?
    ))
}
fn summary(service: &Value, deployment: &Value) -> Result<Value, Error> {
    Ok(
        json!({"arn":revision_arn(service, deployment)?,"requestedTaskCount":deployment["desiredCount"],"runningTaskCount":deployment["runningCount"],"pendingTaskCount":deployment["pendingCount"]}),
    )
}

pub(super) fn record(db: &Connection, ctx: &Context, service: &Value) -> Result<(), Error> {
    let active = service["deployments"].as_array().expect("deployments");
    for deployment in active {
        let revision_id = revision_arn(service, deployment)?;
        let id = revision_id.replacen(":service-revision/", ":service-deployment/", 1);
        let saved: Option<String> = db
            .query_row(
                "SELECT document FROM ecs_service_deployments WHERE arn=?1",
                [&id],
                |r| r.get(0),
            )
            .optional()?;
        let mut doc = match saved {
            Some(saved) => serde_json::from_str::<Value>(&saved)?,
            None => {
                let mut revision = json!({"serviceRevisionArn":revision_id,"serviceArn":service["serviceArn"],"clusterArn":service["clusterArn"],"createdAt":deployment["createdAt"],"taskDefinition":deployment["taskDefinition"]});
                for key in ["launchType", "networkConfiguration", "platformVersion"] {
                    if let Some(value) = deployment.get(key) {
                        revision[key] = value.clone();
                    }
                }
                for key in [
                    "loadBalancers",
                    "serviceRegistries",
                    "capacityProviderStrategy",
                ] {
                    revision[key] = service[key].clone();
                }
                if let Some(connectors) = service.get("gatewayConnectors") {
                    revision["gatewayConnectors"] = connectors.clone();
                    revision["ecsManagedResources"] = json!({"gatewayConnections":service["gatewayConnections"]});
                }
                let sources = active
                    .iter()
                    .filter(|v| v["id"] != deployment["id"])
                    .map(|v| summary(service, v))
                    .collect::<Result<Vec<_>, _>>()?;
                let doc = json!({"serviceDeploymentArn":id,"serviceArn":service["serviceArn"],"clusterArn":service["clusterArn"],"createdAt":deployment["createdAt"],"startedAt":deployment["createdAt"],"updatedAt":deployment["createdAt"],"status":"IN_PROGRESS","statusReason":"Starting service tasks","deploymentConfiguration":service["deploymentConfiguration"],"targetServiceRevision":summary(service, deployment)?,"sourceServiceRevisions":sources});
                db.execute("INSERT INTO ecs_service_deployments(account,region,service,arn,document,revision) VALUES (?1,?2,?3,?4,?5,?6)", params![ctx.account, ctx.region, required(service, "serviceArn")?, id, doc.to_string(), revision.to_string()])?;
                doc
            }
        };
        // Completed deployment history is immutable; later scaling and task
        // replacement belong to the service's ongoing scheduling activity.
        if doc["status"] != "IN_PROGRESS" {
            continue;
        }
        let before = doc.clone();
        doc["targetServiceRevision"] = summary(service, deployment)?;
        for source in doc["sourceServiceRevisions"]
            .as_array_mut()
            .expect("sources")
        {
            if let Some(previous) = active
                .iter()
                .find(|v| revision_arn(service, v).is_ok_and(|id| source["arn"] == id))
            {
                *source = summary(service, previous)?;
            } else {
                for key in ["requestedTaskCount", "runningTaskCount", "pendingTaskCount"] {
                    source[key] = json!(0);
                }
            }
        }
        if deployment["rolloutState"] == "FAILED" {
            doc["status"] = json!("STOPPED");
            doc["statusReason"] = deployment["rolloutStateReason"].clone();
            doc["stoppedAt"] = json!(now());
            doc["finishedAt"] = doc["stoppedAt"].clone();
        } else if deployment["status"] != "PRIMARY" || service["status"] != "ACTIVE" {
            doc["status"] = json!("STOPPED");
            doc["statusReason"] = json!("Deployment superseded or service deleted");
            doc["stoppedAt"] = json!(now());
            doc["finishedAt"] = doc["stoppedAt"].clone();
        } else if deployment["rolloutState"] == "COMPLETED" {
            doc["status"] = json!("SUCCESSFUL");
            doc["statusReason"] = json!("Service has reached a steady state");
            doc["finishedAt"] = json!(now());
        }
        if doc != before {
            doc["updatedAt"] = json!(now());
            db.execute(
                "UPDATE ecs_service_deployments SET document=?1 WHERE arn=?2",
                params![doc.to_string(), id],
            )?;
        }
    }
    Ok(())
}

//! EC2 and Auto Scaling resources owned by real managed Kubernetes workers.
use super::*;
use crate::ec2_catalog::eks_workers as workers;
use crate::eks_scaling::activity;
pub(super) use workers::terminate;

pub(super) fn scaling_group(
    db: &Connection,
    ctx: &Context,
    internal: &Value,
) -> Result<Option<(Value, Value)>, Error> {
    if internal.get("compute").is_none() {
        return Ok(None);
    }
    if internal["scalingOwner"] == "remote" {
        let pending: Option<Option<String>> = db
            .query_row(
                "SELECT result FROM eks_scaling_tasks WHERE owner=?1",
                [internal["id"].as_str()],
                |r| r.get(0),
            )
            .optional()?;
        let snapshot = if let Some(Some(pending)) = pending {
            let pending: Value = serde_json::from_str(&pending)?;
            json!([pending["group"], pending["internal"]])
        } else {
            let raw: Option<String> = db.query_row("SELECT json_extract(internal,'$.scalingSnapshot') FROM eks_nodegroups WHERE account=?1 AND region=?2 AND json_extract(internal,'$.id')=?3",params![ctx.account,ctx.region,internal["id"].as_str()],|r|r.get(0))?;
            raw.map(|v| serde_json::from_str(&v))
                .transpose()?
                .unwrap_or(Value::Null)
        };
        return if snapshot.is_null() {
            Ok(None)
        } else {
            Ok(Some((snapshot[0].clone(), snapshot[1].clone())))
        };
    }
    let row:Option<(String,String)>=db.query_row("SELECT document,internal FROM autoscaling_groups WHERE account=?1 AND region=?2 AND name=?3",params![ctx.account,ctx.region,internal["compute"]["group"].as_str()],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    row.map(|(doc, attrs)| {
        let attrs: Value = serde_json::from_str(&attrs)?;
        if attrs["eks"]["groupId"] != internal["id"] {
            return Err(Error::internal("Managed scaling group ownership mismatch"));
        }
        Ok((serde_json::from_str(&doc)?, attrs))
    })
    .transpose()
}
fn save_group(db: &Connection, ctx: &Context, doc: &Value, internal: &Value) -> Result<(), Error> {
    if internal["eks"]["remote"] == true {
        return queue(
            db,
            &internal["eks"]["groupId"],
            &json!({"group":doc,"internal":internal}),
        );
    }
    db.execute("UPDATE autoscaling_groups SET document=?1,internal=?2 WHERE account=?3 AND region=?4 AND name=?5",params![doc.to_string(),internal.to_string(),ctx.account,ctx.region,doc["AutoScalingGroupName"].as_str()])?;
    Ok(())
}
fn queue(db: &Connection, owner: &Value, result: &Value) -> Result<(), Error> {
    if db.execute(
        "UPDATE eks_scaling_tasks SET result=?1 WHERE owner=?2",
        params![result.to_string(), owner.as_str()],
    )? != 1
    {
        return Err(Error::new(
            "ServiceDisabled",
            "Restore discovery to change the managed Auto Scaling owner",
        ));
    }
    Ok(())
}
pub(super) fn remove_scaling(
    db: &Connection,
    ctx: &Context,
    internal: &Value,
) -> Result<(), Error> {
    if let Some((doc, attrs)) = scaling_group(db, ctx, internal)? {
        if doc["Instances"] != json!([]) {
            return Err(in_use("Managed workers still exist"));
        }
        if internal["scalingOwner"] == "remote" {
            queue(
                db,
                &internal["id"],
                &json!({"group":doc,"internal":attrs,"delete":true}),
            )?;
        } else {
            db.execute(
                "DELETE FROM autoscaling_groups WHERE account=?1 AND region=?2 AND name=?3",
                params![
                    ctx.account,
                    ctx.region,
                    internal["compute"]["group"].as_str()
                ],
            )?;
        }
    }
    Ok(())
}
pub(super) fn provision(
    db: &Connection,
    ctx: &Context,
    doc: &mut Value,
    internal: &mut Value,
) -> Result<(), Error> {
    if internal.get("compute").is_some() || doc["status"] == "DELETING" {
        return Ok(());
    }
    let group_id = required(internal, "id")?;
    let group_name = format!("eks-{}-{group_id}", required(doc, "nodegroupName")?);
    let compute = if internal["computeOwner"] == "remote" {
        internal["computeResources"].clone()
    } else {
        let cluster_group = cluster(db, ctx, required(doc, "clusterName")?)?.0["resourcesVpcConfig"]["clusterSecurityGroupId"].clone();
        workers::provision(
            db,
            ctx,
            doc,
            internal,
            &cluster_group,
            super::runtime::IMAGE,
        )?
    };
    let template_id = &compute["template"];
    let image_id = &compute["image"];
    let template_name = format!("eks-{group_id}");
    let created = chrono::Utc::now().to_rfc3339();
    let mut owner = json!({"runtime":"eks","cluster":doc["clusterName"],"nodegroup":doc["nodegroupName"],"groupId":group_id});
    let tags = json!([{"Key":format!("kubernetes.io/cluster/{}",required(doc,"clusterName")?),"Value":"owned","ResourceId":group_name,"ResourceType":"auto-scaling-group","PropagateAtLaunch":true},{"Key":"eks:cluster-name","Value":doc["clusterName"],"ResourceId":group_name,"ResourceType":"auto-scaling-group","PropagateAtLaunch":true},{"Key":"eks:nodegroup-name","Value":doc["nodegroupName"],"ResourceId":group_name,"ResourceType":"auto-scaling-group","PropagateAtLaunch":true}]);
    let asg = json!({"AutoScalingGroupName":group_name,"AutoScalingGroupARN":format!("arn:{}:autoscaling:{}:{}:autoScalingGroup:{}:autoScalingGroupName/{group_name}",ctx.partition(),ctx.region,ctx.account,uuid::Uuid::new_v4()),"CreatedTime":created,"MinSize":doc["scalingConfig"]["minSize"],"MaxSize":doc["scalingConfig"]["maxSize"],"DesiredCapacity":doc["scalingConfig"]["desiredSize"],"VPCZoneIdentifier":doc["subnets"].as_array().expect("subnets").iter().map(|v|v.as_str().expect("subnet")).collect::<Vec<_>>().join(","),"AvailabilityZones":internal["zones"],"LaunchTemplate":{"LaunchTemplateId":template_id,"LaunchTemplateName":template_name,"Version":"1"},"Instances":[],"SuspendedProcesses":[],"EnabledMetrics":[],"LoadBalancerNames":[],"TargetGroupARNs":[],"TerminationPolicies":["Default"],"Tags":tags,"CapacityRebalance":false,"HealthCheckType":"EC2","HealthCheckGracePeriod":0,"DefaultCooldown":300,"NewInstancesProtectedFromScaleIn":false,"AvailabilityZoneDistribution":{"CapacityDistributionStrategy":"balanced-best-effort"},"ServiceLinkedRoleARN":format!("arn:{}:iam::{}:role/aws-service-role/autoscaling.amazonaws.com/AWSServiceRoleForAutoScaling",ctx.partition(),ctx.account)});
    if internal["scalingOwner"] == "remote" {
        owner["remote"] = json!(true);
    }
    #[cfg(feature = "iam")]
    if internal["scalingOwner"] != "remote" {
        crate::iam::ensure_service_linked_role(db, ctx, "autoscaling.amazonaws.com", None)?;
    }
    let asg_internal =
        json!({"eks":owner,"memberTimes":{},"nextAttempt":0,"createdWithTargets":[]});
    if internal["scalingOwner"] == "remote" {
        internal["scalingCreate"] = json!({"group":asg,"internal":asg_internal});
    } else {
        db.execute("INSERT INTO autoscaling_groups(account,region,name,document,internal) VALUES(?1,?2,?3,?4,?5)",params![ctx.account,ctx.region,group_name,asg.to_string(),asg_internal.to_string()])?;
    }
    internal["compute"] = json!({"group":group_name,"template":template_id,"image":image_id});
    doc["resources"] = json!({"autoScalingGroups":[{"name":group_name}]});
    db.execute("UPDATE eks_nodegroups SET document=?1,internal=?2 WHERE account=?3 AND region=?4 AND cluster=?5 AND name=?6",params![doc.to_string(),internal.to_string(),ctx.account,ctx.region,doc["clusterName"].as_str(),doc["nodegroupName"].as_str()])?;
    Ok(())
}
pub(super) fn update_scaling(
    db: &Connection,
    ctx: &Context,
    doc: &Value,
    internal: &Value,
) -> Result<(), Error> {
    if internal.get("compute").is_none() {
        return Ok(());
    }
    let (mut asg, mut attrs) = scaling_group(db, ctx, internal)?
        .ok_or_else(|| invalid("The managed Auto Scaling group is missing"))?;
    if attrs["deleting"] == true {
        return Err(in_use("The managed Auto Scaling group is deleting"));
    }
    for (aws, eks) in [
        ("MinSize", "minSize"),
        ("MaxSize", "maxSize"),
        ("DesiredCapacity", "desiredSize"),
    ] {
        asg[aws] = doc["scalingConfig"][eks].clone();
    }
    attrs["nextAttempt"] = json!(0);
    save_group(db, ctx, &asg, &attrs)
}
pub(super) fn suspended(asg: &Value, process: &str) -> bool {
    asg["SuspendedProcesses"]
        .as_array()
        .into_iter()
        .flatten()
        .any(|p| p["ProcessName"] == process)
}
pub(super) fn allocate(
    db: &Connection,
    ctx: &Context,
    doc: &Value,
    internal: &Value,
    node: &mut Value,
) -> Result<(), Error> {
    let launch_tags = scaling_group(db, ctx, internal)?
        .map(|(group, _)| group["Tags"].clone())
        .unwrap_or(json!([]));
    if internal["computeOwner"] == "remote" {
        if node.get("computeRequest").is_none() {
            node["computeOwner"] = internal["id"].clone();
            node["computeRequest"] = json!({"ordinal":node["ordinal"],"tags":launch_tags.as_array().into_iter().flatten().map(|v|json!({"Key":v["Key"],"Value":v["Value"],"PropagateAtLaunch":v["PropagateAtLaunch"]})).collect::<Vec<_>>()});
        }
        return Ok(());
    }
    let cluster_group = cluster(db, ctx, required(doc, "clusterName")?)?.0["resourcesVpcConfig"]["clusterSecurityGroupId"].clone();
    workers::allocate(db, ctx, doc, internal, node, &cluster_group, &launch_tags)
}
pub(super) fn instance(db: &Connection, ctx: &Context, node: &Value) -> Result<Value, Error> {
    if let Some(owner) = node["computeOwner"].as_str() {
        let raw:String=db.query_row("SELECT internal FROM eks_nodegroups WHERE account=?1 AND region=?2 AND json_extract(internal,'$.id')=?3",params![ctx.account,ctx.region,owner],|r|r.get(0))?;
        let group: Value = serde_json::from_str(&raw)?;
        let instance = &group["computeSnapshot"][required(node, "id")?]["instance"];
        if instance["instanceId"].is_null() || instance["instanceId"] != node["instanceId"] {
            return Err(Error::internal("Independent worker snapshot is missing"));
        }
        return Ok(instance.clone());
    }
    workers::instance(db, ctx, node)
}

pub(super) fn members(
    db: &Connection,
    ctx: &Context,
    doc: &Value,
    internal: &Value,
) -> Result<(), Error> {
    let Some((mut asg, mut attrs)) = scaling_group(db, ctx, internal)? else {
        return Ok(());
    };
    let mut statement=db.prepare("SELECT document FROM eks_nodegroup_nodes WHERE account=?1 AND region=?2 AND cluster=?3 AND nodegroup=?4 ORDER BY json_extract(document,'$.ordinal')")?;
    let rows = statement
        .query_map(
            params![
                ctx.account,
                ctx.region,
                doc["clusterName"].as_str(),
                doc["nodegroupName"].as_str()
            ],
            |r| r.get::<_, String>(0),
        )?
        .collect::<Result<Vec<_>, _>>()?;
    let old = asg["Instances"].as_array().cloned().unwrap_or_default();
    let mut members = vec![];
    for raw in rows {
        let node: Value = serde_json::from_str(&raw)?;
        if node.get("instanceId").is_none() {
            continue;
        }
        let instance = instance(db, ctx, &node)?;
        let previous = old.iter().find(|m| m["InstanceId"] == node["instanceId"]);
        let member = json!({"InstanceId":node["instanceId"],"InstanceType":instance["instanceType"],"AvailabilityZone":instance["placement"]["availabilityZone"],"LifecycleState":if node["state"]=="DELETING"{"Terminating"}else if node["state"]=="ACTIVE"{"InService"}else{"Pending"},"HealthStatus":previous.map(|p|p["HealthStatus"].clone()).unwrap_or(json!("Healthy")),"ProtectedFromScaleIn":previous.map(|p|p["ProtectedFromScaleIn"].clone()).unwrap_or(asg["NewInstancesProtectedFromScaleIn"].clone()),"LaunchTemplate":asg["LaunchTemplate"]});
        if attrs["memberTimes"]
            .get(required(&node, "instanceId")?)
            .is_none()
        {
            attrs["memberTimes"][required(&node, "instanceId")?] = json!(now() as i64);
        }
        members.push(member);
    }
    let old_ids = old
        .iter()
        .map(|v| v["InstanceId"].clone())
        .collect::<Vec<_>>();
    let new_ids = members
        .iter()
        .map(|v| v["InstanceId"].clone())
        .collect::<Vec<_>>();
    if old_ids != new_ids {
        attrs["lastScale"] = json!(now() as i64);
    }
    for member in &members {
        let previous = old.iter().find(|v| v["InstanceId"] == member["InstanceId"]);
        if member["LifecycleState"] == "InService"
            && previous.is_none_or(|v| v["LifecycleState"] != "InService")
        {
            if internal["scalingOwner"] != "remote" {
                activity(db, ctx, &asg, member, "launch")?;
            }
        }
    }
    for member in &old {
        if !new_ids.contains(&member["InstanceId"]) {
            if internal["scalingOwner"] != "remote" {
                activity(db, ctx, &asg, member, "terminate")?;
            }
        }
    }
    if let Some(times) = attrs["memberTimes"].as_object_mut() {
        times.retain(|id, _| new_ids.iter().any(|v| v == id));
    }
    asg["Instances"] = json!(members);
    save_group(db, ctx, &asg, &attrs)
}
pub(super) fn delete_group(
    db: &Connection,
    ctx: &Context,
    internal: &Value,
) -> Result<bool, Error> {
    if let Some((asg, attrs)) = scaling_group(db, ctx, internal)? {
        if attrs["eks"]["groupId"] != internal["id"] {
            return Err(Error::internal("Managed scaling group ownership mismatch"));
        }
        if asg["Instances"].as_array().is_some_and(|v| !v.is_empty()) {
            return Err(in_use("Managed workers still exist"));
        }
        remove_scaling(db, ctx, internal)?;
        if internal["scalingOwner"] == "remote" {
            return Ok(false);
        }
    }
    if internal["computeOwner"] == "remote" {
        if internal["computeReleased"] != true {
            return Ok(false);
        }
        db.execute(
            "DELETE FROM eks_compute_owners WHERE id=?1",
            [internal["id"].as_str()],
        )?;
    } else {
        workers::delete_group(db, ctx, internal)?;
    }
    if internal["roleOwner"] == "remote" {
        if internal["roleReleased"] != true {
            return Ok(false);
        }
        db.execute(
            "DELETE FROM eks_role_owners WHERE id=?1",
            [internal["id"].as_str()],
        )?;
    }
    Ok(true)
}

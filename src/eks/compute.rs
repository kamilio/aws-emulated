//! EC2 and Auto Scaling resources owned by real managed Kubernetes workers.
use super::*;
use crate::ec2_catalog as ec2;
use crate::eks_scaling::activity;

fn attributes(db: &Connection, ctx: &Context, kind: &str, id: &str) -> Result<Value, Error> {
    let raw: String = db.query_row(
        "SELECT attributes FROM ec2_resources WHERE account=?1 AND region=?2 AND kind=?3 AND id=?4",
        params![ctx.account, ctx.region, kind, id],
        |r| r.get(0),
    )?;
    Ok(serde_json::from_str(&raw)?)
}
fn persist(
    db: &Connection,
    ctx: &Context,
    kind: &str,
    id: &str,
    doc: &Value,
    attrs: &Value,
) -> Result<(), Error> {
    ec2::save(db, ctx, kind, id, doc)?;
    db.execute("UPDATE ec2_resources SET attributes=?1 WHERE account=?2 AND region=?3 AND kind=?4 AND id=?5",params![attrs.to_string(),ctx.account,ctx.region,kind,id])?;
    Ok(())
}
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
    let template_name = format!("eks-{group_id}");
    let template_id = ec2::new_id("lt");
    let image_id = ec2::new_id("ami");
    let created = chrono::Utc::now().to_rfc3339();
    let caller = format!("arn:{}:iam::{}:root", ctx.partition(), ctx.account);
    let mut owner = json!({"runtime":"eks","cluster":doc["clusterName"],"nodegroup":doc["nodegroupName"],"groupId":group_id});
    // This local image is backed by the pinned k3s container image, not an
    // Amazon Linux disk. It cannot be launched by the QEMU instance backend.
    let image = json!({"imageId":image_id,"imageState":"available","name":format!("aws-emulated-eks-{group_id}"),"description":"Managed k3s container runtime","imageLocation":super::runtime::IMAGE,"imageOwnerId":ctx.account,"isPublic":false,"architecture":"x86_64","virtualizationType":"hvm","hypervisor":"xen","rootDeviceType":"ebs","rootDeviceName":"/dev/xvda","imageType":"machine","creationDate":created,"enaSupport":false,"blockDeviceMapping":[{"deviceName":"/dev/xvda","ebs":{"volumeSize":doc["diskSize"],"volumeType":"gp3","deleteOnTermination":true,"encrypted":false}}],"tagSet":[]});
    persist(db, ctx, "image", &image_id, &image, &owner)?;
    let template = json!({"launchTemplateId":template_id,"launchTemplateName":template_name,"createTime":created,"createdBy":caller,"defaultVersionNumber":1,"latestVersionNumber":1,"tagSet":[]});
    let cluster_group = cluster(db, ctx, required(doc, "clusterName")?)?.0["resourcesVpcConfig"]["clusterSecurityGroupId"].clone();
    let data = json!({"SecurityGroupId.1":cluster_group,"ImageId":image_id,"InstanceType":doc["instanceTypes"][0],"BlockDeviceMapping.1.DeviceName":"/dev/xvda","BlockDeviceMapping.1.Ebs.VolumeSize":doc["diskSize"].to_string(),"BlockDeviceMapping.1.Ebs.VolumeType":"gp3","BlockDeviceMapping.1.Ebs.DeleteOnTermination":"true"});
    let mut attrs = owner.clone();
    attrs["lastVersion"] = json!(1);
    attrs["versions"] = json!({"1":{"data":data,"description":"Managed EKS worker","created":created,"caller":caller}});
    persist(db, ctx, "launch-template", &template_id, &template, &attrs)?;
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
    let ordinal = node["ordinal"].as_u64().unwrap_or(0) as usize;
    let subnets = doc["subnets"].as_array().expect("subnets");
    let subnet = &subnets[ordinal % subnets.len()];
    let id = ec2::new_id("i");
    let volume_id = ec2::new_id("vol");
    let stamp = chrono::Utc::now().to_rfc3339();
    let types = doc["instanceTypes"].as_array().expect("types");
    let instance_type = &types[ordinal % types.len()];
    let kind = ec2::types::get(instance_type.as_str().expect("type"))
        .ok_or_else(|| invalid("Unknown instance type"))?;
    let cluster_group = cluster(db, ctx, required(doc, "clusterName")?)?.0["resourcesVpcConfig"]["clusterSecurityGroupId"].clone();
    let mut interface = ec2::create_interface(
        db,
        ctx,
        &json!({"SubnetId":subnet,"SecurityGroupId.1":cluster_group,"Description":format!("EKS worker {id}")}),
    )?;
    interface["status"] = json!("in-use");
    interface["attachment"] = json!({"attachmentId":ec2::new_id("eni-attach"),"instanceId":id,"instanceOwnerId":ctx.account,"deviceIndex":0,"networkCardIndex":0,"status":"attached","attachTime":stamp,"deleteOnTermination":true});
    let owner = json!({"runtime":"eks","cluster":doc["clusterName"],"nodegroup":doc["nodegroupName"],"groupId":internal["id"],"nodeId":node["id"],"disableApiTermination":false,"disableApiStop":false});
    persist(
        db,
        ctx,
        "network-interface",
        required(&interface, "networkInterfaceId")?,
        &interface,
        &owner,
    )?;
    let mapping = json!({"deviceName":"/dev/xvda","ebs":{"volumeId":volume_id,"status":"attached","attachTime":stamp,"deleteOnTermination":true}});
    let volume = json!({"volumeId":volume_id,"size":doc["diskSize"],"snapshotId":"","availabilityZone":interface["availabilityZone"],"status":"in-use","createTime":stamp,"volumeType":"gp3","iops":3000,"throughput":125,"encrypted":false,"multiAttachEnabled":false,"attachmentSet":[{"volumeId":volume_id,"instanceId":id,"device":"/dev/xvda","status":"attached","attachTime":stamp,"deleteOnTermination":true}],"tagSet":[]});
    persist(db, ctx, "volume", &volume_id, &volume, &owner)?;
    let mut tags = json!([{"key":"eks:cluster-name","value":doc["clusterName"]},{"key":"eks:nodegroup-name","value":doc["nodegroupName"]},{"key":"aws:autoscaling:groupName","value":internal["compute"]["group"]},{"key":"aws:ec2launchtemplate:id","value":internal["compute"]["template"]},{"key":"aws:ec2launchtemplate:version","value":"1"}]);
    if let Some((asg, _)) = scaling_group(db, ctx, internal)? {
        for tag in asg["Tags"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|v| v["PropagateAtLaunch"] == true)
        {
            let tags = tags.as_array_mut().expect("tags");
            tags.retain(|v| v["key"] != tag["Key"]);
            tags.push(json!({"key":tag["Key"],"value":tag["Value"]}));
        }
    }
    let instance = json!({"instanceId":id,"reservationId":ec2::new_id("r"),"imageId":internal["compute"]["image"],"instanceType":instance_type,"instanceState":{"code":0,"name":"pending"},"launchTime":stamp,"architecture":"x86_64","virtualizationType":"hvm","hypervisor":"xen","rootDeviceType":"ebs","rootDeviceName":"/dev/xvda","subnetId":subnet,"vpcId":interface["vpcId"],"privateIpAddress":interface["privateIpAddress"],"privateDnsName":interface["privateDnsName"],"dnsName":"","sourceDestCheck":true,"ebsOptimized":false,"enaSupport":false,"placement":{"availabilityZone":interface["availabilityZone"],"tenancy":"default"},"monitoring":{"state":"disabled"},"groupSet":interface["groupSet"],"networkInterfaceSet":[interface],"blockDeviceMapping":[mapping],"cpuOptions":{"coreCount":kind.cores(),"threadsPerCore":kind.threads},"metadataOptions":{"state":"applied","httpEndpoint":"disabled","httpTokens":"required","httpPutResponseHopLimit":1,"httpProtocolIpv6":"disabled","instanceMetadataTags":"disabled"},"tagSet":tags});
    persist(db, ctx, "instance", &id, &instance, &owner)?;
    node["instanceId"] = json!(id);
    Ok(())
}
pub(super) fn instance(db: &Connection, ctx: &Context, node: &Value) -> Result<Value, Error> {
    let id = required(node, "instanceId")?;
    if attributes(db, ctx, "instance", id)?["nodeId"] != node["id"] {
        return Err(Error::internal("Managed instance ownership mismatch"));
    }
    ec2::load(db, ctx, "instance", id)
}
pub(super) fn ready(db: &Connection, ctx: &Context, node: &Value) -> Result<(), Error> {
    db.execute("UPDATE ec2_resources SET document=json_set(document,'$.instanceState',json('{\"code\":16,\"name\":\"running\"}')) WHERE account=?1 AND region=?2 AND kind='instance' AND id=?3 AND json_extract(document,'$.instanceState.name') IN ('pending','running')",params![ctx.account,ctx.region,node["instanceId"].as_str()])?;
    Ok(())
}
pub(super) fn terminate(db: &Connection, ctx: &Context, node: &Value) -> Result<(), Error> {
    let mut instance = instance(db, ctx, node)?;
    for interface in instance["networkInterfaceSet"]
        .as_array()
        .into_iter()
        .flatten()
    {
        let id = required(interface, "networkInterfaceId")?;
        let attrs = attributes(db, ctx, "network-interface", id)?;
        if attrs["nodeId"] != node["id"] {
            return Err(Error::internal("Worker interface ownership mismatch"));
        }
        ec2::remove(db, ctx, "network-interface", id)?;
        ec2::update_subnet_capacity(db, ctx, required(interface, "subnetId")?)?;
    }
    for mapping in instance["blockDeviceMapping"]
        .as_array()
        .into_iter()
        .flatten()
    {
        let id = required(&mapping["ebs"], "volumeId")?;
        if attributes(db, ctx, "volume", id)?["nodeId"] != node["id"] {
            return Err(Error::internal("Worker volume ownership mismatch"));
        }
        ec2::remove(db, ctx, "volume", id)?;
    }
    instance["instanceState"] = json!({"code":48,"name":"terminated"});
    instance["networkInterfaceSet"] = json!([]);
    instance["blockDeviceMapping"] = json!([]);
    ec2::save(
        db,
        ctx,
        "instance",
        required(&instance, "instanceId")?,
        &instance,
    )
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
    for (kind, key) in [("launch-template", "template"), ("image", "image")] {
        if let Some(id) = internal["compute"][key].as_str() {
            let present:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM ec2_resources WHERE account=?1 AND region=?2 AND kind=?3 AND id=?4)",params![ctx.account,ctx.region,kind,id],|r|r.get(0))?;
            if present {
                if attributes(db, ctx, kind, id)?["groupId"] != internal["id"] {
                    return Err(Error::internal("Managed compute ownership mismatch"));
                }
                ec2::remove(db, ctx, kind, id)?;
            }
        }
    }
    Ok(true)
}

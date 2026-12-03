//! EC2 resources owned by managed Kubernetes workers.
//!
//! Callers provide resolved EKS/Auto Scaling facts and own the transaction.
//! No EKS or Auto Scaling catalog is required in this database.
use crate::ec2_catalog as ec2;
use crate::{Context, Error};
use rusqlite::{Connection, params};
use serde_json::{Value, json};

pub const IMAGE: &str =
    "rancher/k3s@sha256:10464930d9bad0c06aef9830e84cd4019c24ed44d5eab594efb7416119097248";

fn invalid(message: &str) -> Error {
    Error::new("InvalidParameterException", message)
}
fn required<'a>(value: &'a Value, key: &str) -> Result<&'a str, Error> {
    value[key]
        .as_str()
        .filter(|v| !v.is_empty())
        .ok_or_else(|| Error::new("InvalidParameterException", format!("{key} is required")))
}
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
pub fn provision(
    db: &Connection,
    ctx: &Context,
    doc: &Value,
    internal: &Value,
    cluster_group: &Value,
    image_location: &str,
) -> Result<Value, Error> {
    let group_id = required(internal, "id")?;
    let template_name = format!("eks-{group_id}");
    let template_id = ec2::new_id("lt");
    let image_id = ec2::new_id("ami");
    let created = chrono::Utc::now().to_rfc3339();
    let caller = format!("arn:{}:iam::{}:root", ctx.partition(), ctx.account);
    let owner = json!({"runtime":"eks","cluster":doc["clusterName"],"nodegroup":doc["nodegroupName"],"groupId":group_id});
    // This local image is backed by the pinned k3s container image, not an
    // Amazon Linux disk. It cannot be launched by the QEMU instance backend.
    let image = json!({"imageId":image_id,"imageState":"available","name":format!("aws-emulated-eks-{group_id}"),"description":"Managed k3s container runtime","imageLocation":image_location,"imageOwnerId":ctx.account,"isPublic":false,"architecture":"x86_64","virtualizationType":"hvm","hypervisor":"xen","rootDeviceType":"ebs","rootDeviceName":"/dev/xvda","imageType":"machine","creationDate":created,"enaSupport":false,"blockDeviceMapping":[{"deviceName":"/dev/xvda","ebs":{"volumeSize":doc["diskSize"],"volumeType":"gp3","deleteOnTermination":true,"encrypted":false}}],"tagSet":[]});
    persist(db, ctx, "image", &image_id, &image, &owner)?;
    let template = json!({"launchTemplateId":template_id,"launchTemplateName":template_name,"createTime":created,"createdBy":caller,"defaultVersionNumber":1,"latestVersionNumber":1,"tagSet":[]});
    let data = json!({"SecurityGroupId.1":cluster_group,"ImageId":image_id,"InstanceType":doc["instanceTypes"][0],"BlockDeviceMapping.1.DeviceName":"/dev/xvda","BlockDeviceMapping.1.Ebs.VolumeSize":doc["diskSize"].to_string(),"BlockDeviceMapping.1.Ebs.VolumeType":"gp3","BlockDeviceMapping.1.Ebs.DeleteOnTermination":"true"});
    let mut attrs = owner.clone();
    attrs["lastVersion"] = json!(1);
    attrs["versions"] = json!({"1":{"data":data,"description":"Managed EKS worker","created":created,"caller":caller}});
    persist(db, ctx, "launch-template", &template_id, &template, &attrs)?;
    Ok(json!({"template":template_id,"image":image_id}))
}
pub fn allocate(
    db: &Connection,
    ctx: &Context,
    doc: &Value,
    internal: &Value,
    node: &mut Value,
    cluster_group: &Value,
    launch_tags: &Value,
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
    for tag in launch_tags
        .as_array()
        .into_iter()
        .flatten()
        .filter(|v| v["PropagateAtLaunch"] == true)
    {
        let tags = tags.as_array_mut().expect("tags");
        tags.retain(|v| v["key"] != tag["Key"]);
        tags.push(json!({"key":tag["Key"],"value":tag["Value"]}));
    }
    let instance = json!({"instanceId":id,"reservationId":ec2::new_id("r"),"imageId":internal["compute"]["image"],"instanceType":instance_type,"instanceState":{"code":0,"name":"pending"},"launchTime":stamp,"architecture":"x86_64","virtualizationType":"hvm","hypervisor":"xen","rootDeviceType":"ebs","rootDeviceName":"/dev/xvda","subnetId":subnet,"vpcId":interface["vpcId"],"privateIpAddress":interface["privateIpAddress"],"privateDnsName":interface["privateDnsName"],"dnsName":"","sourceDestCheck":true,"ebsOptimized":false,"enaSupport":false,"placement":{"availabilityZone":interface["availabilityZone"],"tenancy":"default"},"monitoring":{"state":"disabled"},"groupSet":interface["groupSet"],"networkInterfaceSet":[interface],"blockDeviceMapping":[mapping],"cpuOptions":{"coreCount":kind.cores(),"threadsPerCore":kind.threads},"metadataOptions":{"state":"applied","httpEndpoint":"disabled","httpTokens":"required","httpPutResponseHopLimit":1,"httpProtocolIpv6":"disabled","instanceMetadataTags":"disabled"},"tagSet":tags});
    persist(db, ctx, "instance", &id, &instance, &owner)?;
    node["instanceId"] = json!(id);
    Ok(())
}
pub fn instance(db: &Connection, ctx: &Context, node: &Value) -> Result<Value, Error> {
    let id = required(node, "instanceId")?;
    if attributes(db, ctx, "instance", id)?["nodeId"] != node["id"] {
        return Err(Error::internal("Managed instance ownership mismatch"));
    }
    ec2::load(db, ctx, "instance", id)
}
pub fn ready(db: &Connection, ctx: &Context, node: &Value) -> Result<(), Error> {
    db.execute("UPDATE ec2_resources SET document=json_set(document,'$.instanceState',json('{\"code\":16,\"name\":\"running\"}')) WHERE account=?1 AND region=?2 AND kind='instance' AND id=?3 AND json_extract(document,'$.instanceState.name') IN ('pending','running')",params![ctx.account,ctx.region,node["instanceId"].as_str()])?;
    Ok(())
}
pub fn terminate(db: &Connection, ctx: &Context, node: &Value) -> Result<(), Error> {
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
pub fn delete_group(db: &Connection, ctx: &Context, internal: &Value) -> Result<(), Error> {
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
    Ok(())
}

pub fn stopped(db: &Connection, ctx: &Context, node: &Value) -> Result<(), Error> {
    db.execute("UPDATE ec2_resources SET document=json_set(document,'$.instanceState',json('{\"code\":80,\"name\":\"stopped\"}')) WHERE account=?1 AND region=?2 AND kind='instance' AND id=?3 AND json_extract(document,'$.instanceState.name')='stopping'",params![ctx.account,ctx.region,node["instanceId"].as_str()])?;
    Ok(())
}
pub fn begin_restart(
    db: &Connection,
    ctx: &Context,
    node: &Value,
    request: &str,
    started: &str,
) -> Result<bool, Error> {
    let saved = db.execute("UPDATE ec2_resources SET attributes=json_set(attributes,'$.restartStartedAt',?1) WHERE account=?2 AND region=?3 AND kind='instance' AND id=?4 AND json_extract(attributes,'$.restartRequested')=?5 AND (json_extract(attributes,'$.restartStartedAt') IS NULL OR json_extract(attributes,'$.restartStartedAt')=?1)",params![started,ctx.account,ctx.region,node["instanceId"].as_str(),request])?;
    Ok(saved != 0)
}
pub fn finish_restart(
    db: &Connection,
    ctx: &Context,
    node: &Value,
    request: &str,
) -> Result<(), Error> {
    db.execute("UPDATE ec2_resources SET attributes=json_remove(attributes,'$.restartRequested','$.restartStartedAt') WHERE account=?1 AND region=?2 AND kind='instance' AND id=?3 AND json_extract(attributes,'$.restartRequested')=?4",params![ctx.account,ctx.region,node["instanceId"].as_str(),request])?;
    Ok(())
}

use super::*;

pub(super) fn load(
    db: &Connection,
    ctx: &Context,
    cluster: &str,
    name: &str,
) -> Result<(Value, Value), Error> {
    let row:Option<(String,String)>=db.query_row("SELECT document,internal FROM eks_nodegroups WHERE account=?1 AND region=?2 AND cluster=?3 AND name=?4",params![ctx.account,ctx.region,cluster,name],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    let (doc, internal) = row.ok_or_else(missing)?;
    Ok((
        serde_json::from_str(&doc)?,
        serde_json::from_str(&internal)?,
    ))
}
fn save(db: &Connection, ctx: &Context, doc: &Value, internal: &Value) -> Result<(), Error> {
    db.execute("UPDATE eks_nodegroups SET document=?1,internal=?2 WHERE account=?3 AND region=?4 AND cluster=?5 AND name=?6",params![doc.to_string(),internal.to_string(),ctx.account,ctx.region,doc["clusterName"].as_str(),doc["nodegroupName"].as_str()])?;
    Ok(())
}
fn scaling(input: &Value, old: Option<&Value>) -> Result<Value, Error> {
    fields(input, &["minSize", "maxSize", "desiredSize"])?;
    if old.is_none()
        && !input.as_object().expect("object").is_empty()
        && input.as_object().expect("object").len() != 3
    {
        return Err(invalid(
            "Create scalingConfig requires all three sizes or none",
        ));
    }
    let mut value = old
        .cloned()
        .unwrap_or(json!({"minSize":1,"maxSize":2,"desiredSize":2}));
    for key in ["minSize", "maxSize", "desiredSize"] {
        if let Some(v) = input.get(key) {
            let n = v
                .as_u64()
                .filter(|n| *n <= 1000 && (key != "maxSize" || *n > 0))
                .ok_or_else(|| invalid("Invalid node group size"))?;
            value[key] = json!(n);
        }
    }
    if value["minSize"].as_u64() > value["desiredSize"].as_u64()
        || value["desiredSize"].as_u64() > value["maxSize"].as_u64()
    {
        return Err(invalid(
            "Sizes must satisfy minSize <= desiredSize <= maxSize",
        ));
    }
    Ok(value)
}
fn label_part(value: &str, empty: bool) -> bool {
    (empty && value.is_empty())
        || (!value.is_empty()
            && value.len() <= 63
            && value.as_bytes()[0].is_ascii_alphanumeric()
            && value.as_bytes()[value.len() - 1].is_ascii_alphanumeric()
            && value
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b)))
}
fn label_key(key: &str) -> Result<(), Error> {
    let (prefix, name) = key
        .rsplit_once('/')
        .map_or((None, key), |(p, n)| (Some(p), n));
    if !label_part(name, false)
        || prefix.is_some_and(|p| {
            p.len() > 253
                || p.split('.').any(|part| {
                    part.is_empty()
                        || part.len() > 63
                        || !part.as_bytes()[0].is_ascii_lowercase()
                            && !part.as_bytes()[0].is_ascii_digit()
                        || !part.as_bytes()[part.len() - 1].is_ascii_alphanumeric()
                        || !part
                            .bytes()
                            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
                })
        })
    {
        return Err(invalid("Invalid Kubernetes label or taint key"));
    }
    Ok(())
}
fn labels(value: &Value) -> Result<(), Error> {
    let map = value
        .as_object()
        .filter(|v| v.len() <= 50)
        .ok_or_else(|| invalid("Expected at most 50 labels"))?;
    for (key, v) in map {
        label_key(key)?;
        if key.split_once('/').is_some_and(|(p, _)| {
            p == "eks.amazonaws.com"
                || p == "kubernetes.io"
                || p.ends_with(".kubernetes.io")
                || p == "k8s.io"
                || p.ends_with(".k8s.io")
        }) {
            return Err(invalid("Reserved Kubernetes or EKS label prefix"));
        }
        if !v.as_str().is_some_and(|v| label_part(v, true)) {
            return Err(invalid("Invalid label value"));
        }
    }
    Ok(())
}
fn taints(value: &Value) -> Result<(), Error> {
    let array = value
        .as_array()
        .filter(|v| v.len() <= 50)
        .ok_or_else(|| invalid("Expected at most 50 taints"))?;
    let mut seen = BTreeSet::new();
    for value in array {
        fields(value, &["key", "value", "effect"])?;
        let key = required(value, "key")?;
        label_key(key)?;
        if key.len() > 63 {
            return Err(invalid("Taint key exceeds 63 characters"));
        }
        let effect = required(value, "effect")?;
        if !matches!(effect, "NO_SCHEDULE" | "NO_EXECUTE" | "PREFER_NO_SCHEDULE")
            || value
                .get("value")
                .is_some_and(|v| !v.as_str().is_some_and(|s| label_part(s, true)))
            || !seen.insert((key, effect))
        {
            return Err(invalid("Invalid or duplicate taint"));
        }
    }
    Ok(())
}
pub(super) fn effect(value: &str) -> &str {
    match value {
        "NO_SCHEDULE" => "NoSchedule",
        "NO_EXECUTE" => "NoExecute",
        _ => "PreferNoSchedule",
    }
}
fn update_config(value: &Value) -> Result<Value, Error> {
    fields(
        value,
        &[
            "maxUnavailable",
            "maxUnavailablePercentage",
            "updateStrategy",
        ],
    )?;
    if value.get("maxUnavailable").is_some() && value.get("maxUnavailablePercentage").is_some() {
        return Err(invalid("Specify one unavailability limit"));
    }
    for key in ["maxUnavailable", "maxUnavailablePercentage"] {
        if value
            .get(key)
            .is_some_and(|v| v.as_u64().is_none_or(|n| n == 0 || n > 100))
        {
            return Err(invalid("Invalid update unavailability limit"));
        }
    }
    if value
        .get("updateStrategy")
        .is_some_and(|v| v != "DEFAULT" && v != "MINIMAL")
    {
        return Err(invalid("Invalid update strategy"));
    }
    let mut result = value.clone();
    if result.get("maxUnavailable").is_none() && result.get("maxUnavailablePercentage").is_none() {
        result["maxUnavailable"] = json!(1);
    }
    Ok(result)
}
fn repair(value: &Value) -> Result<(), Error> {
    fields(value, &["enabled"])?;
    if boolean(value, "enabled", false)? {
        return Err(Error::unsupported(
            "EKS unhealthy-node repair configuration",
        ));
    }
    Ok(())
}
fn token(input: &Value) -> Result<Option<&str>, Error> {
    input
        .get("clientRequestToken")
        .map(|v| {
            v.as_str()
                .filter(|s| !s.is_empty() && s.len() <= 64)
                .ok_or_else(|| invalid("Invalid clientRequestToken"))
        })
        .transpose()
}
pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
    prepared: Option<&Value>,
) -> Result<Value, Error> {
    let cluster_name = input["clusterName"]
        .as_str()
        .or_else(|| input["name"].as_str())
        .filter(|v| !v.is_empty())
        .ok_or_else(|| invalid("clusterName is required"))?;
    let (cluster, cluster_internal) = cluster(db, ctx, cluster_name)?;
    if action == "ListNodegroups" {
        let mut statement = db.prepare(
            "SELECT name FROM eks_nodegroups WHERE account=?1 AND region=?2 AND cluster=?3",
        )?;
        let values = statement
            .query_map(params![ctx.account, ctx.region, cluster_name], |r| {
                r.get::<_, String>(0)
            })?
            .map(|v| v.map(|s| json!(s)))
            .collect::<Result<Vec<_>, _>>()?;
        return access::page(
            input,
            json!([ctx.account, ctx.region, cluster_internal["id"], action]),
            values,
            None,
            "nodegroups",
        );
    }
    let group_name = required(input, "nodegroupName")?;
    if action == "CreateNodegroup" {
        fields(
            input,
            &[
                "clusterName",
                "nodegroupName",
                "scalingConfig",
                "diskSize",
                "subnets",
                "instanceTypes",
                "amiType",
                "nodeRole",
                "labels",
                "taints",
                "tags",
                "clientRequestToken",
                "updateConfig",
                "nodeRepairConfig",
                "capacityType",
                "version",
                "releaseVersion",
            ],
        )?;
        name(group_name)?;
        if group_name.len() > 63 {
            return Err(invalid("Invalid nodegroupName"));
        }
        if cluster["status"] != "ACTIVE" {
            return Err(in_use("Cluster is not active"));
        }
        let mut request = input.clone();
        request
            .as_object_mut()
            .expect("object")
            .remove("clientRequestToken");
        if let Some(token) = token(input)? {
            let row:Option<(String,String)>=db.query_row("SELECT document,internal FROM eks_nodegroups WHERE account=?1 AND region=?2 AND cluster=?3 AND json_extract(internal,'$.token')=?4",params![ctx.account,ctx.region,cluster_name,token],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
            if let Some((doc, internal)) = row {
                if serde_json::from_str::<Value>(&internal)?["request"] != request {
                    return Err(invalid(
                        "clientRequestToken was used with different parameters",
                    ));
                }
                return Ok(json!({"nodegroup":serde_json::from_str::<Value>(&doc)?}));
            }
        }
        match load(db, ctx, cluster_name, group_name) {
            Ok(_) => return Err(in_use("Node group already exists")),
            Err(e) if e.code == "ResourceNotFoundException" => {}
            Err(e) => return Err(e),
        }
        let local: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='autoscaling_groups')", [], |r| r.get(0))?;
        let remote = cluster_internal.get("networkOwner").is_some() || !security::local(db)?;
        if remote && prepared.is_none_or(|v| v["computeOwner"] != "remote") {
            return Err(Error::new(
                "ServiceDisabled",
                "Managed EKS workers require local EC2 or discovery",
            ));
        }
        if !local && prepared.is_none_or(|v| v["scalingOwner"] != "remote") {
            return Err(Error::new(
                "ServiceDisabled",
                "Managed EKS workers require local Auto Scaling or discovery",
            ));
        }
        let role = required(input, "nodeRole")?;
        validate_role(ctx, role)?;
        let remote_role = prepared.is_some_and(|v| v["roleOwner"] == "remote");
        if remote_role {
            required(prepared.expect("prepared"), "roleId")?;
        } else {
            access::identity(db, ctx, role)?;
        }
        let subnets = strings(&input["subnets"], 1, 16)?;
        let mut zones = vec![];
        if remote {
            zones = serde_json::from_value(prepared.expect("prepared")["zones"].clone())?;
            if zones.len() != subnets.len() {
                return Err(Error::internal("Invalid EC2 worker zones"));
            }
        } else {
            for id in &subnets {
                let subnet = crate::ec2_catalog::load(db, ctx, "subnet", id)
                    .map_err(|_| invalid("Node group subnet does not exist"))?;
                if subnet["vpcId"] != cluster["resourcesVpcConfig"]["vpcId"] {
                    return Err(invalid("Node group subnets must be in the cluster VPC"));
                }
                zones.push(required(&subnet, "availabilityZone")?.to_owned());
            }
        }
        let version = input
            .get("version")
            .cloned()
            .unwrap_or(cluster["version"].clone());
        if version != "1.35" {
            return Err(Error::unsupported("EKS worker versions other than 1.35"));
        }
        let release = input
            .get("releaseVersion")
            .cloned()
            .unwrap_or(json!("1.35.0-k3s1"));
        if release != "1.35.0-k3s1" {
            return Err(Error::unsupported("EKS worker AMI release versions"));
        }
        let ami = input
            .get("amiType")
            .cloned()
            .unwrap_or(json!("AL2023_x86_64_STANDARD"));
        if ami != "AL2023_x86_64_STANDARD" {
            return Err(Error::unsupported(
                "EKS worker operating system or GPU type",
            ));
        }
        let capacity = input
            .get("capacityType")
            .cloned()
            .unwrap_or(json!("ON_DEMAND"));
        if capacity != "ON_DEMAND" && capacity != "SPOT" {
            return Err(Error::unsupported("EKS capacity blocks"));
        }
        let instances = input
            .get("instanceTypes")
            .cloned()
            .unwrap_or(json!(["t3.medium"]));
        for value in strings(&instances, 1, 20)? {
            if crate::ec2_catalog::types::get(value).is_none() {
                return Err(Error::unsupported("EKS worker instance type"));
            }
        }
        let disk = input
            .get("diskSize")
            .map_or(Some(20), Value::as_u64)
            .filter(|v| *v > 0)
            .ok_or_else(|| invalid("Invalid diskSize"))?;
        let labels_value = input.get("labels").cloned().unwrap_or(json!({}));
        labels(&labels_value)?;
        let taints_value = input.get("taints").cloned().unwrap_or(json!([]));
        taints(&taints_value)?;
        let scaling = scaling(
            &input.get("scalingConfig").cloned().unwrap_or(json!({})),
            None,
        )?;
        let config = update_config(&input.get("updateConfig").cloned().unwrap_or(json!({})))?;
        let uuid = if remote || remote_role {
            required(prepared.expect("prepared"), "id")?.to_owned()
        } else {
            uuid::Uuid::new_v4().simple().to_string()
        };
        let arn = format!(
            "arn:{}:eks:{}:{}:nodegroup/{cluster_name}/{group_name}/{uuid}",
            ctx.partition(),
            ctx.region,
            ctx.account
        );
        let mut doc = json!({"clusterName":cluster_name,"nodegroupName":group_name,"nodegroupArn":arn,"createdAt":now(),"modifiedAt":now(),"status":"CREATING","version":version,"releaseVersion":release,"capacityType":capacity,"scalingConfig":scaling,"instanceTypes":instances,"subnets":subnets,"amiType":ami,"nodeRole":role,"labels":labels_value,"taints":taints_value,"diskSize":disk,"health":{"issues":[]},"updateConfig":config,"tags":tags(&input.get("tags").cloned().unwrap_or(json!({})))?});
        if let Some(value) = input.get("nodeRepairConfig") {
            repair(value)?;
            doc["nodeRepairConfig"] = value.clone();
        }
        let mut internal = json!({"id":uuid,"generation":1,"nextOrdinal":0,"zones":zones,"token":input["clientRequestToken"],"request":request,"deadline":now()+600.0});
        if remote_role {
            internal["roleOwner"] = json!("remote");
            internal["roleId"] = prepared.expect("prepared")["roleId"].clone();
            db.execute(
                "INSERT OR IGNORE INTO eks_remote_principals(arn) VALUES(?1)",
                [role],
            )?;
        }
        if !local {
            internal["scalingOwner"] = json!("remote");
        }
        if remote {
            internal["computeOwner"] = json!("remote");
            internal["computeResources"] = prepared.expect("prepared")["compute"].clone();
            internal["computeSnapshot"] = json!({});
        }
        db.execute("INSERT INTO eks_nodegroups(account,region,cluster,name,document,internal) VALUES(?1,?2,?3,?4,?5,?6)",params![ctx.account,ctx.region,cluster_name,group_name,doc.to_string(),internal.to_string()])?;
        db.execute("UPDATE eks_clusters SET internal=json_set(internal,'$.managedCompute',json('true')) WHERE account=?1 AND region=?2 AND name=?3",params![ctx.account,ctx.region,cluster_name])?;
        return Ok(json!({"nodegroup":doc}));
    }
    let (mut doc, mut internal) = load(db, ctx, cluster_name, group_name)?;
    match action {
        "DescribeNodegroup" => Ok(json!({"nodegroup":doc})),
        "DeleteNodegroup" => {
            if doc["status"] != "DELETING" {
                doc["status"] = json!("DELETING");
                doc["modifiedAt"] = json!(now());
                internal["generation"] = json!(internal["generation"].as_u64().unwrap_or(0) + 1);
                // Deleting a group shortens an ongoing scale-in's drain deadline.
                db.execute("UPDATE eks_nodegroup_nodes SET document=json_set(document,'$.deleteDeadline',min(json_extract(document,'$.deleteDeadline'),?1)) WHERE account=?2 AND region=?3 AND cluster=?4 AND nodegroup=?5 AND json_extract(document,'$.state')='DELETING'",params![now()+300.0,ctx.account,ctx.region,cluster_name,group_name])?;
                db.execute("UPDATE eks_nodegroup_updates SET document=json_set(document,'$.status','Cancelled') WHERE account=?1 AND region=?2 AND cluster=?3 AND nodegroup=?4 AND json_extract(document,'$.status')='InProgress'",params![ctx.account,ctx.region,cluster_name,group_name])?;
                save(db, ctx, &doc, &internal)?;
            }
            Ok(json!({"nodegroup":doc}))
        }
        "DescribeUpdate" => {
            let value:Option<String>=db.query_row("SELECT document FROM eks_nodegroup_updates WHERE account=?1 AND region=?2 AND cluster=?3 AND nodegroup=?4 AND id=?5",params![ctx.account,ctx.region,cluster_name,group_name,required(input,"updateId")?],|r|r.get(0)).optional()?;
            Ok(json!({"update":serde_json::from_str::<Value>(&value.ok_or_else(missing)?)?}))
        }
        "ListUpdates" => {
            let mut statement=db.prepare("SELECT id FROM eks_nodegroup_updates WHERE account=?1 AND region=?2 AND cluster=?3 AND nodegroup=?4")?;
            let values = statement
                .query_map(
                    params![ctx.account, ctx.region, cluster_name, group_name],
                    |r| r.get::<_, String>(0),
                )?
                .map(|v| v.map(|s| json!(s)))
                .collect::<Result<Vec<_>, _>>()?;
            access::page(
                input,
                json!([ctx.account, ctx.region, internal["id"], action]),
                values,
                None,
                "updateIds",
            )
        }
        "UpdateNodegroupConfig" => {
            if internal["scalingOwner"] == "remote"
                && prepared.is_none_or(|v| v["scalingOwner"] != "remote")
            {
                return Err(Error::new(
                    "ServiceDisabled",
                    "Use discovery to update the managed Auto Scaling owner",
                ));
            }

            fields(
                input,
                &[
                    "clusterName",
                    "nodegroupName",
                    "labels",
                    "taints",
                    "scalingConfig",
                    "updateConfig",
                    "nodeRepairConfig",
                    "clientRequestToken",
                ],
            )?;
            if let Some(token) = token(input)? {
                let row:Option<(String,String)>=db.query_row("SELECT document,request FROM eks_nodegroup_updates WHERE account=?1 AND region=?2 AND cluster=?3 AND nodegroup=?4 AND token=?5",params![ctx.account,ctx.region,cluster_name,group_name,token],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
                if let Some((doc, request)) = row {
                    if serde_json::from_str::<Value>(&request)? != *input {
                        return Err(invalid(
                            "clientRequestToken was used with different parameters",
                        ));
                    }
                    return Ok(json!({"update":serde_json::from_str::<Value>(&doc)?}));
                }
            }
            if !matches!(doc["status"].as_str(), Some("ACTIVE" | "DEGRADED")) {
                return Err(in_use("Node group is not active"));
            }
            let mut parameters = vec![];
            if let Some(value) = input.get("scalingConfig") {
                doc["scalingConfig"] = scaling(value, Some(&doc["scalingConfig"]))?;
                compute::update_scaling(db, ctx, &doc, &internal)?;
                for key in ["minSize", "maxSize", "desiredSize"] {
                    if let Some(v) = value.get(key) {
                        let kind = format!("{}{}", key[..1].to_ascii_uppercase(), &key[1..]);
                        parameters.push(json!({"type":kind,"value":v.to_string()}));
                    }
                }
            }
            if let Some(value) = input.get("labels") {
                fields(value, &["addOrUpdateLabels", "removeLabels"])?;
                if let Some(removed) = value.get("removeLabels") {
                    for key in strings(removed, 0, 50)? {
                        if value["addOrUpdateLabels"].get(key).is_some() {
                            return Err(invalid("Cannot add and remove the same label"));
                        }
                    }
                }
                if let Some(added) = value.get("addOrUpdateLabels") {
                    labels(added)?;
                    doc["labels"]
                        .as_object_mut()
                        .expect("labels")
                        .extend(added.as_object().expect("labels").clone());
                    parameters.push(json!({"type":"LabelsToAdd","value":added.to_string()}));
                }
                if let Some(removed) = value.get("removeLabels") {
                    for key in strings(removed, 0, 50)? {
                        label_key(key)?;
                        doc["labels"].as_object_mut().expect("labels").remove(key);
                    }
                    parameters.push(json!({"type":"LabelsToRemove","value":removed.to_string()}));
                }
                labels(&doc["labels"])?;
            }
            if let Some(value) = input.get("taints") {
                fields(value, &["addOrUpdateTaints", "removeTaints"])?;
                for key in ["addOrUpdateTaints", "removeTaints"] {
                    if let Some(changes) = value.get(key) {
                        taints(changes)?;
                    }
                }
                if value["removeTaints"].as_array().is_some_and(|removed| {
                    removed.iter().any(|r| {
                        value["addOrUpdateTaints"].as_array().is_some_and(|added| {
                            added
                                .iter()
                                .any(|a| a["key"] == r["key"] && a["effect"] == r["effect"])
                        })
                    })
                }) {
                    return Err(invalid("Cannot add and remove the same taint"));
                }
                for (key, kind) in [
                    ("removeTaints", "TaintsToRemove"),
                    ("addOrUpdateTaints", "TaintsToAdd"),
                ] {
                    if let Some(changes) = value.get(key) {
                        for t in changes.as_array().expect("taints") {
                            doc["taints"]
                                .as_array_mut()
                                .expect("taints")
                                .retain(|v| v["key"] != t["key"] || v["effect"] != t["effect"]);
                            if key == "addOrUpdateTaints" {
                                doc["taints"]
                                    .as_array_mut()
                                    .expect("taints")
                                    .push(t.clone());
                            }
                        }
                        parameters.push(json!({"type":kind,"value":changes.to_string()}));
                    }
                }
                taints(&doc["taints"])?;
            }
            if let Some(value) = input.get("updateConfig") {
                doc["updateConfig"] = update_config(value)?;
                for (k, v) in value.as_object().expect("config") {
                    parameters.push(json!({"type":format!("{}{}",k[..1].to_ascii_uppercase(),&k[1..]),"value":v.as_str().map(str::to_owned).unwrap_or_else(||v.to_string())}));
                }
            }
            if let Some(value) = input.get("nodeRepairConfig") {
                repair(value)?;
                doc["nodeRepairConfig"] = value.clone();
                parameters.push(json!({"type":"NodeRepairEnabled","value":"false"}));
            }
            if parameters.is_empty() {
                return Err(invalid("No node group update supplied"));
            }
            doc["status"] = json!("UPDATING");
            doc["modifiedAt"] = json!(now());
            internal["generation"] = json!(internal["generation"].as_u64().unwrap_or(0) + 1);
            // A scale-in can spend up to 15 minutes draining pods.
            internal["deadline"] = json!(now() + 1800.0);
            let id = uuid::Uuid::new_v4().to_string();
            internal["update"] = json!(id);
            let update = json!({"id":id,"status":"InProgress","type":"ConfigUpdate","createdAt":now(),"params":parameters,"errors":[]});
            db.execute("INSERT INTO eks_nodegroup_updates(account,region,cluster,nodegroup,id,token,request,document) VALUES(?1,?2,?3,?4,?5,?6,?7,?8)",params![ctx.account,ctx.region,cluster_name,group_name,id,token(input)?,input.to_string(),update.to_string()])?;
            save(db, ctx, &doc, &internal)?;
            Ok(json!({"update":update}))
        }
        _ => Err(Error::unsupported(action)),
    }
}
pub(super) fn tag(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let arn = required(input, "resourceArn")?;
    let row:Option<(String,String)>=db.query_row("SELECT document,internal FROM eks_nodegroups WHERE account=?1 AND region=?2 AND json_extract(document,'$.nodegroupArn')=?3",params![ctx.account,ctx.region,arn],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    let (doc, internal) = row.ok_or_else(missing)?;
    let mut doc: Value = serde_json::from_str(&doc)?;
    let internal: Value = serde_json::from_str(&internal)?;
    if action == "ListTagsForResource" {
        return Ok(json!({"tags":doc["tags"]}));
    }
    if doc["status"] == "DELETING" {
        return Err(in_use("Node group is deleting"));
    }
    if action == "TagResource" {
        doc["tags"]
            .as_object_mut()
            .expect("tags")
            .extend(tags(&input["tags"])?.as_object().expect("tags").clone());
        tags(&doc["tags"])?;
    } else {
        for key in strings(&input["tagKeys"], 1, 50)? {
            doc["tags"].as_object_mut().expect("tags").remove(key);
        }
    }
    save(db, ctx, &doc, &internal)?;
    Ok(json!({}))
}

pub(super) fn validate_role(ctx: &Context, role: &str) -> Result<(), Error> {
    if !role.starts_with(&format!(
        "arn:{}:iam::{}:role/",
        ctx.partition(),
        ctx.account
    )) {
        return Err(invalid("nodeRole must be an IAM role in this account"));
    }
    access::validate_principal(ctx, role)
}

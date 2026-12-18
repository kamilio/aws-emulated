//! Membership changes over existing local EC2 inventory; the normal reconciler owns scaling.
use super::*;

pub(super) fn terminate(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    if !strings(input, "InstanceIds").is_empty() {
        return Err(Error::unsupported("Batch instance termination"));
    }
    let iid = required(input, "InstanceId")?;
    required(input, "ShouldDecrementDesiredCapacity")?;
    let decrement = boolean(input, "ShouldDecrementDesiredCapacity", false)?;
    let group = groups(db, ctx)?
        .into_iter()
        .find(|group| group["Instances"].as_array().into_iter().flatten().any(|m| m["InstanceId"] == iid))
        .ok_or_else(|| invalid("Instance is not part of an Auto Scaling group"))?;
    let name = required(&group, "AutoScalingGroupName")?;
    if input.get("AutoScalingGroupName").is_some() && input["AutoScalingGroupName"] != name {
        return Err(invalid("Instance does not belong to this group"));
    }
    let (mut group, mut internal) = load(db, ctx, name)?;
    let name = name.to_owned();
    if catalog::remote(db, &internal)? || internal["elbv2Owner"] == "remote" {
        return Err(Error::unsupported("Instance termination requires local EC2 and target-group ownership"));
    }
    if internal["deleting"] == true
        || internal.get("task").is_some()
        || internal.get("targetTask").is_some()
        || internal.get("healthReplacement").is_some()
        || refreshes::active(db, ctx, &name)?.is_some()
        || lifecycle::waiting(&internal, iid)
    {
        return Err(Error::new("ResourceContention", "Wait for the active group operation before terminating an instance"));
    }
    let member = group["Instances"].as_array_mut().unwrap().iter_mut()
        .find(|m| m["InstanceId"] == iid).unwrap();
    if !matches!(text(member, "LifecycleState"), "InService" | "Standby") {
        return Err(invalid("Instance lifecycle state does not allow termination"));
    }
    member["LifecycleState"] = json!("Terminating");
    let desired = group["DesiredCapacity"].as_i64().unwrap() - i64::from(decrement);
    if desired < group["MinSize"].as_i64().unwrap() {
        return Err(invalid("Resulting desired capacity is below the group minimum"));
    }
    group["DesiredCapacity"] = json!(desired);
    let id = uuid::Uuid::new_v4().to_string();
    let now = chrono::Utc::now();
    targets::reconcile(db, ctx, &group, &mut internal, &Value::Null)?;
    let ready = targets::termination_deadline(db, ctx, &group, &internal, iid, &Value::Null)?;
    lifecycle::begin(db, ctx, &mut group, &mut internal, iid, "AutoScalingGroup", "EC2", &id, now.timestamp())?;
    let activity = json!({"ActivityId":id,"AutoScalingGroupName":name,"Description":format!("Terminating EC2 instance: {iid}"),"Cause":"User requested instance termination","StartTime":now.to_rfc3339(),"StatusCode":"InProgress","Progress":0,"Details":"{}"});
    runtime::activity(db, ctx, &name, &id, &activity)?;
    internal["task"] = json!({"kind":"terminate","id":id,"instance":iid,"request":{"InstanceId.1":iid},"readyAt":ready});
    internal["nextAttempt"] = json!(0);
    if decrement {
        for key in ["stepLaunches", "stepDecision"] {
            internal.as_object_mut().unwrap().remove(key);
        }
    }
    save(db, ctx, &group, &internal)?;
    Ok(json!({"Activity":activity}))
}

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let name = required(input, "AutoScalingGroupName")?;
    let (mut group, mut internal) = load(db, ctx, name)?;
    if catalog::remote(db, &internal)? || internal["elbv2Owner"] == "remote" {
        return Err(Error::unsupported(
            "Membership changes require local EC2 and target-group ownership",
        ));
    }
    if internal["deleting"] == true
        || internal.get("task").is_some()
        || internal.get("targetTask").is_some()
        || internal.get("healthReplacement").is_some()
        || refreshes::active(db, ctx, name)?.is_some()
    {
        return Err(Error::new(
            "ResourceContention",
            "Wait for the active group operation before changing membership",
        ));
    }
    let ids = strings(input, "InstanceIds");
    if !(1..=20).contains(&ids.len()) || ids.iter().collect::<BTreeSet<_>>().len() != ids.len() {
        return Err(invalid("Specify 1 to 20 distinct InstanceIds"));
    }
    let decrement = if matches!(action, "EnterStandby" | "DetachInstances") {
        required(input, "ShouldDecrementDesiredCapacity")?;
        boolean(input, "ShouldDecrementDesiredCapacity", false)?
    } else {
        false
    };
    let previous = group["DesiredCapacity"].as_i64().unwrap();
    let desired = previous
        + if matches!(action, "AttachInstances" | "ExitStandby") {
            ids.len() as i64
        } else if decrement {
            -(ids.len() as i64)
        } else {
            0
        };
    if desired < group["MinSize"].as_i64().unwrap() || desired > group["MaxSize"].as_i64().unwrap() {
        return Err(invalid(
            "Resulting desired capacity is outside the group limits",
        ));
    }
    let attaching = action == "AttachInstances";
    let mut members = group["Instances"].as_array().unwrap().clone();
    let mut instances = Vec::new();
    for id in &ids {
        let member = members.iter().find(|m| m["InstanceId"] == *id);
        if attaching {
            if member.is_some() {
                return Err(invalid("Instance already belongs to this group"));
            }
            let claimed:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM autoscaling_groups,json_each(document,'$.Instances') WHERE account=?1 AND region=?2 AND json_extract(value,'$.InstanceId')=?3)",params![ctx.account,ctx.region,id],|r|r.get(0))?;
            if claimed {
                return Err(invalid("Instance already belongs to an Auto Scaling group"));
            }
        } else {
            let member = member.ok_or_else(|| invalid("Instance does not belong to this group"))?;
            if !match action {
                "EnterStandby" => member["LifecycleState"] == "InService",
                "ExitStandby" => member["LifecycleState"] == "Standby",
                _ => matches!(text(member, "LifecycleState"), "InService" | "Standby"),
            } {
                return Err(invalid(
                    "Instance lifecycle state does not allow this operation",
                ));
            }
            if lifecycle::waiting(&internal, id) {
                return Err(Error::new(
                    "ResourceContention",
                    "Instance has an active lifecycle action",
                ));
            }
        }
        let instance = catalog::resource(db, ctx, "instance", id, &Value::Null).map_err(|e| {
            if e.code == "InvalidInstanceID.NotFound" {
                invalid("Instance does not exist in this account and region")
            } else {
                e
            }
        })?;
        if matches!(action, "AttachInstances" | "ExitStandby")
            && instance["instanceState"]["name"] != "running"
        {
            return Err(invalid("Instance must be running"));
        }
        if attaching {
            let zone = required(&instance["placement"], "availabilityZone")?;
            if !group["AvailabilityZones"]
                .as_array()
                .is_some_and(|zones| zones.iter().any(|z| z == zone))
            {
                return Err(invalid(
                    "Instance Availability Zone is not enabled in this group",
                ));
            }
            let subnet = text(&group, "VPCZoneIdentifier")
                .split(',')
                .next()
                .filter(|v| !v.is_empty())
                .ok_or_else(|| invalid("Group requires a VPC subnet"))?;
            let subnet = catalog::resource(db, ctx, "subnet", subnet, &Value::Null)?;
            if instance["vpcId"] != subnet["vpcId"] {
                return Err(invalid("Instance VPC does not match the group"));
            }
        }
        let raw:String=db.query_row("SELECT attributes FROM ec2_resources WHERE account=?1 AND region=?2 AND kind='instance' AND id=?3",params![ctx.account,ctx.region,id],|r|r.get(0))?;
        let attrs: Value = serde_json::from_str(&raw)?;
        if attrs
            .get("autoScalingOwner")
            .is_some_and(|owner| attaching || *owner != group["AutoScalingGroupARN"])
        {
            return Err(invalid("Instance is owned by another group"));
        }
        instances.push((id.clone(), instance, attrs));
    }
    let now = chrono::Utc::now();
    let mut activities = Vec::new();
    for (id, mut instance, mut attrs) in instances {
        if attaching {
            attrs["autoScalingOwner"] = group["AutoScalingGroupARN"].clone();
            if !instance["tagSet"].is_array() {
                instance["tagSet"] = json!([]);
            }
            let tags = instance["tagSet"].as_array_mut().unwrap();
            for tag in group["Tags"]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|tag| tag["PropagateAtLaunch"] == true)
            {
                tags.retain(|t| t["key"] != tag["Key"]);
                tags.push(json!({"key":tag["Key"],"value":tag["Value"]}));
            }
            tags.retain(|t| t["key"] != "aws:autoscaling:groupName");
            tags.push(json!({"key":"aws:autoscaling:groupName","value":name}));
            let mut member = json!({"InstanceId":id,"InstanceType":instance["instanceType"],"AvailabilityZone":instance["placement"]["availabilityZone"],"LifecycleState":"InService","HealthStatus":"Healthy","ProtectedFromScaleIn":group["NewInstancesProtectedFromScaleIn"].as_bool().unwrap_or(false)});
            if let Some(template) = instance.get("launchTemplate") {
                member["LaunchTemplate"] = json!({"LaunchTemplateId":template["launchTemplateId"],"LaunchTemplateName":template["launchTemplateName"],"Version":template["version"]});
            }
            members.push(member);
            for field in ["memberTimes", "healthStarts", "subnets"] {
                if !internal[field].is_object() {
                    internal[field] = json!({});
                }
            }
            internal["memberTimes"][&id] = json!(now.timestamp());
            internal["healthStarts"][&id] = json!(now.timestamp());
            internal["subnets"][&id] = instance["subnetId"].clone();
        } else if action == "DetachInstances" {
            members.retain(|m| m["InstanceId"] != id);
            attrs.as_object_mut().unwrap().remove("autoScalingOwner");
            if let Some(tags) = instance["tagSet"].as_array_mut() {
                tags.retain(|t| t["key"] != "aws:autoscaling:groupName");
            }
            for key in [
                "memberTimes",
                "healthStarts",
                "memberWarmups",
                "subnets",
                "bypassGrace",
            ] {
                if let Some(map) = internal[key].as_object_mut() {
                    map.remove(&id);
                }
            }
        } else {
            let member = members.iter_mut().find(|m| m["InstanceId"] == id).unwrap();
            member["LifecycleState"] = json!(if action == "EnterStandby" {
                "Standby"
            } else {
                "InService"
            });
            if action == "ExitStandby" {
                member["HealthStatus"] = json!("Healthy");
                if !internal["healthStarts"].is_object() {
                    internal["healthStarts"] = json!({});
                }
                internal["healthStarts"][&id] = json!(now.timestamp());
                if let Some(map) = internal["bypassGrace"].as_object_mut() {
                    map.remove(&id);
                }
            }
        }
        if attaching || action == "DetachInstances" {
            db.execute("UPDATE ec2_resources SET document=?1,attributes=?2 WHERE account=?3 AND region=?4 AND kind='instance' AND id=?5",params![instance.to_string(),attrs.to_string(),ctx.account,ctx.region,id])?;
        }
        let activity_id = uuid::Uuid::new_v4().to_string();
        let activity = json!({"ActivityId":activity_id,"AutoScalingGroupName":name,"Description":format!("{action}: {id}"),"Cause":format!("User requested {action}"),"StartTime":now.to_rfc3339(),"EndTime":now.to_rfc3339(),"StatusCode":"Successful","StatusMessage":"Group membership updated","Progress":100,"Details":json!({"InstanceId":id,"PreviousCapacity":previous,"DesiredCapacity":desired}).to_string()});
        db.execute("INSERT INTO autoscaling_activities(id,account,region,group_name,document) VALUES(?1,?2,?3,?4,?5)",params![activity_id,ctx.account,ctx.region,name,activity.to_string()])?;
        activities.push(activity);
    }
    group["Instances"] = json!(members);
    group["DesiredCapacity"] = json!(desired);
    internal["nextAttempt"] = json!(0);
    if desired != previous {
        for key in ["stepLaunches", "stepDecision"] {
            internal.as_object_mut().unwrap().remove(key);
        }
    }
    targets::reconcile(db, ctx, &group, &mut internal, &Value::Null)?;
    save(db, ctx, &group, &internal)?;
    Ok(if attaching {
        json!({})
    } else {
        json!({"Activities":activities})
    })
}

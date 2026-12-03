//! Durable handoff of managed Kubernetes membership to its Auto Scaling owner.
use crate::{Context, Error, Store};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};

fn required<'a>(v: &'a Value, key: &str) -> Result<&'a str, Error> {
    v[key]
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| Error::new("ValidationError", format!("{key} is required")))
}
fn contention(message: &str) -> Error {
    let mut error = Error::new("ResourceContention", message);
    error.status = axum::http::StatusCode::INTERNAL_SERVER_ERROR;
    error
}
fn group(db: &Connection, ctx: &Context, name: &str) -> Result<Option<(Value, Value)>, Error> {
    let row: Option<(String,String)> = db.query_row("SELECT document,internal FROM autoscaling_groups WHERE account=?1 AND region=?2 AND name=?3",params![ctx.account,ctx.region,name],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    row.map(|(d, i)| Ok((serde_json::from_str(&d)?, serde_json::from_str(&i)?)))
        .transpose()
}
fn save(db: &Connection, ctx: &Context, doc: &Value, attrs: &Value) -> Result<(), Error> {
    db.execute("UPDATE autoscaling_groups SET document=?1,internal=?2 WHERE account=?3 AND region=?4 AND name=?5",params![doc.to_string(),attrs.to_string(),ctx.account,ctx.region,required(doc,"AutoScalingGroupName")?])?;
    Ok(())
}

fn invalid() -> Error {
    Error::new("ValidationError", "Invalid managed EKS scaling group")
}
fn validate_group(ctx: &Context, owner: &str, doc: &Value, attrs: &Value) -> Result<(), Error> {
    let name = required(doc, "AutoScalingGroupName")?;
    let arn = required(doc, "AutoScalingGroupARN")?;
    let prefix = format!(
        "arn:{}:autoscaling:{}:{}:autoScalingGroup:",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    let suffix = format!(":autoScalingGroupName/{name}");
    let id = arn
        .strip_prefix(&prefix)
        .and_then(|v| v.strip_suffix(&suffix))
        .ok_or_else(invalid)?;
    if uuid::Uuid::parse_str(id).is_err()
        || !name.starts_with("eks-")
        || !name.ends_with(owner)
        || attrs["eks"]["groupId"] != owner
        || attrs["eks"]["remote"] != true
        || attrs["eks"]["runtime"] != "eks"
        || attrs.get("eksTask").is_some()
    {
        return Err(invalid());
    }
    required(&attrs["eks"], "cluster")?;
    required(&attrs["eks"], "nodegroup")?;
    let min = doc["MinSize"]
        .as_i64()
        .filter(|v| *v >= 0)
        .ok_or_else(invalid)?;
    let max = doc["MaxSize"]
        .as_i64()
        .filter(|v| (1..=1000).contains(v))
        .ok_or_else(invalid)?;
    let desired = doc["DesiredCapacity"]
        .as_i64()
        .filter(|v| *v >= 0)
        .ok_or_else(invalid)?;
    if min > max || desired > max || (desired < min && attrs["deleting"] != true) {
        return Err(invalid());
    }
    for key in [
        "Instances",
        "SuspendedProcesses",
        "EnabledMetrics",
        "LoadBalancerNames",
        "TargetGroupARNs",
        "TerminationPolicies",
        "Tags",
        "AvailabilityZones",
    ] {
        if !doc[key].is_array() {
            return Err(invalid());
        }
    }
    for key in ["HealthCheckGracePeriod", "DefaultCooldown"] {
        if doc[key].as_i64().is_none_or(|v| v < 0) {
            return Err(invalid());
        }
    }
    for key in ["CapacityRebalance", "NewInstancesProtectedFromScaleIn"] {
        if !doc[key].is_boolean() {
            return Err(invalid());
        }
    }
    for key in [
        "VPCZoneIdentifier",
        "CreatedTime",
        "HealthCheckType",
        "ServiceLinkedRoleARN",
    ] {
        required(doc, key)?;
    }
    for key in ["LaunchTemplateId", "LaunchTemplateName", "Version"] {
        required(&doc["LaunchTemplate"], key)?;
    }
    let times = attrs["memberTimes"].as_object().ok_or_else(invalid)?;
    if times.values().any(|v| v.as_i64().is_none_or(|v| v < 0))
        || attrs["nextAttempt"].as_f64().is_none_or(|v| v < 0.0)
        || attrs
            .get("lastScale")
            .is_some_and(|v| v.as_i64().is_none_or(|v| v < 0))
        || !attrs["createdWithTargets"].is_array()
    {
        return Err(invalid());
    }
    let mut ids = std::collections::HashSet::new();
    for member in doc["Instances"].as_array().ok_or_else(invalid)? {
        let id = required(member, "InstanceId")?;
        if !ids.insert(id)
            || !id.starts_with("i-")
            || !matches!(
                member["LifecycleState"].as_str(),
                Some("Pending" | "InService" | "Terminating")
            )
            || !matches!(
                member["HealthStatus"].as_str(),
                Some("Healthy" | "Unhealthy")
            )
            || !member["ProtectedFromScaleIn"].is_boolean()
            || member["LaunchTemplate"] != doc["LaunchTemplate"]
        {
            return Err(invalid());
        }
        required(member, "InstanceType")?;
        required(member, "AvailabilityZone")?;
    }
    Ok(())
}

fn unchanged_except(before: &Value, after: &Value, keys: &[&str]) -> bool {
    let (Some(mut before), Some(mut after)) =
        (before.as_object().cloned(), after.as_object().cloned())
    else {
        return false;
    };
    for key in keys {
        before.remove(*key);
        after.remove(*key);
    }
    before == after
}

pub fn handle(store: &Store, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    if !matches!(action, "ReserveEksScaling" | "FinishEksScaling") {
        return Err(Error::unsupported(action));
    }
    let owner = required(input, "owner")?;
    let token = required(input, "token")?;
    if [owner, token]
        .iter()
        .any(|v| v.len() != 32 || !v.bytes().all(|b| b.is_ascii_hexdigit()))
    {
        return Err(Error::new(
            "ValidationError",
            "Invalid EKS scaling ownership token",
        ));
    }
    let sequence = input["sequence"]
        .as_i64()
        .filter(|v| *v > 0)
        .ok_or_else(|| Error::new("ValidationError", "A positive handoff sequence is required"))?;
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let receipt:Option<(String,i64,String,bool)>=tx.query_row("SELECT token,sequence,response,finished FROM autoscaling_eks_requests WHERE account=?1 AND region=?2 AND owner=?3",params![ctx.account,ctx.region,owner],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).optional()?;
    if let Some((saved_token, saved_sequence, response, finished)) = &receipt {
        if sequence < *saved_sequence {
            return if action == "FinishEksScaling" {
                Ok(Value::Null)
            } else {
                Err(contention("The scaling handoff was superseded"))
            };
        }
        if sequence == *saved_sequence {
            if saved_token != token {
                return Err(contention(
                    "The handoff sequence belongs to another request",
                ));
            }
            if action == "ReserveEksScaling" {
                if *finished {
                    return Err(contention("The EKS scaling handoff has already finished"));
                }
                return Ok(serde_json::from_str(response)?);
            }
            if *finished {
                return Ok(serde_json::from_str(response)?);
            }
        } else if !finished {
            return Err(contention("Another EKS scaling handoff is in progress"));
        }
    }
    let reserved = receipt.as_ref().is_some_and(|r| r.1 == sequence);
    let binding:Option<(String,bool)>=tx.query_row("SELECT group_name,released FROM autoscaling_eks_owners WHERE account=?1 AND region=?2 AND owner=?3",params![ctx.account,ctx.region,owner],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    if action == "ReserveEksScaling" {
        let name = if let Some((name, released)) = binding {
            if released {
                receipt_save(&tx, ctx, owner, token, sequence, &Value::Null, false)?;
                tx.commit()?;
                return Ok(Value::Null);
            }
            name
        } else {
            let doc = &input["create"]["group"];
            let attrs = &input["create"]["internal"];
            let name = required(doc, "AutoScalingGroupName")?;
            validate_group(ctx, owner, doc, attrs)?;
            if doc["Instances"] != json!([]) || attrs.get("deleting").is_some() {
                return Err(Error::new(
                    "ValidationError",
                    "Invalid managed EKS scaling group",
                ));
            }
            if group(&tx, ctx, name)?.is_some() {
                return Err(contention(
                    "The managed scaling group name is already owned",
                ));
            }
            #[cfg(feature = "iam")]
            crate::iam::ensure_service_linked_role(&tx, ctx, "autoscaling.amazonaws.com", None)?;
            tx.execute("INSERT INTO autoscaling_groups(account,region,name,document,internal) VALUES(?1,?2,?3,?4,?5)",params![ctx.account,ctx.region,name,doc.to_string(),attrs.to_string()])?;
            tx.execute("INSERT INTO autoscaling_eks_owners(account,region,owner,group_name,released) VALUES(?1,?2,?3,?4,0)",params![ctx.account,ctx.region,owner,name])?;
            name.to_owned()
        };
        let (doc, mut attrs) = group(&tx, ctx, &name)?
            .ok_or_else(|| contention("The managed scaling group is missing"))?;
        if attrs["eks"]["groupId"] != owner || attrs["eks"]["remote"] != true {
            return Err(contention("Managed scaling group ownership mismatch"));
        }
        if attrs.get("eksTask").is_some() {
            return Err(contention("Another EKS scaling handoff is in progress"));
        }
        let response = json!([doc, attrs]);
        attrs["eksTask"] = json!(token);
        save(&tx, ctx, &doc, &attrs)?;
        receipt_save(&tx, ctx, owner, token, sequence, &response, false)?;
        tx.commit()?;
        return Ok(response);
    }
    let mut response = Value::Null;
    if reserved {
        if let Some((name, false)) = binding {
            let (old, mut attrs) = group(&tx, ctx, &name)?
                .ok_or_else(|| contention("The managed scaling group is missing"))?;
            if attrs["eks"]["groupId"] != owner || attrs["eksTask"] != token {
                return Err(contention("Managed scaling handoff ownership mismatch"));
            }
            let mut doc = old.clone();
            let result = &input["result"];
            if !result.is_null() {
                doc = result["group"].clone();
                let proposed = &result["internal"];
                validate_group(ctx, owner, &doc, proposed)?;
                if !unchanged_except(
                    &old,
                    &doc,
                    &["MinSize", "MaxSize", "DesiredCapacity", "Instances"],
                ) || !unchanged_except(
                    &attrs,
                    proposed,
                    &["eksTask", "memberTimes", "lastScale", "nextAttempt"],
                ) || result.get("delete").is_some_and(|v| !v.is_boolean())
                {
                    return Err(invalid());
                }
                for member in doc["Instances"].as_array().ok_or_else(invalid)? {
                    if let Some(previous) = old["Instances"]
                        .as_array()
                        .ok_or_else(invalid)?
                        .iter()
                        .find(|v| v["InstanceId"] == member["InstanceId"])
                    {
                        if !unchanged_except(previous, member, &["LifecycleState"]) {
                            return Err(invalid());
                        }
                    }
                }
                attrs = proposed.clone();
                activities(&tx, ctx, &old, &doc)?;
            }
            attrs
                .as_object_mut()
                .ok_or_else(|| Error::internal("Invalid managed scaling state"))?
                .remove("eksTask");
            if result["delete"] == true {
                if doc["Instances"] != json!([]) {
                    return Err(contention("Managed workers still exist"));
                }
                tx.execute(
                    "DELETE FROM autoscaling_groups WHERE account=?1 AND region=?2 AND name=?3",
                    params![ctx.account, ctx.region, name],
                )?;
                tx.execute("UPDATE autoscaling_eks_owners SET released=1 WHERE account=?1 AND region=?2 AND owner=?3",params![ctx.account,ctx.region,owner])?;
            } else {
                save(&tx, ctx, &doc, &attrs)?;
                response = json!([doc, attrs]);
            }
        }
    }
    // Remember a cancelled request even before Reserve arrives. A timed-out
    // acquisition must never lock or recreate a group after source recovery.
    receipt_save(&tx, ctx, owner, token, sequence, &response, true)?;
    tx.commit()?;
    Ok(response)
}

#[allow(clippy::too_many_arguments)]
fn receipt_save(
    db: &Connection,
    ctx: &Context,
    owner: &str,
    token: &str,
    sequence: i64,
    response: &Value,
    finished: bool,
) -> Result<(), Error> {
    db.execute("INSERT INTO autoscaling_eks_requests(account,region,token,owner,sequence,response,finished) VALUES(?1,?2,?3,?4,?5,?6,?7) ON CONFLICT(account,region,owner) DO UPDATE SET token=excluded.token,sequence=excluded.sequence,response=excluded.response,finished=excluded.finished",params![ctx.account,ctx.region,token,owner,sequence,response.to_string(),finished])?;
    Ok(())
}

fn activities(db: &Connection, ctx: &Context, old: &Value, doc: &Value) -> Result<(), Error> {
    let before = old["Instances"]
        .as_array()
        .ok_or_else(|| Error::internal("Invalid managed membership"))?;
    let after = doc["Instances"]
        .as_array()
        .ok_or_else(|| Error::internal("Invalid managed membership"))?;
    for member in after {
        if member["LifecycleState"] == "InService"
            && before
                .iter()
                .find(|v| v["InstanceId"] == member["InstanceId"])
                .is_none_or(|v| v["LifecycleState"] != "InService")
        {
            activity(db, ctx, doc, member, "launch")?;
        }
    }
    for member in before {
        if !after
            .iter()
            .any(|v| v["InstanceId"] == member["InstanceId"])
        {
            activity(db, ctx, doc, member, "terminate")?;
        }
    }
    Ok(())
}
pub(crate) fn activity(
    db: &Connection,
    ctx: &Context,
    asg: &Value,
    member: &Value,
    operation: &str,
) -> Result<(), Error> {
    let id = uuid::Uuid::new_v4().to_string();
    let stamp = chrono::Utc::now().to_rfc3339();
    let doc = json!({"ActivityId":id,"AutoScalingGroupName":asg["AutoScalingGroupName"],"AutoScalingGroupARN":asg["AutoScalingGroupARN"],"Description":format!("Managed worker {operation}: {}",member["InstanceId"].as_str().unwrap_or_default()),"Cause":"Reconciling managed Kubernetes capacity","StartTime":stamp,"EndTime":stamp,"StatusCode":"Successful","Progress":100,"Details":json!({"Availability Zone":member["AvailabilityZone"]}).to_string()});
    db.execute("INSERT INTO autoscaling_activities(id,account,region,group_name,document) VALUES(?1,?2,?3,?4,?5)",params![id,ctx.account,ctx.region,asg["AutoScalingGroupName"].as_str(),doc.to_string()])?;
    Ok(())
}

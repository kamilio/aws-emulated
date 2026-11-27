//! Capacity changes shared by EC2 Auto Scaling's API and CloudWatch actions.
use crate::{Context, Error};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};

pub fn execute(
    db: &Connection,
    ctx: &Context,
    arn: &str,
    honor_cooldown: bool,
    alarm: Option<&Value>,
) -> Result<(), Error> {
    let raw: Option<String> = db
        .query_row(
            "SELECT document FROM autoscaling_policies WHERE account=?1 AND region=?2 AND arn=?3",
            params![ctx.account, ctx.region, arn],
            |r| r.get(0),
        )
        .optional()?;
    let policy: Value = serde_json::from_str(
        &raw.ok_or_else(|| Error::new("ValidationError", "Scaling policy not found"))?,
    )?;
    let name = policy["AutoScalingGroupName"].as_str().expect("group name");
    let (raw, private): (String,String) = db.query_row("SELECT document,internal FROM autoscaling_groups WHERE account=?1 AND region=?2 AND name=?3",params![ctx.account,ctx.region,name],|r|Ok((r.get(0)?,r.get(1)?)))?;
    let mut group: Value = serde_json::from_str(&raw)?;
    let mut internal: Value = serde_json::from_str(&private)?;
    if internal["deleting"] == true {
        return Err(Error::new(
            "ResourceContention",
            "Group deletion is in progress",
        ));
    }
    let clock = chrono::Utc::now().timestamp();
    let current = group["DesiredCapacity"].as_i64().expect("desired capacity");
    let own_capacity = internal["policyTarget"].as_i64() == Some(current);
    let previous = if own_capacity {
        internal["policyCooldown"].as_i64()
    } else {
        None
    }
    .unwrap_or(group["DefaultCooldown"].as_i64().unwrap_or(300));
    let policy_until = if own_capacity {
        internal["policyUntil"].as_i64().unwrap_or(0)
    } else {
        0
    };
    let cooling = policy_until.max(
        internal["lastScale"]
            .as_i64()
            .unwrap_or(0)
            .saturating_add(previous),
    ) > clock;
    let suspended = group["SuspendedProcesses"]
        .as_array()
        .into_iter()
        .flatten()
        .any(|v| v["ProcessName"] == "AlarmNotification");
    let skip = if alarm.is_some() && policy["Enabled"] == false {
        Some("Scaling policy is disabled")
    } else if alarm.is_some() && suspended {
        Some("AlarmNotification is suspended")
    } else if honor_cooldown && (cooling || internal.get("task").is_some()) {
        if alarm.is_none() {
            return Err(Error::new(
                "ScalingActivityInProgress",
                "A scaling activity or cooldown is still in progress",
            ));
        }
        Some("Scaling activity or cooldown is still in progress")
    } else {
        None
    };
    let change = policy["ScalingAdjustment"].as_i64().expect("adjustment");
    let desired = match policy["AdjustmentType"].as_str().expect("adjustment type") {
        "ExactCapacity" => change as i128,
        "PercentChangeInCapacity" => {
            let magnitude = (current as i128 * (change as i128).abs() / 100).max(
                policy["MinAdjustmentMagnitude"]
                    .as_i64()
                    .or(policy["MinAdjustmentStep"].as_i64())
                    .unwrap_or(1) as i128,
            );
            current as i128
                + if change == 0 {
                    0
                } else {
                    magnitude * change.signum() as i128
                }
        }
        _ => current as i128 + change as i128,
    }
    .clamp(
        group["MinSize"].as_i64().expect("min") as i128,
        group["MaxSize"].as_i64().expect("max") as i128,
    ) as i64;
    let skip = skip.or(if desired == current {
        Some("Capacity is already at the requested value or group limit")
    } else {
        None
    });
    if skip.is_none() {
        group["DesiredCapacity"] = json!(desired);
        let cooldown = policy["Cooldown"]
            .as_i64()
            .unwrap_or(group["DefaultCooldown"].as_i64().unwrap_or(300));
        internal["policyCooldown"] = json!(cooldown);
        internal["policyTarget"] = json!(desired);
        internal["policyUntil"] = json!(clock.saturating_add(cooldown));
        internal["nextAttempt"] = json!(0);
        db.execute("UPDATE autoscaling_groups SET document=?4,internal=?5 WHERE account=?1 AND region=?2 AND name=?3",params![ctx.account,ctx.region,name,group.to_string(),internal.to_string()])?;
    }
    let id = uuid::Uuid::new_v4().to_string();
    let timestamp = chrono::Utc::now().to_rfc3339();
    let cause = match alarm {
        Some(alarm) => format!(
            "CloudWatch alarm {} invoked policy {}",
            alarm["AlarmName"].as_str().unwrap_or_default(),
            policy["PolicyName"].as_str().expect("name")
        ),
        None => format!(
            "User executed policy {}",
            policy["PolicyName"].as_str().expect("name")
        ),
    };
    let activity = json!({"ActivityId":id,"AutoScalingGroupName":name,"Description":format!("Executing scaling policy {}",policy["PolicyName"].as_str().expect("name")),"Cause":cause,"StartTime":timestamp,"EndTime":timestamp,"StatusCode":if skip.is_some(){"Cancelled"}else{"Successful"},"StatusMessage":skip.unwrap_or("Desired capacity updated"),"Progress":100,"Details":json!({"PreviousCapacity":current,"DesiredCapacity":if skip.is_some(){current}else{desired}}).to_string()});
    db.execute("INSERT INTO autoscaling_activities(id,account,region,group_name,document) VALUES(?1,?2,?3,?4,?5)",params![id,ctx.account,ctx.region,name,activity.to_string()])?;
    Ok(())
}

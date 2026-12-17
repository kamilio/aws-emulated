//! Capacity changes shared by EC2 Auto Scaling's API and CloudWatch actions.
mod discovered;
pub mod tracking;
use crate::{Context, Error};
pub use discovered::execute as execute_alarm_actions;
#[cfg(feature = "discovery")]
pub use discovered::execute_discovered as execute_discovered_alarm_actions;
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};

fn invalid(message: &str) -> Error {
    Error::new("ValidationError", message)
}

fn step_adjustment(
    policy: &Value,
    breach: Option<(f64, f64)>,
    alarm: Option<&Value>,
) -> Result<Option<i64>, Error> {
    let (metric, threshold) = if let Some(alarm) = alarm {
        let data: Value = alarm["StateReasonData"]
            .as_str()
            .and_then(|s| serde_json::from_str(s).ok())
            .ok_or_else(|| {
                invalid("Step scaling requires evaluated datapoints in StateReasonData")
            })?;
        let points = data["recentDatapoints"]
            .as_array()
            .filter(|p| !p.is_empty())
            .ok_or_else(|| invalid("Step scaling requires recentDatapoints"))?;
        let points: Vec<f64> = points
            .iter()
            .map(|p| {
                p.as_f64()
                    .filter(|n| n.is_finite())
                    .ok_or_else(|| invalid("Invalid recentDatapoints"))
            })
            .collect::<Result<_, _>>()?;
        let metric = match policy["MetricAggregationType"]
            .as_str()
            .unwrap_or("Average")
        {
            "Minimum" => points.iter().copied().fold(f64::INFINITY, f64::min),
            "Maximum" => points.iter().copied().fold(f64::NEG_INFINITY, f64::max),
            _ => points.iter().map(|v| v / points.len() as f64).sum(),
        };
        (
            metric,
            alarm["Threshold"]
                .as_f64()
                .ok_or_else(|| invalid("Invalid alarm threshold"))?,
        )
    } else {
        breach.ok_or_else(|| invalid("Step scaling requires MetricValue and BreachThreshold"))?
    };
    let difference = metric - threshold;
    if !metric.is_finite() || !threshold.is_finite() || !difference.is_finite() {
        return Err(invalid("Invalid metric breach"));
    }
    let above = difference > 0.0
        || (difference == 0.0
            && alarm.is_none_or(|a| {
                !a["ComparisonOperator"]
                    .as_str()
                    .unwrap_or_default()
                    .starts_with("Less")
            }));
    let step = policy["StepAdjustments"]
        .as_array()
        .expect("steps")
        .iter()
        .find(|s| {
            let lower = s["MetricIntervalLowerBound"]
                .as_f64()
                .unwrap_or(f64::NEG_INFINITY);
            let upper = s["MetricIntervalUpperBound"]
                .as_f64()
                .unwrap_or(f64::INFINITY);
            if above {
                difference >= lower && difference < upper
            } else {
                difference > lower && difference <= upper
            }
        });
    if step.is_none() && alarm.is_none() {
        return Err(invalid("No step interval matches the metric breach"));
    }
    Ok(step.map(|s| s["ScalingAdjustment"].as_i64().expect("adjustment")))
}

pub fn execute(
    db: &Connection,
    ctx: &Context,
    arn: &str,
    honor_cooldown: bool,
    breach: Option<(f64, f64)>,
    event: Option<&Value>,
    batch: Option<&str>,
) -> Result<(), Error> {
    execute_tracking(db, ctx, arn, honor_cooldown, breach, event, batch, None)
}

fn execute_tracking(
    db: &Connection,
    ctx: &Context,
    arn: &str,
    honor_cooldown: bool,
    breach: Option<(f64, f64)>,
    event: Option<&Value>,
    batch: Option<&str>,
    tracking_alarms: Option<&Value>,
) -> Result<(), Error> {
    let alarm = event.map(|e| &e["Alarm"]);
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
    if db.query_row("SELECT EXISTS(SELECT 1 FROM autoscaling_alarm_updates WHERE account=?1 AND region=?2 AND group_name=?3)",params![ctx.account,ctx.region,name],|r|r.get::<_,bool>(0))? {
        return Err(Error::new("ResourceContention","A target tracking policy update is pending"));
    }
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
    let tracked = policy["PolicyType"] == "TargetTrackingScaling";
    let dynamic = tracked || policy["PolicyType"] == "StepScaling";
    let change = if tracked {
        Some(0)
    } else if dynamic {
        step_adjustment(&policy, breach, alarm)?
    } else {
        Some(policy["ScalingAdjustment"].as_i64().expect("adjustment"))
    };
    let warmup = policy["EstimatedInstanceWarmup"]
        .as_i64()
        .or(group["DefaultInstanceWarmup"].as_i64())
        .unwrap_or(group["DefaultCooldown"].as_i64().unwrap_or(300));
    let members = group["Instances"].as_array().expect("instances");
    let member_count = members.len() as i64;
    let warming = members
        .iter()
        .filter(|m| {
            let id = m["InstanceId"].as_str().expect("instance");
            internal["memberWarmups"][id].as_i64().unwrap_or_else(|| {
                internal["memberTimes"][id]
                    .as_i64()
                    .unwrap_or(0)
                    .saturating_add(warmup)
            }) > clock
        })
        .count() as i64;
    let same_delivery = dynamic
        && event.is_some_and(|event| {
            internal["stepDecision"]["to"].as_i64() == Some(current)
                && (internal["stepDecision"]["event"] == event["EventId"]
                    || batch.is_some_and(|batch| internal["stepDecision"]["batch"] == batch))
        });
    let base = if dynamic {
        if same_delivery {
            internal["stepDecision"]["base"].as_i64().expect("capacity")
        } else {
            member_count - warming
        }
    } else {
        current
    };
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
    } else if !dynamic
        && honor_cooldown
        && (cooling
            || internal.get("task").is_some()
            || internal["lifecycleActions"]
                .as_array()
                .is_some_and(|actions| !actions.is_empty()))
    {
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
    let skip = skip.or(if change.is_none() {
        Some("No step interval matched the alarm breach")
    } else {
        None
    });
    let change = change.unwrap_or(0);
    let requested = if tracked {
        let remote = db.query_row("SELECT remote_cloudwatch FROM autoscaling_policies WHERE account=?1 AND region=?2 AND arn=?3",params![ctx.account,ctx.region,arn],|r|r.get::<_,bool>(0))?;
        if remote && tracking_alarms.is_none() {
            return Err(Error::unsupported(
                "Target tracking requires current discovered CloudWatch alarms",
            ));
        }
        if !remote && !cfg!(feature = "cloudwatch") {
            return Err(Error::unsupported("Target tracking requires CloudWatch"));
        }
        tracking::requested(
            db,
            ctx,
            &policy,
            alarm.ok_or_else(|| invalid("Target tracking requires a managed alarm"))?,
            base,
            if remote { tracking_alarms } else { None },
        )?
        .map(|v| v as i128)
    } else {
        Some(
            match policy["AdjustmentType"].as_str().expect("adjustment type") {
                "ExactCapacity" => change as i128,
                "PercentChangeInCapacity" => {
                    let magnitude = (base as i128 * (change as i128).abs() / 100).max(
                        policy["MinAdjustmentMagnitude"]
                            .as_i64()
                            .or(policy["MinAdjustmentStep"].as_i64())
                            .unwrap_or(1) as i128,
                    );
                    base as i128
                        + if change == 0 {
                            0
                        } else {
                            magnitude * change.signum() as i128
                        }
                }
                _ => base as i128 + change as i128,
            },
        )
    };
    let skip = skip.or(if requested.is_none() {
        Some(
            "Target tracking requires a current managed alarm breach and agreement before scale-in",
        )
    } else {
        None
    });
    let desired = requested.unwrap_or(current as i128).clamp(
        group["MinSize"].as_i64().expect("min") as i128,
        group["MaxSize"].as_i64().expect("max") as i128,
    ) as i64;
    let skip = skip.or(if same_delivery && desired < current {
        Some("Another scaling policy in this alarm delivery requests more capacity")
    } else if dynamic
        && desired < base
        && (warming > 0 || current > member_count || internal["task"]["kind"] == "launch")
    {
        Some("Scale-in is blocked while instances are launching or warming up")
    } else if dynamic
        && !same_delivery
        && ((desired >= base && desired < current) || (desired <= base && desired > current))
    {
        Some("Existing capacity changes already cover the requested adjustment")
    } else if desired == current {
        Some("Capacity is already at the requested value or group limit")
    } else {
        None
    });
    if skip.is_none() {
        group["DesiredCapacity"] = json!(desired);
        if dynamic {
            for key in ["policyCooldown", "policyTarget", "policyUntil"] {
                internal.as_object_mut().expect("internal").remove(key);
            }
            if !internal["stepLaunches"].is_array() {
                internal["stepLaunches"] = json!([]);
            }
            let launches = internal["stepLaunches"].as_array_mut().expect("launches");
            for launch in launches.iter_mut() {
                launch["to"] = json!(launch["to"].as_i64().expect("target").min(desired));
            }
            launches.retain(|l| l["from"].as_i64() < l["to"].as_i64());
            let from = current.max(member_count);
            if desired > from {
                launches.push(json!({"from":from,"to":desired,"warmup":warmup}));
            }
        } else {
            internal
                .as_object_mut()
                .expect("internal")
                .remove("stepLaunches");
        }
        let cooldown = policy["Cooldown"]
            .as_i64()
            .unwrap_or(group["DefaultCooldown"].as_i64().unwrap_or(300));
        if !dynamic {
            internal["policyCooldown"] = json!(cooldown);
            internal["policyTarget"] = json!(desired);
            internal["policyUntil"] = json!(clock.saturating_add(cooldown));
        }
        internal["nextAttempt"] = json!(0);
    }
    let decision = dynamic
        && event.is_some()
        && policy["Enabled"] != false
        && !suspended
        && requested.is_some()
        && skip != Some("No step interval matched the alarm breach");
    if decision {
        internal["stepDecision"] = json!({"event":event.expect("event")["EventId"],"batch":batch,"base":base,"to":group["DesiredCapacity"]});
    } else if skip.is_none() {
        internal
            .as_object_mut()
            .expect("internal")
            .remove("stepDecision");
    }
    if skip.is_none() || decision {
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

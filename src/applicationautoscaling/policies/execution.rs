use super::*;

fn desired(configuration: &Value, base: u64, adjustment: i64) -> u64 {
    let change = match configuration["AdjustmentType"]
        .as_str()
        .expect("adjustment")
    {
        "ExactCapacity" => return adjustment as u64,
        "PercentChangeInCapacity" => {
            if adjustment == 0 {
                0
            } else {
                let magnitude =
                    (base as f64 * adjustment.unsigned_abs() as f64 / 100.0).floor() as i64;
                magnitude.max(
                    configuration["MinAdjustmentMagnitude"]
                        .as_i64()
                        .unwrap_or(1),
                ) * adjustment.signum()
            }
        }
        _ => adjustment,
    };
    (base as i64 + change).max(0) as u64
}

pub(crate) fn execute_policy(
    db: &Connection,
    ctx: &Context,
    arn: &str,
    event: &Value,
    batch: &str,
    remote: bool,
) -> Result<(), Error> {
    let alarm = &event["Alarm"];
    let saved: Option<(String,String)> = db.query_row("SELECT document,movement FROM application_scaling_policies WHERE account=?1 AND region=?2 AND arn=?3",params![ctx.account,ctx.region,arn],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    let (policy, movement) = saved
        .ok_or_else(|| Error::new("ObjectNotFoundException", "Scaling policy does not exist"))?;
    let binding: bool = db.query_row("SELECT remote_cloudwatch FROM application_scaling_policies WHERE account=?1 AND region=?2 AND arn=?3",params![ctx.account,ctx.region,arn],|r|r.get(0))?;
    if binding != remote {
        return Err(Error::new(
            "ResourceContention",
            "The policy belongs to a different CloudWatch destination",
        ));
    }
    let policy: Value = serde_json::from_str(&policy)?;
    let movement: Value = serde_json::from_str(&movement)?;
    let resource = required(&policy, "ResourceId")?;
    let target = load(db, ctx, resource)?;
    #[cfg(feature = "cloudwatch")]
    if policy["ServiceNamespace"] == "kafka" {
        return kafka_policy(db, ctx, &policy, &target, event, batch);
    }
    let current = service(db, ctx, resource)?;
    let tracking = policy["PolicyType"] == "TargetTrackingScaling";
    if tracking && remote {
        return Err(Error::unsupported(
            "Independent target tracking alarm execution",
        ));
    }
    let configuration = &policy[if tracking {
        "TargetTrackingScalingPolicyConfiguration"
    } else {
        "StepScalingPolicyConfiguration"
    }];
    let step = if tracking {
        None
    } else {
        let data: Value = alarm["StateReasonData"]
            .as_str()
            .and_then(|v| serde_json::from_str(v).ok())
            .ok_or_else(|| {
                invalid("Step scaling requires evaluated datapoints in StateReasonData")
            })?;
        let points: Vec<f64> = data["recentDatapoints"]
            .as_array()
            .filter(|v| !v.is_empty())
            .ok_or_else(|| invalid("Step scaling requires recentDatapoints"))?
            .iter()
            .map(|v| {
                v.as_f64()
                    .filter(|v| v.is_finite())
                    .ok_or_else(|| invalid("Invalid recentDatapoints"))
            })
            .collect::<Result<_, _>>()?;
        let metric = match configuration["MetricAggregationType"]
            .as_str()
            .expect("aggregation")
        {
            "Minimum" => points.iter().copied().fold(f64::INFINITY, f64::min),
            "Maximum" => points.iter().copied().fold(f64::NEG_INFINITY, f64::max),
            _ => points.iter().map(|v| v / points.len() as f64).sum(),
        };
        let threshold = alarm["Threshold"]
            .as_f64()
            .filter(|v| v.is_finite())
            .ok_or_else(|| invalid("Invalid alarm threshold"))?;
        let difference = metric - threshold;
        let above = difference > 0.0
            || (difference == 0.0 && !required(alarm, "ComparisonOperator")?.starts_with("Less"));
        configuration["StepAdjustments"]
            .as_array()
            .expect("steps")
            .iter()
            .find(|step| {
                let lower = step["MetricIntervalLowerBound"]
                    .as_f64()
                    .unwrap_or(f64::NEG_INFINITY);
                let upper = step["MetricIntervalUpperBound"]
                    .as_f64()
                    .unwrap_or(f64::INFINITY);
                if above {
                    difference >= lower && difference < upper
                } else {
                    difference > lower && difference <= upper
                }
            })
    };
    let desired_count = current["desiredCount"].as_u64().expect("capacity");
    let running = current["runningCount"].as_u64().expect("running capacity");
    let min = capacity(&target, "MinCapacity")?;
    let max = capacity(&target, "MaxCapacity")?;
    let cause = format!(
        "CloudWatch alarm {} invoked policy {}",
        required(alarm, "AlarmName")?,
        required(&policy, "PolicyName")?
    );
    let skip = |message: &str, code: &str| {
        activity(
            db,
            ctx,
            resource,
            json!({"Description":cause,"Cause":cause,"StatusCode":"Unfulfilled","StatusMessage":message,"NotScaledReasons":[{"Code":code,"CurrentCapacity":desired_count,"MinCapacity":min,"MaxCapacity":max}]}),
        )
    };
    let adjustment = if tracking {
        0
    } else {
        let Some(step) = step else {
            return skip(
                "No step interval matched the alarm breach",
                "AlreadyAtDesiredCapacity",
            );
        };
        step["ScalingAdjustment"].as_i64().expect("adjustment")
    };
    let requested_capacity = |base| {
        if tracking {
            #[cfg(feature = "cloudwatch")]
            {
                tracking::requested(db, ctx, &policy, alarm, base)
            }
            #[cfg(not(feature = "cloudwatch"))]
            {
                Err(Error::unsupported("Target tracking requires CloudWatch"))
            }
        } else {
            Ok(Some(desired(configuration, base, adjustment)))
        }
    };
    let saved: Option<String> = db.query_row("SELECT document FROM application_scaling_decisions WHERE account=?1 AND region=?2 AND resource=?3",params![ctx.account,ctx.region,resource],|r|r.get(0)).optional()?;
    let decision: Value = saved
        .map(|v| serde_json::from_str(&v))
        .transpose()?
        .unwrap_or(Value::Null);
    let active = (decision["until"].as_f64().is_some_and(|v| v > now())
        || decision["event"] == event["EventId"]
        || decision["batch"] == batch)
        && decision["to"].as_u64() == Some(desired_count);
    let previous_out = decision["to"].as_u64() > decision["from"].as_u64();
    let own_wait = movement["until"].as_f64().is_some_and(|v| v > now())
        && decision["to"].as_u64() == Some(desired_count);
    let own_out = movement["to"].as_u64() > movement["from"].as_u64();
    let Some(natural) = requested_capacity(running)? else {
        return skip(
            "Target tracking requires a current managed alarm breach and agreement from all enabled scale-in policies",
            "AlreadyAtDesiredCapacity",
        );
    };
    let natural = natural.clamp(min, max);
    let scale_out = natural > running;
    let base = if own_wait && own_out {
        movement["from"].as_u64().expect("base capacity")
    } else if active && (previous_out || (decision["policy"] != arn && !scale_out)) {
        decision["from"].as_u64().expect("base capacity")
    } else {
        running
    };
    let requested = requested_capacity(base)?
        .expect("same policy evaluation")
        .clamp(min, max);
    if target["SuspendedState"][if scale_out {
        "DynamicScalingOutSuspended"
    } else {
        "DynamicScalingInSuspended"
    }] == true
    {
        return skip(
            "Dynamic scaling is suspended",
            "TargetServicePutResourceAsUnscalable",
        );
    }
    if !scale_out
        && current["deployments"]
            .as_array()
            .is_some_and(|v| v.iter().any(|v| v["rolloutState"] == "IN_PROGRESS"))
    {
        return skip(
            "Scale-in is suspended during an ECS deployment",
            "TargetServicePutResourceAsUnscalable",
        );
    }
    if (own_wait && !own_out && !scale_out)
        || (active
            && ((!previous_out && !scale_out && decision["policy"] == arn)
                || ((previous_out || decision["policy"] != arn) && requested <= desired_count)))
    {
        return skip(
            "A previous scaling decision is still in its cooldown period",
            "AutoScalingAnticipatedFlapping",
        );
    }
    if requested == desired_count || (scale_out && requested < desired_count) {
        return skip(
            "The service is already at the requested capacity or is starting the requested tasks",
            "AlreadyAtDesiredCapacity",
        );
    }
    scale(db, ctx, resource, requested, &cause)?;
    let decision = json!({"policy":arn,"from":base,"to":requested,"until":now()+configuration[if tracking { if scale_out {"ScaleOutCooldown"} else {"ScaleInCooldown"} } else {"Cooldown"}].as_f64().expect("cooldown"),"event":event["EventId"],"batch":batch});
    if scale_out {
        db.execute("UPDATE application_scaling_policies SET movement='{}' WHERE account=?1 AND region=?2 AND resource=?3 AND json_extract(movement,'$.from')>json_extract(movement,'$.to')",params![ctx.account,ctx.region,resource])?;
    }
    db.execute("UPDATE application_scaling_policies SET movement=?4 WHERE account=?1 AND region=?2 AND arn=?3",params![ctx.account,ctx.region,arn,decision.to_string()])?;
    db.execute("INSERT INTO application_scaling_decisions(account,region,resource,document) VALUES(?1,?2,?3,?4) ON CONFLICT(account,region,resource) DO UPDATE SET document=excluded.document",params![ctx.account,ctx.region,resource,decision.to_string()])?;
    Ok(())
}

#[cfg(feature = "cloudwatch")]
fn kafka_policy(
    db: &Connection,
    ctx: &Context,
    policy: &Value,
    target: &Value,
    event: &Value,
    batch: &str,
) -> Result<(), Error> {
    let resource = required(policy, "ResourceId")?;
    let current = kafka::capacity(db, ctx, resource)?;
    let min = capacity(target, "MinCapacity")?;
    let max = capacity(target, "MaxCapacity")?;
    let cause = format!(
        "CloudWatch alarm {} invoked policy {}",
        required(&event["Alarm"], "AlarmName")?,
        required(policy, "PolicyName")?
    );
    let skip = |message: &str, code: &str| {
        activity(
            db,
            ctx,
            resource,
            json!({"Description":cause,"Cause":cause,"StatusCode":"Unfulfilled","StatusMessage":message,
        "NotScaledReasons":[{"Code":code,"CurrentCapacity":current,"MinCapacity":min,"MaxCapacity":max}]}),
        )
    };
    if target["SuspendedState"]["DynamicScalingOutSuspended"] == true {
        return skip(
            "Dynamic scaling is suspended",
            "TargetServicePutResourceAsUnscalable",
        );
    }
    let Some(requested) = tracking::requested(db, ctx, policy, &event["Alarm"], current)? else {
        return skip(
            "The managed storage alarm is not breached",
            "AlreadyAtDesiredCapacity",
        );
    };
    let requested = requested.clamp(min, max);
    if requested <= current {
        return skip(
            "MSK storage is already at its maximum capacity",
            "AlreadyAtMaxCapacity",
        );
    }
    let last: Option<String> = db.query_row("SELECT json_extract(info,'$.endTime') FROM msk_operations WHERE account=?1 AND region=?2 AND cluster_arn=?3 AND json_extract(info,'$.operationState')='UPDATE_COMPLETE' AND json_extract(info,'$.operationType') IN ('UPDATE_BROKER_STORAGE','UPDATE_STORAGE') AND json_extract(info,'$.targetClusterInfo.brokerEBSVolumeInfo[0].volumeSizeGB')>json_extract(info,'$.sourceClusterInfo.brokerEBSVolumeInfo[0].volumeSizeGB') ORDER BY rowid DESC LIMIT 1",
        params![ctx.account,ctx.region,resource],|row| row.get(0)).optional()?;
    let cooldown = policy["TargetTrackingScalingPolicyConfiguration"]["ScaleOutCooldown"]
        .as_f64()
        .unwrap_or(300.0)
        .max(21600.0);
    if let Some(last) = last {
        let last = chrono::DateTime::parse_from_rfc3339(&last)
            .map_err(|e| Error::internal(e.to_string()))?
            .timestamp_millis() as f64
            / 1000.0;
        if last + cooldown > now() {
            return skip(
                "MSK storage expansion is in its six-hour minimum cooldown",
                "AutoScalingAnticipatedFlapping",
            );
        }
    }
    kafka::resize(db, ctx, resource, requested, &cause)?;
    let decision = json!({"policy":policy["PolicyARN"],"from":current,"to":requested,"until":now()+cooldown,"event":event["EventId"],"batch":batch});
    db.execute("INSERT INTO application_scaling_decisions(account,region,resource,document) VALUES(?1,?2,?3,?4) ON CONFLICT(account,region,resource) DO UPDATE SET document=excluded.document",params![ctx.account,ctx.region,resource,decision.to_string()])?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn percentage_rounding_and_minimum_magnitude() {
        let configuration = json!({"AdjustmentType":"PercentChangeInCapacity"});
        for (base, adjustment, expected) in [
            (10, 25, 12),
            (10, -25, 8),
            (3, 10, 4),
            (3, -10, 2),
            (0, 50, 1),
            (10, 0, 10),
        ] {
            assert_eq!(desired(&configuration, base, adjustment), expected);
        }
        assert_eq!(
            desired(
                &json!({"AdjustmentType":"PercentChangeInCapacity","MinAdjustmentMagnitude":2}),
                4,
                25
            ),
            6
        );
        assert_eq!(desired(&json!({"AdjustmentType":"ExactCapacity"}), 4, 0), 0);
    }
}

//! Deterministic daily-seasonal forecasts from real hourly metric history.
use super::*;
use std::collections::BTreeMap;

pub(super) fn configuration(
    previous: Option<&Value>,
    input: Option<&Value>,
) -> Result<Value, Error> {
    let mut value=previous.cloned().unwrap_or(json!({"Mode":"ForecastOnly","SchedulingBufferTime":300,"MaxCapacityBreachBehavior":"HonorMaxCapacity"}));
    if let Some(input) = input {
        let object = input
            .as_object()
            .ok_or_else(|| invalid("Invalid PredictiveScalingPolicyConfiguration"))?;
        if object.keys().any(|k| {
            !matches!(
                k.as_str(),
                "Mode"
                    | "SchedulingBufferTime"
                    | "MaxCapacityBreachBehavior"
                    | "MaxCapacityBuffer"
                    | "MetricSpecifications"
            )
        }) {
            return Err(invalid("Unknown predictive scaling configuration field"));
        }
        value
            .as_object_mut()
            .expect("configuration")
            .extend(object.clone());
    }
    if !matches!(
        value["Mode"].as_str(),
        Some("ForecastOnly" | "ForecastAndScale")
    ) {
        return Err(invalid("Invalid predictive scaling Mode"));
    }
    if value["SchedulingBufferTime"]
        .as_u64()
        .is_none_or(|v| v >= 3600)
    {
        return Err(invalid(
            "SchedulingBufferTime must be between 0 and 3599 seconds",
        ));
    }
    match value["MaxCapacityBreachBehavior"].as_str() {
        Some("HonorMaxCapacity") if value.get("MaxCapacityBuffer").is_none() => {}
        Some("IncreaseMaxCapacity")
            if value["MaxCapacityBuffer"]
                .as_u64()
                .is_some_and(|v| v <= 100) => {}
        _ => {
            return Err(invalid(
                "MaxCapacityBuffer (0 to 100) requires IncreaseMaxCapacity",
            ));
        }
    }
    let specs = value["MetricSpecifications"]
        .as_array()
        .filter(|v| v.len() == 1)
        .ok_or_else(|| invalid("Specify exactly one predictive MetricSpecification"))?;
    let spec = &specs[0];
    if spec["TargetValue"]
        .as_f64()
        .is_none_or(|v| !v.is_finite() || v <= 0.0)
    {
        return Err(invalid("TargetValue must be positive and finite"));
    }
    let allowed = [
        "TargetValue",
        "PredefinedMetricPairSpecification",
        "CustomizedScalingMetricSpecification",
        "CustomizedLoadMetricSpecification",
        "CustomizedCapacityMetricSpecification",
    ];
    if spec
        .as_object()
        .is_none_or(|v| v.keys().any(|k| !allowed.contains(&k.as_str())))
    {
        return Err(Error::unsupported(
            "Predictive separate predefined load/scaling metrics",
        ));
    }
    if let Some(pair) = spec.get("PredefinedMetricPairSpecification") {
        if spec.as_object().expect("object").len() != 2 {
            return Err(invalid(
                "Specify a predefined pair or custom metrics, not both",
            ));
        }
        if !matches!(
            pair["PredefinedMetricType"].as_str(),
            Some("ECSServiceCPUUtilization" | "ECSServiceMemoryUtilization")
        ) || pair.get("ResourceLabel").is_some()
        {
            return Err(Error::unsupported(
                "Predictive predefined metric pair (supported: ECSServiceCPUUtilization, ECSServiceMemoryUtilization)",
            ));
        }
    } else {
        for field in &allowed[2..] {
            if spec[*field]["MetricDataQueries"]
                .as_array()
                .is_none_or(|v| v.is_empty() || v.len() > 10)
            {
                return Err(invalid(format!(
                    "{field} requires 1 to 10 MetricDataQueries; custom capacity history is required by the emulator"
                )));
            }
        }
    }
    Ok(value)
}

fn queries(spec: &Value, field: &str) -> Value {
    let mut queries = spec[field]["MetricDataQueries"].clone();
    for query in queries.as_array_mut().expect("validated queries") {
        if query.get("MetricStat").is_some() {
            query["MetricStat"]["Period"] = json!(3600);
        } else {
            query["Period"] = json!(3600);
        }
    }
    queries
}
#[cfg(feature = "cloudwatch")]
fn history(
    db: &Connection,
    ctx: &Context,
    queries: Value,
    end: i64,
) -> Result<BTreeMap<i64, f64>, Error> {
    let result = crate::cloudwatch::data(
        db,
        ctx,
        &json!({"StartTime":end-14*86400,"EndTime":end,"MetricDataQueries":queries,"ScanBy":"TimestampAscending"}),
    )?;
    let series = result["MetricDataResults"]
        .as_array()
        .filter(|v| v.len() == 1)
        .ok_or_else(|| invalid("Each predictive metric must return exactly one time series"))?;
    if series[0]["StatusCode"] != "Complete" {
        return Err(invalid("Predictive metric history is incomplete"));
    }
    let times = series[0]["Timestamps"]
        .as_array()
        .ok_or_else(|| invalid("Missing metric timestamps"))?;
    let values = series[0]["Values"]
        .as_array()
        .ok_or_else(|| invalid("Missing metric values"))?;
    Ok(times
        .iter()
        .zip(values)
        .filter_map(|(t, v)| Some((t.as_f64()? as i64, v.as_f64()?)))
        .filter(|(_, v)| v.is_finite() && *v >= 0.0)
        .collect())
}
#[cfg(not(feature = "cloudwatch"))]
fn history(
    _db: &Connection,
    _ctx: &Context,
    _queries: Value,
    _end: i64,
) -> Result<BTreeMap<i64, f64>, Error> {
    Err(Error::unsupported(
        "Predictive scaling requires the local CloudWatch module",
    ))
}
fn available(db: &Connection, ctx: &Context, resource: &str) -> Result<(), Error> {
    let local: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='cloudwatch_samples')",
        [],
        |r| r.get(0),
    )?;
    let remote:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM application_scaling_policies WHERE account=?1 AND region=?2 AND resource=?3 AND remote_cloudwatch=1)",params![ctx.account,ctx.region,resource],|r|r.get(0))?;
    if !local || remote {
        return Err(Error::unsupported(
            "Predictive scaling requires metric history owned by local CloudWatch",
        ));
    }
    Ok(())
}
fn inputs(
    db: &Connection,
    ctx: &Context,
    policy: &Value,
    end: i64,
) -> Result<(BTreeMap<i64, f64>, BTreeMap<i64, f64>, BTreeMap<i64, f64>), Error> {
    let resource = required(policy, "ResourceId")?;
    available(db, ctx, resource)?;
    let spec = &policy["PredictiveScalingPolicyConfiguration"]["MetricSpecifications"][0];
    if let Some(pair) = spec.get("PredefinedMetricPairSpecification") {
        let (cluster, service) = parts(resource)?;
        let metric = if pair["PredefinedMetricType"] == "ECSServiceCPUUtilization" {
            "CPUUtilization"
        } else {
            "MemoryUtilization"
        };
        let query = |namespace: &str, name: &str| json!([{"Id":"metric","MetricStat":{"Metric":{"Namespace":namespace,"MetricName":name,"Dimensions":[{"Name":"ClusterName","Value":cluster},{"Name":"ServiceName","Value":service}]},"Stat":"Average","Period":3600}}]);
        let scaling = history(db, ctx, query("AWS/ECS", metric), end)?;
        let capacity = history(
            db,
            ctx,
            query("ECS/ContainerInsights", "RunningTaskCount"),
            end,
        )?;
        let load = scaling
            .iter()
            .filter_map(|(time, value)| {
                capacity.get(time).map(|capacity| (*time, value * capacity))
            })
            .collect();
        Ok((load, scaling, capacity))
    } else {
        Ok((
            history(
                db,
                ctx,
                queries(spec, "CustomizedLoadMetricSpecification"),
                end,
            )?,
            history(
                db,
                ctx,
                queries(spec, "CustomizedScalingMetricSpecification"),
                end,
            )?,
            history(
                db,
                ctx,
                queries(spec, "CustomizedCapacityMetricSpecification"),
                end,
            )?,
        ))
    }
}
pub(super) fn validate(db: &Connection, ctx: &Context, policy: &Value) -> Result<(), Error> {
    if policy["ServiceNamespace"] != "ecs" {
        return Err(invalid("Predictive scaling supports ECS services"));
    }
    inputs(db, ctx, policy, ((now() as i64) / 3600) * 3600)?;
    Ok(())
}
fn forecast(db: &Connection, ctx: &Context, policy: &Value) -> Result<Value, Error> {
    let arn = required(policy, "PolicyARN")?;
    let config = &policy["PredictiveScalingPolicyConfiguration"];
    available(db, ctx, required(policy, "ResourceId")?)?;
    let saved:Option<(f64,String,String)>=db.query_row("SELECT updated,configuration,document FROM application_scaling_forecasts WHERE policy=?1",[arn],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
    if let Some((updated, configuration, document)) = &saved {
        if *updated > now() - 6.0 * 3600.0 && *configuration == config.to_string() {
            return Ok(serde_json::from_str(document)?);
        }
    }
    let hour = (now() as i64 / 3600) * 3600;
    let (load, scaling, capacity) = inputs(db, ctx, policy, hour)?;
    let usable = load
        .iter()
        .filter_map(|(time, load)| Some((*time, *load, *scaling.get(time)?, *capacity.get(time)?)))
        .filter(|(_, load, scale, capacity)| {
            *load >= 0.0 && *scale >= 0.0 && *capacity >= 0.0 && (*load == 0.0 || *capacity > 0.0)
        })
        .collect::<Vec<_>>();
    if usable.len() < 24 || usable.last().expect("24").0 - usable.first().expect("24").0 < 23 * 3600
    {
        return Err(invalid(
            "At least 24 hours of aligned load, scaling and capacity metric history are required",
        ));
    }
    let target = config["MetricSpecifications"][0]["TargetValue"]
        .as_f64()
        .expect("validated");
    let total_load = usable.iter().map(|(_, load, _, _)| load).sum::<f64>();
    let weighted_capacity = usable
        .iter()
        .filter(|(_, load, _, _)| *load > 0.0)
        .map(|(_, _, scale, capacity)| scale * capacity)
        .sum::<f64>();
    let ratio = if total_load == 0.0 {
        0.0
    } else {
        weighted_capacity / total_load / target
    };
    if !total_load.is_finite() || !weighted_capacity.is_finite() || !ratio.is_finite() {
        return Err(invalid("Predictive history exceeds finite numeric limits"));
    }
    let mut times = vec![];
    let mut loads = vec![];
    let mut capacities = vec![];
    for offset in 0..48 {
        let timestamp = hour + offset * 3600;
        let seasonal = usable
            .iter()
            .filter(|(t, _, _, _)| t.rem_euclid(86400) == timestamp.rem_euclid(86400))
            .map(|(_, v, _, _)| *v)
            .collect::<Vec<_>>();
        if seasonal.is_empty() {
            return Err(invalid(
                "Predictive history must cover all 24 hourly intervals",
            ));
        }
        let value = seasonal.iter().sum::<f64>() / seasonal.len() as f64;
        times.push(timestamp);
        loads.push(value);
        let capacity = (value * ratio).ceil();
        if !value.is_finite() || !capacity.is_finite() || capacity > i32::MAX as f64 {
            return Err(invalid(
                "Predictive forecast exceeds supported ECS capacity",
            ));
        }
        capacities.push(capacity);
    }
    let updated = now();
    let mut result = json!({"LoadForecast":[{"Timestamps":times,"Values":loads,"MetricSpecification":config["MetricSpecifications"][0]}],"CapacityForecast":{"Timestamps":times,"Values":capacities},"UpdateTime":updated});
    if let Some((_, configuration, old)) = saved {
        if configuration == config.to_string() {
            let old: Value = serde_json::from_str(&old)?;
            for load in [true, false] {
                let previous = if load {
                    &old["LoadForecast"][0]
                } else {
                    &old["CapacityForecast"]
                };
                let current = if load {
                    &mut result["LoadForecast"][0]
                } else {
                    &mut result["CapacityForecast"]
                };
                let mut retained = BTreeMap::new();
                for series in [previous, &*current] {
                    if let (Some(times), Some(values)) =
                        (series["Timestamps"].as_array(), series["Values"].as_array())
                    {
                        for (t, v) in times.iter().zip(values) {
                            if let Some(t) = t.as_i64().filter(|t| *t >= hour - 366 * 86400) {
                                retained.insert(t, v.clone());
                            }
                        }
                    }
                }
                current["Timestamps"] = json!(retained.keys().collect::<Vec<_>>());
                current["Values"] = json!(retained.values().collect::<Vec<_>>());
            }
        }
    }
    db.execute("INSERT INTO application_scaling_forecasts(policy,updated,configuration,document) VALUES(?1,?2,?3,?4) ON CONFLICT(policy) DO UPDATE SET updated=excluded.updated,configuration=excluded.configuration,document=excluded.document",params![arn,updated,config.to_string(),result.to_string()])?;
    Ok(result)
}
pub(super) fn handle(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    scope(input, true)?;
    let resource = required(input, "ResourceId")?;
    let name = required(input, "PolicyName")?;
    validate_resource(required(input, "ServiceNamespace")?, resource)?;
    let start = input["StartTime"]
        .as_f64()
        .filter(|v| v.is_finite() && *v >= now() - 366.0 * 86400.0)
        .ok_or_else(|| invalid("StartTime must be within the previous year"))?;
    let end = input["EndTime"]
        .as_f64()
        .filter(|v| v.is_finite() && *v > start && *v - start <= 30.0 * 86400.0)
        .ok_or_else(|| invalid("Forecast range must be positive and at most 30 days"))?;
    let raw:Option<String>=db.query_row("SELECT document FROM application_scaling_policies WHERE account=?1 AND region=?2 AND resource=?3 AND name=?4",params![ctx.account,ctx.region,resource,name],|r|r.get(0)).optional()?;
    let policy: Value = serde_json::from_str(
        &raw.ok_or_else(|| invalid("Predictive scaling policy does not exist"))?,
    )?;
    if policy["PolicyType"] != "PredictiveScaling" {
        return Err(invalid("Policy is not a predictive scaling policy"));
    }
    // Historical reads must not depend on the service still publishing metrics.
    // A range extending into the future always goes through normal refresh.
    let historical: Option<String> = if end <= now() {
        available(db, ctx, resource)?;
        db.query_row(
            "SELECT document FROM application_scaling_forecasts WHERE policy=?1 AND configuration=?2",
            params![required(&policy,"PolicyARN")?,policy["PredictiveScalingPolicyConfiguration"].to_string()],
            |r|r.get(0),
        ).optional()?
    } else {
        None
    };
    let mut result = match historical {
        Some(document) => serde_json::from_str(&document)?,
        None => forecast(db, ctx, &policy)?,
    };
    for field in ["LoadForecast", "CapacityForecast"] {
        let series = if field == "LoadForecast" {
            &mut result[field][0]
        } else {
            &mut result[field]
        };
        let positions = series["Timestamps"]
            .as_array()
            .expect("forecast")
            .iter()
            .enumerate()
            .filter(|(_, v)| v.as_f64().is_some_and(|v| v >= start && v < end))
            .map(|(i, _)| i)
            .collect::<Vec<_>>();
        for key in ["Timestamps", "Values"] {
            series[key] = json!(
                positions
                    .iter()
                    .map(|i| series[key][*i].clone())
                    .collect::<Vec<_>>()
            );
        }
    }
    Ok(result)
}
pub(super) fn tick(db: &Connection) -> Result<(), Error> {
    let mut stmt=db.prepare("SELECT account,region,document,movement FROM application_scaling_policies WHERE json_extract(document,'$.PolicyType')='PredictiveScaling' AND coalesce(json_extract(movement,'$.PredictiveDue'),0)<=?1 ORDER BY coalesce(json_extract(movement,'$.PredictiveDue'),0) LIMIT 100")?;
    let rows = stmt
        .query_map([now()], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    for (account, region, raw, movement) in rows {
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        let policy: Value = serde_json::from_str(&raw)?;
        let config = &policy["PredictiveScalingPolicyConfiguration"];
        let hour = ((now() + config["SchedulingBufferTime"].as_f64().unwrap_or(300.0)) as i64
            / 3600)
            * 3600;
        let saved: Value = serde_json::from_str(&movement)?;
        if saved["PredictiveHour"] == hour {
            continue;
        }
        db.execute_batch("SAVEPOINT predictive_capacity")?;
        let result = (|| -> Result<(), Error> {
            let forecast = forecast(db, &ctx, &policy)?;
            if config["Mode"] == "ForecastOnly" {
                db.execute("UPDATE application_scaling_policies SET movement=?4 WHERE account=?1 AND region=?2 AND arn=?3",params![ctx.account,ctx.region,policy["PolicyARN"].as_str(),json!({"PredictiveDue":forecast["UpdateTime"].as_f64().unwrap_or(now())+6.0*3600.0}).to_string()])?;
                return Ok(());
            }
            let index = forecast["CapacityForecast"]["Timestamps"]
                .as_array()
                .expect("times")
                .iter()
                .position(|v| v.as_i64() == Some(hour))
                .ok_or_else(|| invalid("Forecast does not cover the next scaling interval"))?;
            let resource = required(&policy, "ResourceId")?;
            let mut target = load(db, &ctx, resource)?;
            if target["SuspendedState"]["ScheduledScalingSuspended"] == true
                || target["SuspendedState"]["DynamicScalingOutSuspended"] == true
            {
                return Err(invalid("Predictive scaling suspended"));
            }
            let predicted = forecast["CapacityForecast"]["Values"][index]
                .as_f64()
                .expect("capacity")
                .ceil() as u64;
            let mut max = capacity(&target, "MaxCapacity")?;
            if predicted > max && config["MaxCapacityBreachBehavior"] == "IncreaseMaxCapacity" {
                max = ((predicted as f64)
                    * (1.0 + config["MaxCapacityBuffer"].as_f64().unwrap_or(0.0) / 100.0))
                    .ceil() as u64;
                if max > i32::MAX as u64 {
                    return Err(invalid("Forecast capacity exceeds supported ECS capacity"));
                }
                target["MaxCapacity"] = json!(max);
                db.execute("UPDATE application_scaling_targets SET document=?4 WHERE account=?1 AND region=?2 AND resource=?3",params![ctx.account,ctx.region,resource,target.to_string()])?;
            }
            let desired = predicted.max(capacity(&target, "MinCapacity")?).min(max);
            let current = service(db, &ctx, resource)?["desiredCount"]
                .as_u64()
                .ok_or_else(|| invalid("Missing ECS capacity"))?;
            if desired > current {
                scale(
                    db,
                    &ctx,
                    resource,
                    desired,
                    &format!(
                        "Predictive scaling policy {}",
                        policy["PolicyName"].as_str().unwrap_or("")
                    ),
                )?;
            }
            db.execute("UPDATE application_scaling_policies SET movement=?4 WHERE account=?1 AND region=?2 AND arn=?3",params![ctx.account,ctx.region,policy["PolicyARN"].as_str(),json!({"PredictiveHour":hour,"PredictiveDue":hour+3600-config["SchedulingBufferTime"].as_i64().unwrap_or(300)}).to_string()])?;
            Ok(())
        })();
        match result {
            Ok(()) => db.execute_batch("RELEASE predictive_capacity")?,
            Err(error) => {
                if error.status.is_server_error() {
                    tracing::warn!(%error,"Predictive capacity change will retry");
                }
                db.execute_batch("ROLLBACK TO predictive_capacity; RELEASE predictive_capacity")?;
                db.execute("UPDATE application_scaling_policies SET movement=?4 WHERE account=?1 AND region=?2 AND arn=?3",params![ctx.account,ctx.region,policy["PolicyARN"].as_str(),json!({"PredictiveDue":now()+60.0}).to_string()])?;
            }
        }
    }
    Ok(())
}

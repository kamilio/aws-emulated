//! One-minute group observations; guest CPU metrics have a separate producer.
use super::*;

const METRICS: &[&str] = &[
    "GroupMinSize",
    "GroupMaxSize",
    "GroupDesiredCapacity",
    "GroupInServiceInstances",
    "GroupPendingInstances",
    "GroupStandbyInstances",
    "GroupTerminatingInstances",
    "GroupTotalInstances",
    "GroupInServiceCapacity",
    "GroupPendingCapacity",
    "GroupStandbyCapacity",
    "GroupTerminatingCapacity",
    "GroupTotalCapacity",
    "WarmPoolDesiredCapacity",
    "WarmPoolWarmedCapacity",
    "WarmPoolPendingCapacity",
    "WarmPoolTerminatingCapacity",
    "WarmPoolTotalCapacity",
    "GroupAndWarmPoolDesiredCapacity",
    "GroupAndWarmPoolTotalCapacity",
];

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if action == "DescribeMetricCollectionTypes" {
        return Ok(
            json!({"Metrics":METRICS.iter().map(|name|json!({"Metric":name})).collect::<Vec<_>>(),
            "Granularities":[{"Granularity":"1Minute"}]}),
        );
    }
    let enabled = action == "EnableMetricsCollection";
    if enabled && required(input, "Granularity")? != "1Minute" {
        return Err(invalid("The only supported Granularity is 1Minute"));
    }
    let requested = strings(input, "Metrics");
    for metric in &requested {
        if !METRICS.contains(&metric.as_str()) {
            return Err(invalid(format!("Unknown Auto Scaling metric {metric}")));
        }
    }
    let (mut group, internal) = load(db, ctx, required(input, "AutoScalingGroupName")?)?;
    if internal["deleting"] == true {
        return Err(Error::new(
            "ResourceContention",
            "Group deletion is in progress",
        ));
    }
    let mut selected = group["EnabledMetrics"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|v| v["Metric"].as_str().map(str::to_owned))
        .collect::<BTreeSet<_>>();
    for metric in METRICS
        .iter()
        .filter(|metric| requested.is_empty() || requested.iter().any(|v| v == **metric))
    {
        if enabled {
            selected.insert((*metric).to_owned());
        } else {
            selected.remove(*metric);
        }
    }
    group["EnabledMetrics"] = json!(
        selected
            .into_iter()
            .map(|metric| json!({"Metric":metric,"Granularity":"1Minute"}))
            .collect::<Vec<_>>()
    );
    save(db, ctx, &group, &internal)?;
    Ok(json!({}))
}

fn values(group: &Value, internal: &Value) -> BTreeMap<&'static str, u64> {
    let mut counts = [0_u64; 4];
    for member in group["Instances"].as_array().into_iter().flatten() {
        let state = text(member, "LifecycleState");
        let index = if state == "InService" {
            Some(0)
        } else if state.starts_with("Pending") {
            Some(1)
        } else if state == "Standby" {
            Some(2)
        } else if state.starts_with("Terminating") {
            Some(3)
        } else {
            None
        };
        if let Some(index) = index {
            counts[index] += 1;
        }
    }
    // Launch intents precede membership. Count an in-flight launch once, not desired-but-unlaunched capacity.
    if internal["task"]["kind"] == "launch" && internal["task"]["warm"] != true
        && !group["Instances"]
            .as_array()
            .into_iter()
            .flatten()
            .any(|member| member["InstanceId"] == internal["task"]["instance"])
    {
        counts[1] += 1;
    }
    let mut result = BTreeMap::from([
        ("GroupMinSize", group["MinSize"].as_u64().unwrap_or(0)),
        ("GroupMaxSize", group["MaxSize"].as_u64().unwrap_or(0)),
        (
            "GroupDesiredCapacity",
            group["DesiredCapacity"].as_u64().unwrap_or(0),
        ),
    ]);
    // Native groups currently use unit capacity; weighted mixed-instance groups are unsupported.
    for (instances, capacity, value) in [
        (
            "GroupInServiceInstances",
            "GroupInServiceCapacity",
            counts[0],
        ),
        ("GroupPendingInstances", "GroupPendingCapacity", counts[1]),
        ("GroupStandbyInstances", "GroupStandbyCapacity", counts[2]),
        (
            "GroupTerminatingInstances",
            "GroupTerminatingCapacity",
            counts[3],
        ),
        (
            "GroupTotalInstances",
            "GroupTotalCapacity",
            counts.iter().sum(),
        ),
    ] {
        result.insert(instances, value);
        result.insert(capacity, value);
    }
    if group["WarmPoolConfiguration"].is_object() {
        let desired = warm_pool::desired(group) as u64;
        let task = &internal["task"];
        let mut warmed = 0;
        let mut pending = u64::from(task["warm"] == true && task["kind"] == "launch");
        let mut terminating = 0;
        for member in internal["warm"].as_array().into_iter().flatten() {
            if text(member,"LifecycleState").starts_with("Warmed:Pending") {
                pending += 1;
            } else if task["warm"] == true && task["instance"] == member["InstanceId"] {
                if task["kind"] == "terminate" {
                    terminating += 1;
                } else {
                    pending += 1;
                }
            } else {
                warmed += 1;
            }
        }
        let total = warmed + pending + terminating;
        result.extend([
            ("WarmPoolDesiredCapacity", desired),
            ("WarmPoolWarmedCapacity", warmed),
            ("WarmPoolPendingCapacity", pending),
            ("WarmPoolTerminatingCapacity", terminating),
            ("WarmPoolTotalCapacity", total),
            ("GroupAndWarmPoolDesiredCapacity", desired + result["GroupDesiredCapacity"]),
            ("GroupAndWarmPoolTotalCapacity", total + result["GroupTotalCapacity"]),
        ]);
    }
    result
}

pub(super) fn sample(store: &aws_mock::Store, endpoint: &str, clock: i64) -> Result<(), Error> {
    let mut connection = store.lock()?;
    let tx = connection.transaction()?;
    let db = &tx;
    let minute = clock.div_euclid(60);
    let rows = {
        let mut statement = db.prepare("SELECT account,region,document,internal FROM autoscaling_groups WHERE json_array_length(document,'$.EnabledMetrics')>0 AND COALESCE(json_extract(internal,'$.deleting'),0)<>1 AND COALESCE(json_extract(internal,'$.metricMinute'),-1)<?1 ORDER BY COALESCE(json_extract(internal,'$.metricMinute'),-1),account,region,name LIMIT 100")?;
        statement
            .query_map([minute], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?
    };
    for (account, region, group, internal) in rows {
        let ctx = Context {
            account,
            region,
            endpoint: endpoint.into(),
            identity: None,
            access_key: String::new(),
        };
        let group: Value = serde_json::from_str(&group)?;
        let mut internal: Value = serde_json::from_str(&internal)?;
        let values = values(&group, &internal);
        let data = group["EnabledMetrics"].as_array().into_iter().flatten().filter_map(|metric| {
            let name = metric["Metric"].as_str()?;
            Some(json!({"MetricName":name,"Value":values.get(name)?,"Timestamp":minute*60,"Unit":"Count",
                "Dimensions":[{"Name":"AutoScalingGroupName","Value":group["AutoScalingGroupName"]}]}))
        }).collect::<Vec<_>>();
        if !data.is_empty() {
            aws_mock::service_metrics::enqueue(
                db,
                &ctx,
                &json!({"Namespace":"AWS/AutoScaling","MetricData":data}),
            )?;
        }
        internal["metricMinute"] = json!(minute);
        save(db, &ctx, &group, &internal)?;
    }
    tx.commit()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn deleting_groups_do_not_starve_sample_batch() {
        let directory = std::path::PathBuf::from(".work")
            .join(format!("b29-asg-starvation-{}", uuid::Uuid::new_v4()));
        let store = aws_mock::Store::open(&directory.join("state.sqlite")).unwrap();
        let ctx = Context {
            account: "000000000000".into(),
            region: "us-east-1".into(),
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        {
            let db = store.lock().unwrap();
            for index in 0..101 {
                let group = json!({"AutoScalingGroupName":format!("group-{index:03}"),
                    "MinSize":0,"MaxSize":4,"DesiredCapacity":2,"Instances":[],
                    "EnabledMetrics":[{"Metric":"GroupDesiredCapacity","Granularity":"1Minute"}]});
                save(&db, &ctx, &group, &json!({"deleting":index<100})).unwrap();
            }
        }
        sample(&store, "", 120).unwrap();
        {
            let db = store.lock().unwrap();
            let count: i64 = db
                .query_row("SELECT count(*) FROM service_metric_pending", [], |r| {
                    r.get(0)
                })
                .unwrap();
            assert_eq!(count, 1);
            assert_eq!(load(&db, &ctx, "group-100").unwrap().1["metricMinute"], 2);
            assert!(load(&db, &ctx, "group-000").unwrap().1["metricMinute"].is_null());
            let raw: String = db
                .query_row("SELECT document FROM service_metric_pending", [], |r| {
                    r.get(0)
                })
                .unwrap();
            let payload: Value = serde_json::from_str(&raw).unwrap();
            assert_eq!(
                payload["MetricData"][0]["Dimensions"][0]["Value"],
                "group-100"
            );
        }
        drop(store);
        std::fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn lifecycle_counts_track_members_and_inflight_launch_once() {
        let group = json!({"MinSize":1,"MaxSize":8,"DesiredCapacity":7,"Instances":[
            {"InstanceId":"one","LifecycleState":"InService"},
            {"InstanceId":"two","LifecycleState":"Pending:Wait"},
            {"InstanceId":"three","LifecycleState":"Standby"},
            {"InstanceId":"four","LifecycleState":"Terminating:Proceed"}]});
        let result = values(&group, &json!({"task":{"kind":"launch"}}));
        assert_eq!(result["GroupTotalInstances"], 5);
        assert_eq!(result["GroupDesiredCapacity"], 7);
        assert_eq!(result["GroupPendingInstances"], 2);
        assert_eq!(result["GroupTotalCapacity"], 5);
        assert_eq!(
            values(&group, &json!({"task":{"kind":"launch","instance":"two"}}))["GroupTotalInstances"],
            4
        );
        assert_eq!(values(&group, &json!({}))["GroupTerminatingCapacity"], 1);
    }
}

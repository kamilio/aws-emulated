#![cfg(all(feature = "logs", feature = "cloudwatch"))]
use aws_mock::{Context, Store};
use serde_json::{Value, json};

#[test]
fn recorded_metric_filter_publications_preserve_defaults_and_dimension_sets() {
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/logs-metric-publishing-aws.json")).unwrap();
    let root = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("logs-metric-replay-{}", uuid::Uuid::new_v4()));
    let store = Store::open(&root.join("state.sqlite")).unwrap();
    let ctx = Context {
        account: "123456789012".into(),
        region: "eu-west-1".into(),
        endpoint: String::new(),
        identity: None,
        access_key: "test".into(),
    };
    let mut cases = Vec::new();
    for case in fixture["metricDefaults"]["cases"].as_array().unwrap() {
        cases.push((
            fixture["metricDefaults"].clone(),
            case["batches"].clone(),
            json!([case["expected"]]),
            Value::Null,
        ));
    }
    for case in fixture["extraction"]["cases"].as_array().unwrap() {
        cases.push((
            fixture["extraction"].clone(),
            json!([[case["message"].to_string()]]),
            json!([case["expected"]]),
            Value::Null,
        ));
    }
    let dimensions = &fixture["ordinaryDimensions"];
    let mut expected = dimensions["expectedSeries"].as_array().unwrap().clone();
    expected.extend(
        dimensions["absentSeries"]
            .as_array()
            .unwrap()
            .iter()
            .map(|series| json!({"dimensions":series["dimensions"],"datapoints":[]})),
    );
    cases.push((
        dimensions.clone(),
        json!([dimensions["messages"]
            .as_array()
            .unwrap()
            .iter()
            .map(Value::to_string)
            .collect::<Vec<_>>()]),
        json!(expected),
        Value::Null,
    ));
    for case in fixture["systemDimensions"]["cases"].as_array().unwrap() {
        cases.push((
            fixture["systemDimensions"].clone(),
            json!([fixture["systemDimensions"]["messages"]]),
            case["expectedSeries"].clone(),
            case["emitSystemFieldDimensions"].clone(),
        ));
    }
    cases.push((
        fixture["metricDefaults"].clone(),
        json!([["INFO", "INFO", "INFO"]]),
        json!([{"Sum":21,"SampleCount":3}]),
        Value::Null,
    ));
    let timestamp = chrono::Utc::now().timestamp() / 60 * 60 - 120;
    for (index, (definition, batches, expected, system)) in cases.into_iter().enumerate() {
        let group = format!("case-{index}");
        let logs = |action, value| aws_mock::logs::handle(&store, &ctx, action, &value).unwrap();
        logs("CreateLogGroup", json!({"logGroupName":group}));
        logs(
            "CreateLogStream",
            json!({"logGroupName":group,"logStreamName":"app"}),
        );
        let mut transformation = json!({"metricNamespace":"Recorded","metricName":group,"metricValue":definition["metricValue"]});
        for field in ["defaultValue", "dimensions"] {
            if let Some(value) = definition.get(field) {
                transformation[field] = value.clone();
            }
        }
        let mut filter = json!({"logGroupName":group,"filterName":"recorded","filterPattern":definition["filterPattern"],"metricTransformations":[transformation]});
        if !system.is_null() {
            filter["emitSystemFieldDimensions"] = system;
        }
        logs("PutMetricFilter", filter);
        for batch in batches.as_array().unwrap() {
            logs(
                "PutLogEvents",
                json!({"logGroupName":group,"logStreamName":"app","logEvents":batch.as_array().unwrap().iter().enumerate().map(|(i,message)|json!({"timestamp":timestamp*1000+i as i64,"message":message})).collect::<Vec<_>>()}),
            );
        }
        for series in expected.as_array().unwrap() {
            let dims = series["dimensions"].as_object().into_iter().flatten().map(|(name,value)|json!({"Name":name,"Value":if value=="<CALLER_ACCOUNT>" {json!(ctx.account)} else {value.clone()}})).collect::<Vec<_>>();
            let mut query = json!({"Namespace":"Recorded","MetricName":group,"StartTime":timestamp,"EndTime":timestamp+60,"Period":60,"Statistics":["Sum","SampleCount","Minimum","Maximum"],"Dimensions":dims});
            let result =
                aws_mock::cloudwatch::handle(&store, &ctx, "GetMetricStatistics", &query).unwrap();
            let points = result["Datapoints"].as_array().unwrap();
            if series.get("datapoints").is_some() {
                assert!(points.is_empty(), "{group}: {series} -> {result}");
            } else {
                assert_eq!(points.len(), 1, "{group}: {series} -> {result}");
                for statistic in ["Sum", "SampleCount", "Minimum", "Maximum"] {
                    if let Some(expected) = series.get(statistic) {
                        assert_eq!(
                            points[0][statistic].as_f64(),
                            expected.as_f64(),
                            "{group} {statistic}: {series} -> {result}"
                        );
                    }
                }
            }
            query["StartTime"] = json!(timestamp + 60);
            query["EndTime"] = json!(timestamp + 120);
            let idle =
                aws_mock::cloudwatch::handle(&store, &ctx, "GetMetricStatistics", &query).unwrap();
            assert_eq!(idle["Datapoints"], json!([]), "{group}: unwritten minute");
        }
    }
    drop(store);
    std::fs::remove_dir_all(root).unwrap();
}

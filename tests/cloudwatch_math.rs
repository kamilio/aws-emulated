#![cfg(feature = "cloudwatch")]
use aws_mock::{Context, Store};
use serde_json::{Value, json};
use std::path::PathBuf;
struct Fixture {
    root: PathBuf,
    store: Option<Store>,
    ctx: Context,
    end: i64,
}
impl Fixture {
    fn new() -> Self {
        let root = std::env::current_dir()
            .unwrap()
            .join(".work")
            .join(format!("metric-math-{}", uuid::Uuid::new_v4()));
        let store = Store::open(&root.join("state.sqlite")).unwrap();
        let ctx = Context::from_request(&axum::http::HeaderMap::new(), &"/".parse().unwrap(), "");
        Self {
            root,
            store: Some(store),
            ctx,
            end: chrono::Utc::now().timestamp() / 60 * 60,
        }
    }
    fn call(&self, action: &str, input: Value) -> Value {
        aws_mock::cloudwatch::handle(self.store.as_ref().unwrap(), &self.ctx, action, &input)
            .unwrap()
    }
    fn put(&self, metric: &str, minutes: i64, value: f64) {
        self.call("PutMetricData",json!({"Namespace":"Math","MetricData":[{"MetricName":metric,"Timestamp":self.end-minutes*60+1,"Value":value,"Unit":"Count"}]}));
    }
    fn get(&self, queries: Value) -> Value {
        self.call("GetMetricData", self.request(queries))
    }
    fn request(&self, queries: Value) -> Value {
        json!({"StartTime":self.end-180,"EndTime":self.end,"ScanBy":"TimestampAscending","MetricDataQueries":queries})
    }
    fn alarm(&self) -> Value {
        self.call("DescribeAlarms", json!({"AlarmNames":["math"]}))["MetricAlarms"][0].clone()
    }
    fn tick(&self) {
        aws_mock::cloudwatch::alarms::tick(self.store.as_ref().unwrap()).unwrap();
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}
fn metric(id: &str, name: &str) -> Value {
    json!({"Id":id,"ReturnData":false,"MetricStat":{"Metric":{"Namespace":"Math","MetricName":name},"Period":60,"Stat":"Sum","Unit":"Count"}})
}
fn queries(expression: &str) -> Value {
    json!([{"Id":"rate","Expression":expression,"ReturnData":true,"Label":"Error <rate> & requests"},metric("errors","Errors"),metric("requests","Requests")])
}
fn alarm(metrics: Value) -> Value {
    json!({"AlarmName":"math","Metrics":metrics,"Threshold":5,"ComparisonOperator":"GreaterThanThreshold","EvaluationPeriods":1,"TreatMissingData":"missing"})
}

#[test]
fn arithmetic_sparse_alignment_forward_references_and_conditionals() {
    let f = Fixture::new();
    for (minutes, errors, requests) in [(3, 20., 100.), (2, 1., 0.), (1, 1., 50.)] {
        f.put("Errors", minutes, errors);
        f.put("Requests", minutes, requests);
    }
    let result = f.get(queries("100 * errors / requests"));
    assert_eq!(result["MetricDataResults"][0]["Values"], json!([20., 2.]));
    assert_eq!(
        result["MetricDataResults"][0]["Timestamps"],
        json!([f.end - 180, f.end - 60])
    );
    assert_eq!(
        f.get(queries("IF(requests > 0, 100 * errors / requests, 0)"))["MetricDataResults"][0]["Values"],
        json!([20., 0., 2.])
    );
    assert_eq!(
        f.get(queries("IF(requests > 0, errors)"))["MetricDataResults"][0]["Values"],
        json!([20., 1.])
    );
    assert_eq!(
        f.get(queries("-2^2 + errors * (3 + 1)"))["MetricDataResults"][0]["Values"],
        json!([76., 0., 0.])
    );
    assert_eq!(
        f.get(queries(
            "IF(errors > 1 AND requests >= 100, errors, -requests)"
        ))["MetricDataResults"][0]["Values"],
        json!([20., -0., -50.])
    );
    // The absent source contributes zero only at times present in another operand.
    let mut q = queries("errors + missing");
    q.as_array_mut().unwrap().push(metric("missing", "Absent"));
    assert_eq!(
        f.get(q)["MetricDataResults"][0]["Values"],
        json!([20., 1., 1.])
    );
    let q = json!([{"Id":"rate","Expression":"rounded + 1"},{"Id":"rounded","Expression":"FLOOR(errors / requests * 100)","ReturnData":false},metric("errors","Errors"),metric("requests","Requests")]);
    assert_eq!(f.get(q)["MetricDataResults"][0]["Values"], json!([21., 3.]));
}

#[test]
fn functions_reduce_series_lists_and_preserve_scalar_dependencies() {
    let f = Fixture::new();
    f.put("Errors", 3, 1.);
    f.put("Errors", 1, 3.);
    f.put("Requests", 3, 9.);
    f.put("Requests", 1, 7.);
    for (expression, expected) in [
        ("SUM([errors, requests])", json!([10., 10.])),
        ("AVG([errors, requests])", json!([5., 5.])),
        ("MIN([errors, requests])", json!([1., 3.])),
        ("MAX([errors, requests])", json!([9., 7.])),
        ("errors / SUM(errors)", json!([0.25, 0.75])),
        ("errors - AVG(errors)", json!([-1., 1.])),
        ("SQRT(ABS(errors - 2))", json!([1., 1.])),
        ("CEIL(errors / 2)", json!([1., 2.])),
        ("errors / PERIOD(errors)", json!([1. / 60., 3. / 60.])),
        ("LOG(TIME_SERIES(1))", json!([0., 0., 0.])),
        ("LOG10(TIME_SERIES(100))", json!([2., 2., 2.])),
    ] {
        assert_eq!(
            f.get(queries(expression))["MetricDataResults"][0]["Values"],
            expected,
            "{expression}"
        );
    }
    let q = json!([{"Id":"rate","Expression":"errors / total"},{"Id":"total","Expression":"SUM(errors)","ReturnData":false},metric("errors","Errors")]);
    assert_eq!(
        f.get(q)["MetricDataResults"][0]["Values"],
        json!([0.25, 0.75])
    );
}

#[test]
fn fill_preserves_observations_and_supplies_missing_worker_counts() {
    let f = Fixture::new();
    f.put("Errors", 3, 0.);
    f.put("Errors", 1, 2.);
    assert_eq!(f.get(queries("FILL(errors, 7)"))["MetricDataResults"][0]["Values"], json!([0., 7., 2.]));
    assert_eq!(f.get(queries("FILL(requests, 0)"))["MetricDataResults"][0]["Values"], json!([0., 0., 0.]));
    f.put("Requests", 2, 5.);
    assert_eq!(f.get(queries("FILL(errors, requests)"))["MetricDataResults"][0]["Values"], json!([0., 5., 2.]));
    assert_eq!(f.get(queries("IF(errors > 0 AND FILL(requests, 0) == 0, 1, 0)"))["MetricDataResults"][0]["Values"], json!([0., 0., 1.]));
}

#[test]
fn fill_repeat_and_linear_respect_observations_and_unbounded_gaps() {
    let f = Fixture::new();
    f.put("Errors", 6, -6.);
    f.put("Errors", 2, 6.);
    for (mode, values, minutes) in [
        ("REPEAT", json!([-6., -6., -6., -6., 6., 6.]), vec![6, 5, 4, 3, 2, 1]),
        ("LINEAR", json!([-6., -3., 0., 3., 6.]), vec![6, 5, 4, 3, 2]),
    ] {
        let mut request = f.request(queries(&format!("FILL(errors, {mode})")));
        request["StartTime"] = json!(f.end - 420);
        let result = f.call("GetMetricData", request);
        assert_eq!(result["MetricDataResults"][0]["Values"], values, "{mode}");
        assert_eq!(result["MetricDataResults"][0]["Timestamps"], json!(minutes.into_iter().map(|minutes| f.end - minutes * 60).collect::<Vec<_>>()));
    }
    // A newly observed value becomes the boundary for both adjacent gaps.
    f.put("Errors", 4, 2.);
    let mut request = f.request(queries("FILL(errors, LINEAR)"));
    request["StartTime"] = json!(f.end - 420);
    assert_eq!(f.call("GetMetricData", request)["MetricDataResults"][0]["Values"], json!([-6., -2., 2., 4., 6.]));
}

#[test]
fn fill_modes_handle_empty_single_and_derived_series() {
    let f = Fixture::new();
    for mode in ["REPEAT", "LINEAR"] {
        assert_eq!(f.get(queries(&format!("FILL(errors, {mode})")))["MetricDataResults"][0]["Values"], json!([]));
    }
    f.put("Errors", 2, 0.);
    assert_eq!(f.get(queries("FILL(errors, REPEAT)"))["MetricDataResults"][0]["Values"], json!([0., 0.]));
    assert_eq!(f.get(queries("FILL(errors, LINEAR)"))["MetricDataResults"][0]["Values"], json!([0.]));
    assert_eq!(f.get(queries("FILL(errors + 2, REPEAT) * 3"))["MetricDataResults"][0]["Values"], json!([6., 6.]));
    assert_eq!(f.get(queries("FILL(FILL(errors, LINEAR), REPEAT)"))["MetricDataResults"][0]["Values"], json!([0., 0.]));
}

#[test]
fn fill_modes_keep_pagination_observations_stable() {
    for mode in ["REPEAT", "LINEAR"] {
        let f = Fixture::new();
        f.put("Errors", 3, 0.);
        f.put("Errors", 1, 4.);
        let expression = format!("FILL(errors, {mode})");
        let mut input = f.request(queries(&expression));
        input["MaxDatapoints"] = json!(1);
        let first = f.call("GetMetricData", input.clone());
        assert_eq!(first["MetricDataResults"][0]["Values"], json!([0.]));
        f.put("Errors", 1, 4.);
        input["NextToken"] = first["NextToken"].clone();
        let second = f.call("GetMetricData", input.clone());
        assert_eq!(second["MetricDataResults"][0]["Values"], json!([if mode == "LINEAR" { 2. } else { 0. }]));
        input["NextToken"] = second["NextToken"].clone();
        let third = f.call("GetMetricData", input);
        assert_eq!(third["MetricDataResults"][0]["Values"], json!([4.]));
        assert!(third.get("NextToken").is_none());
        assert_eq!(f.get(queries(&expression))["MetricDataResults"][0]["Values"], json!([0., if mode == "LINEAR" { 4. } else { 0. }, 8.]));
    }
}

#[test]
fn fill_modes_evaluate_alarms_from_sparse_metrics() {
    let f = Fixture::new();
    f.put("Errors", 2, 8.);
    f.call("PutMetricAlarm", alarm(queries("FILL(errors, REPEAT)")));
    f.tick();
    assert_eq!(f.alarm()["StateValue"], "ALARM");
    f.put("Errors", 1, 2.);
    f.tick();
    assert_eq!(f.alarm()["StateValue"], "OK");
    f.put("Requests", 3, 8.);
    f.put("Requests", 1, 0.);
    let mut input = alarm(queries("FILL(requests, LINEAR)"));
    input["Threshold"] = json!(3);
    input["EvaluationPeriods"] = json!(3);
    input["DatapointsToAlarm"] = json!(2);
    f.call("PutMetricAlarm", input);
    f.tick();
    assert_eq!(f.alarm()["StateValue"], "ALARM");
}

#[test]
fn queue_alarm_recovers_when_workers_report_capacity() {
    let f = Fixture::new();
    f.put("Visible", 1, 3.);
    let mut input = alarm(json!([
        {"Id":"alarm","Expression":"IF(visible > 0 AND FILL(running, 0) == 0, 1, 0)","ReturnData":true},
        metric("visible", "Visible"), metric("running", "Running")
    ]));
    input["Threshold"] = json!(0);
    f.call("PutMetricAlarm", input);
    f.tick();
    assert_eq!(f.alarm()["StateValue"], "ALARM");
    f.put("Running", 1, 1.);
    f.tick();
    assert_eq!(f.alarm()["StateValue"], "OK");
}

#[test]
fn pagination_keeps_the_same_sample_watermark_for_all_dependencies() {
    let f = Fixture::new();
    for minute in 1..=3 {
        f.put("Errors", minute, 1.);
        f.put("Requests", minute, 10.);
    }
    let mut input = f.request(queries("100 * errors / requests"));
    input["MaxDatapoints"] = json!(1);
    let first = f.call("GetMetricData", input.clone());
    assert_eq!(first["MetricDataResults"][0]["Values"], json!([10.]));
    f.put("Errors", 2, 9.);
    input["NextToken"] = first["NextToken"].clone();
    let second = f.call("GetMetricData", input.clone());
    assert_eq!(second["MetricDataResults"][0]["Values"], json!([10.]));
    input["NextToken"] = second["NextToken"].clone();
    let third = f.call("GetMetricData", input.clone());
    assert_eq!(third["MetricDataResults"][0]["Values"], json!([10.]));
    assert!(third.get("NextToken").is_none());
    input["MetricDataQueries"][0]["Expression"] = json!("errors");
    assert!(
        aws_mock::cloudwatch::handle(f.store.as_ref().unwrap(), &f.ctx, "GetMetricData", &input)
            .is_err()
    );
    assert_eq!(
        f.get(queries("100 * errors / requests"))["MetricDataResults"][0]["Values"],
        json!([10., 100., 10.])
    );
}

#[test]
fn alarm_math_evaluates_updates_restarts_and_replaces_single_metric_definitions() {
    let mut f = Fixture::new();
    f.put("Errors", 1, 20.);
    f.put("Requests", 1, 100.);
    let input = alarm(queries("100 * errors / requests"));
    f.call("PutMetricAlarm", input.clone());
    f.call(
        "PutCompositeAlarm",
        json!({"AlarmName":"math-parent","AlarmRule":"ALARM(math)"}),
    );
    f.tick();
    assert_eq!(
        f.call(
            "DescribeAlarms",
            json!({"AlarmNames":["math-parent"],"AlarmTypes":["CompositeAlarm"]})
        )["CompositeAlarms"][0]["StateValue"],
        "ALARM"
    );
    let stored = f.alarm();
    assert_eq!(stored["StateValue"], "ALARM");
    assert_eq!(stored["Metrics"], input["Metrics"]);
    for key in [
        "Namespace",
        "MetricName",
        "Dimensions",
        "Statistic",
        "Period",
        "Unit",
    ] {
        assert!(stored.get(key).is_none(), "{key}");
    }
    let reason: Value = serde_json::from_str(stored["StateReasonData"].as_str().unwrap()).unwrap();
    assert_eq!(reason["recentDatapoints"], json!([20.]));
    f.put("Requests", 1, 900.);
    f.tick();
    assert_eq!(f.alarm()["StateValue"], "OK");
    assert_eq!(
        f.call(
            "DescribeAlarms",
            json!({"AlarmNames":["math-parent"],"AlarmTypes":["CompositeAlarm"]})
        )["CompositeAlarms"][0]["StateValue"],
        "OK"
    );
    drop(f.store.take());
    f.store = Some(Store::open(&f.root.join("state.sqlite")).unwrap());
    f.tick();
    assert_eq!(f.alarm()["StateValue"], "OK");
    assert_eq!(f.alarm()["Metrics"], input["Metrics"]);
    let single = json!({"AlarmName":"math","Namespace":"Math","MetricName":"Errors","Statistic":"Sum","EvaluationPeriods":1,"Threshold":5,"ComparisonOperator":"GreaterThanThreshold"});
    f.call("PutMetricAlarm", single);
    f.tick();
    assert_eq!(f.alarm()["StateValue"], "ALARM");
    assert_eq!(f.alarm()["Period"], 60);
    assert!(f.alarm().get("Metrics").is_none());
    f.call("PutMetricAlarm", input);
    f.tick();
    assert_eq!(f.alarm()["StateValue"], "OK");
}

#[test]
fn invalid_graphs_types_functions_and_scopes_leave_existing_alarms_unchanged() {
    let f = Fixture::new();
    f.call("PutMetricAlarm", alarm(queries("errors")));
    let before = f.alarm();
    let mut cases = vec![
        queries("missing"),
        queries("rate + errors"),
        queries("errors +"),
        queries("SUM(errors)"),
        queries("1e999 + errors"),
        queries("SEARCH('anything')"),
        queries("IF(errors)"),
        queries("PERIOD(1)"),
        queries("TIME_SERIES(errors)"),
        queries("FILL(1, 2)"),
        queries("FILL(errors)"),
        queries("FILL(errors, [requests])"),
        queries("FILL(1, REPEAT)"),
        queries("FILL([errors], LINEAR)"),
        queries("FILL(errors, REPEAT, 0)"),
        queries("FILL(errors, repeat)"),
        queries("FILL(errors, REPEAT + 1)"),
        queries("REPEAT + errors"),
        queries("LINEAR"),
        queries("[errors, requests]"),
        queries("errors + [requests]"),
        queries("SUM([])"),
        queries("errors; DROP TABLE cloudwatch_samples"),
    ];
    let mut cycle = queries("other");
    cycle
        .as_array_mut()
        .unwrap()
        .push(json!({"Id":"other","Expression":"rate","ReturnData":false}));
    cases.push(cycle);
    let mut derived_period = queries("TIME_SERIES(PERIOD(derived))");
    derived_period
        .as_array_mut()
        .unwrap()
        .push(json!({"Id":"derived","Expression":"errors + requests","ReturnData":false}));
    cases.push(derived_period);
    let mut duplicate = queries("errors");
    duplicate[2]["Id"] = json!("errors");
    cases.push(duplicate);
    let mut cross = queries("errors");
    cross[1]["AccountId"] = json!("999999999999");
    cases.push(cross);
    let mut mixed = queries("errors");
    mixed[0]["Period"] = json!(300);
    cases.push(mixed);
    let mut returns = queries("errors");
    returns[1]["ReturnData"] = json!(true);
    cases.push(returns);
    let mut boolean = queries("errors");
    boolean[1]["ReturnData"] = json!("false");
    cases.push(boolean);
    cases.push(queries(&format!(
        "{}errors{}",
        "(".repeat(100),
        ")".repeat(100)
    )));
    for queries in cases {
        let result = aws_mock::cloudwatch::handle(
            f.store.as_ref().unwrap(),
            &f.ctx,
            "PutMetricAlarm",
            &alarm(queries.clone()),
        );
        assert!(result.is_err(), "{queries}");
        assert_eq!(f.alarm(), before);
    }
    let mut wrong = f.ctx.clone();
    wrong.account = "999999999999".into();
    let empty = aws_mock::cloudwatch::handle(
        f.store.as_ref().unwrap(),
        &wrong,
        "GetMetricData",
        &f.request(queries("errors")),
    )
    .unwrap();
    assert_eq!(empty["MetricDataResults"][0]["Values"], json!([]));
}

#[test]
fn ambiguous_units_do_not_stop_other_alarms_and_explicit_units_resolve_them() {
    let f = Fixture::new();
    f.put("Errors", 1, 20.);
    f.put("Requests", 1, 100.);
    f.call("PutMetricData",json!({"Namespace":"Math","MetricData":[{"MetricName":"Errors","Timestamp":f.end-59,"Value":999,"Unit":"Seconds"}]}));
    let mut q = queries("100 * errors / requests");
    q[1]["MetricStat"].as_object_mut().unwrap().remove("Unit");
    let mut healthy = alarm(queries("requests"));
    healthy["AlarmName"] = json!("healthy");
    f.call("PutMetricAlarm", healthy);
    f.call("PutMetricAlarm", alarm(q));
    f.tick();
    assert_eq!(
        f.call("DescribeAlarms", json!({"AlarmNames":["healthy"]}))["MetricAlarms"][0]["StateValue"],
        "ALARM"
    );
    assert_eq!(f.alarm()["StateValue"], "INSUFFICIENT_DATA");
    assert!(
        f.alarm()["StateReason"]
            .as_str()
            .unwrap()
            .contains("multiple units")
    );
    f.call("PutMetricAlarm", alarm(queries("100 * errors / requests")));
    f.tick();
    assert_eq!(f.alarm()["StateValue"], "ALARM");
}

#[test]
fn failed_alarm_writes_and_notification_admission_roll_back_state_and_history() {
    let mut f = Fixture::new();
    f.put("Errors", 1, 20.);
    f.put("Requests", 1, 100.);
    let mut input = alarm(queries("100 * errors / requests"));
    input["AlarmActions"] = json!([format!(
        "arn:{}:sns:{}:{}:math",
        f.ctx.partition(),
        f.ctx.region,
        f.ctx.account
    )]);
    f.call("PutMetricAlarm", input.clone());
    let before = f.alarm();
    let database = || rusqlite::Connection::open(f.root.join("state.sqlite")).unwrap();
    database().execute_batch("CREATE TRIGGER reject_math_update BEFORE UPDATE ON cloudwatch_alarms BEGIN SELECT RAISE(ABORT,'configuration checkpoint'); END").unwrap();
    input["Metrics"][0]["Expression"] = json!("errors + requests");
    assert!(
        aws_mock::cloudwatch::handle(f.store.as_ref().unwrap(), &f.ctx, "PutMetricAlarm", &input)
            .is_err()
    );
    assert_eq!(f.alarm(), before);
    database().execute_batch("DROP TRIGGER reject_math_update; CREATE TRIGGER reject_math_action BEFORE INSERT ON cloudwatch_alarm_actions BEGIN SELECT RAISE(ABORT,'action checkpoint'); END").unwrap();
    let count = || {
        database()
            .query_row("SELECT COUNT(*) FROM cloudwatch_alarm_history", [], |r| {
                r.get::<_, i64>(0)
            })
            .unwrap()
    };
    let history = count();
    assert!(aws_mock::cloudwatch::alarms::tick(f.store.as_ref().unwrap()).is_err());
    assert_eq!(f.alarm(), before);
    assert_eq!(count(), history);
    database()
        .execute_batch("DROP TRIGGER reject_math_action")
        .unwrap();
    f.tick();
    assert_eq!(f.alarm()["StateValue"], "ALARM");
    let pending = || {
        database()
            .query_row("SELECT COUNT(*) FROM cloudwatch_alarm_actions", [], |r| {
                r.get::<_, i64>(0)
            })
            .unwrap()
    };
    assert_eq!(pending(), 1);
    f.tick();
    assert_eq!(pending(), 1);
    drop(f.store.take());
    f.store = Some(Store::open(&f.root.join("state.sqlite")).unwrap());
    f.tick();
    assert_eq!(f.alarm()["StateValue"], "ALARM");
    assert_eq!(
        rusqlite::Connection::open(f.root.join("state.sqlite"))
            .unwrap()
            .query_row("SELECT COUNT(*) FROM cloudwatch_alarm_actions", [], |r| r
                .get::<_, i64>(
                0
            ))
            .unwrap(),
        1
    );
}


#[test]
fn fill_lists_apply_each_replacement_to_each_series() {
    let f = Fixture::new();
    f.put("Errors", 3, -2.);
    f.put("Errors", 1, 2.);
    f.put("Requests", 2, 10.);
    for (replacement, expected) in [
        ("0", json!([-2., 10., 2.])),
        ("5", json!([3., 15., 7.])),
        ("errors", json!([-4., 10., 4.])),
        ("REPEAT", json!([-2., 8., 12.])),
        ("LINEAR", json!([-2., 10., 2.])),
    ] {
        let expression = format!("SUM(FILL([errors, requests], {replacement}))");
        assert_eq!(f.get(queries(&expression))["MetricDataResults"][0]["Values"], expected, "{replacement}");
    }
    assert_eq!(f.get(queries("AVG(FILL(FILL([errors, requests], LINEAR), REPEAT))"))["MetricDataResults"][0]["Values"], json!([-1., 5., 6.]));
    assert_eq!(f.get(queries("MAX(FILL([errors, requests], 5))"))["MetricDataResults"][0]["Values"], json!([5., 10., 5.]));
    assert_eq!(f.get(queries("MIN(FILL([errors, requests], 5))"))["MetricDataResults"][0]["Values"], json!([-2., 5., 2.]));
}

#[test]
fn intermediate_list_queries_support_reductions_alarms_and_stable_pages() {
    let f = Fixture::new();
    f.put("Errors", 3, 2.);
    f.put("Errors", 1, 6.);
    f.put("Requests", 2, 10.);
    let mut input = queries("SUM(filled)");
    input.as_array_mut().unwrap().extend([
        json!({"Id":"filled","Expression":"FILL(source, REPEAT)","ReturnData":false}),
        json!({"Id":"source","Expression":"[errors, requests]","ReturnData":false}),
    ]);
    f.call("PutMetricAlarm", alarm(input.clone()));
    f.tick();
    assert_eq!(f.alarm()["StateValue"], "ALARM");
    let mut request = f.request(input.clone());
    request["MaxDatapoints"] = json!(1);
    for (page, expected) in [2., 12., 16.].into_iter().enumerate() {
        let result = f.call("GetMetricData", request.clone());
        assert_eq!(result["MetricDataResults"][0]["Values"], json!([expected]));
        if page == 0 { f.put("Errors", 1, 4.); }
        request["NextToken"] = result["NextToken"].clone();
        if page == 2 { assert!(result.get("NextToken").is_none()); }
    }
    assert_eq!(f.get(input)["MetricDataResults"][0]["Values"], json!([2., 12., 20.]));
}

#[test]
fn list_fills_preserve_empty_series_and_missing_boundaries() {
    let f = Fixture::new();
    for mode in ["REPEAT", "LINEAR"] {
        assert_eq!(f.get(queries(&format!("SUM(FILL([errors, requests], {mode}))")))["MetricDataResults"][0]["Values"], json!([]));
    }
    assert_eq!(f.get(queries("SUM(FILL([errors, requests], 3))"))["MetricDataResults"][0]["Values"], json!([6., 6., 6.]));
    assert_eq!(f.get(queries("SUM(FILL([errors, requests], errors))"))["MetricDataResults"][0]["Values"], json!([]));
    f.put("Errors", 2, 0.);
    assert_eq!(f.get(queries("SUM(FILL([errors, requests], REPEAT))"))["MetricDataResults"][0]["Values"], json!([0., 0.]));
    assert_eq!(f.get(queries("SUM(FILL([errors, requests], LINEAR))"))["MetricDataResults"][0]["Values"], json!([0.]));
}


#[test]
fn direct_list_outputs_remain_explicitly_unsupported() {
    let f = Fixture::new();
    for expression in ["[errors, requests]", "FILL([errors, requests], 0)", "FILL([errors], REPEAT)"] {
        let error = aws_mock::cloudwatch::handle(f.store.as_ref().unwrap(), &f.ctx, "GetMetricData", &f.request(queries(expression))).unwrap_err();
        assert_eq!(error.code, "NotImplemented");
    }
}

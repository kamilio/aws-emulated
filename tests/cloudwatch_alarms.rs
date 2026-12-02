#![cfg(feature = "cloudwatch")]
use serde_json::json;

#[test]
fn embedded_composite_alarms_need_no_cli_or_runtime() {
    let directory = std::env::current_dir().unwrap().join(".work")
        .join(format!("cloudwatch-composite-{}", uuid::Uuid::new_v4()));
    let database = directory.join("state.sqlite");
    let ctx = aws_mock::Context::from_request(&axum::http::HeaderMap::new(), &"/".parse().unwrap(), "");
    for restart in [false, true] {
        let store = aws_mock::Store::open(&database).unwrap();
        let call = |action, input| aws_mock::cloudwatch::handle(&store, &ctx, action, &input).unwrap();
        if !restart {
            call("PutCompositeAlarm", json!({"AlarmName":"child","AlarmRule":"FALSE"}));
            call("PutCompositeAlarm", json!({"AlarmName":"parent","AlarmRule":"ALARM(child)"}));
            call("SetAlarmState", json!({"AlarmName":"child","StateValue":"ALARM","StateReason":"embedded"}));
        }
        aws_mock::cloudwatch::alarms::tick(&store).unwrap();
        let alarms = call("DescribeAlarms", json!({"AlarmTypes":["CompositeAlarm"]}));
        assert_eq!(alarms["MetricAlarms"], json!([]));
        assert_eq!(alarms["CompositeAlarms"].as_array().unwrap().len(), 2);
        for alarm in alarms["CompositeAlarms"].as_array().unwrap() {
            assert_eq!(alarm["StateValue"], "ALARM");
        }
        let history = call("DescribeAlarmHistory", json!({"AlarmTypes":["CompositeAlarm"],"AlarmName":"parent","HistoryItemType":"StateUpdate"}));
        assert_eq!(history["AlarmHistoryItems"].as_array().unwrap().len(), 2);
        assert_eq!(history["AlarmHistoryItems"][0]["AlarmType"], "CompositeAlarm");
    }
    std::fs::remove_dir_all(directory).unwrap();
}

#[test]
fn embedded_suppression_survives_reopening_without_a_background_runtime() {
    let directory = std::env::current_dir().unwrap().join(".work")
        .join(format!("cloudwatch-suppression-{}", uuid::Uuid::new_v4()));
    let database = directory.join("state.sqlite");
    let ctx = aws_mock::Context::from_request(&axum::http::HeaderMap::new(), &"/".parse().unwrap(), "");
    for restart in [false,true] {
        let store = aws_mock::Store::open(&database).unwrap();
        let call = |action,input|aws_mock::cloudwatch::handle(&store,&ctx,action,&input).unwrap();
        if !restart {
            call("PutCompositeAlarm",json!({"AlarmName":"maintenance","AlarmRule":"TRUE"}));
            call("PutCompositeAlarm",json!({"AlarmName":"application","AlarmRule":"TRUE","ActionsSuppressor":"maintenance","ActionsSuppressorWaitPeriod":0,"ActionsSuppressorExtensionPeriod":0,"AlarmActions":[format!("arn:{}:sns:{}:{}:events",ctx.partition(),ctx.region,ctx.account)]}));
        }
        let get=||call("DescribeAlarms",json!({"AlarmNames":["application"],"AlarmTypes":["CompositeAlarm"]}))["CompositeAlarms"][0].clone();
        assert_eq!(get()["StateValue"],"ALARM");
        assert_eq!(get()["ActionsSuppressedBy"],"Alarm");
        aws_mock::cloudwatch::alarms::tick(&store).unwrap();
        assert_eq!(get()["ActionsSuppressedBy"],"Alarm");
        if restart {
            call("PutCompositeAlarm",json!({"AlarmName":"maintenance","AlarmRule":"FALSE"}));
            assert!(get().get("ActionsSuppressedBy").is_none());
            assert_eq!(get()["StateValue"],"ALARM");
            let entries=call("DescribeAlarmHistory",json!({"AlarmName":"application","AlarmTypes":["CompositeAlarm"],"HistoryItemType":"Action"}));
            let data:serde_json::Value=serde_json::from_str(entries["AlarmHistoryItems"][0]["HistoryData"].as_str().unwrap()).unwrap();
            assert_eq!(data["actionState"],"Suppressed");
        }
    }
    std::fs::remove_dir_all(directory).unwrap();
}

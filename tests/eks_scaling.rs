#![cfg(feature = "autoscaling")]
use aws_mock::{Context, Store, eks_scaling::handle};
use serde_json::{Value, json};

const OWNER: &str = "11111111111111111111111111111111";
fn request(sequence: i64) -> Value {
    json!({"owner":OWNER,"token":format!("{sequence:032x}"),"sequence":sequence})
}
fn create(ctx: &Context) -> Value {
    let name = format!("eks-workers-{OWNER}");
    json!({"group":{
        "AutoScalingGroupName":name,
        "AutoScalingGroupARN":format!("arn:{}:autoscaling:{}:{}:autoScalingGroup:{}:autoScalingGroupName/{name}",ctx.partition(),ctx.region,ctx.account,uuid::Uuid::new_v4()),
        "CreatedTime":"2026-12-03T00:00:00Z","MinSize":0,"MaxSize":3,"DesiredCapacity":1,
        "VPCZoneIdentifier":"subnet-local","AvailabilityZones":["us-east-1a"],
        "LaunchTemplate":{"LaunchTemplateId":"lt-local","LaunchTemplateName":"managed","Version":"1"},
        "Instances":[],"SuspendedProcesses":[],"EnabledMetrics":[],"LoadBalancerNames":[],"TargetGroupARNs":[],
        "TerminationPolicies":["Default"],"Tags":[],"CapacityRebalance":false,"HealthCheckType":"EC2",
        "HealthCheckGracePeriod":0,"DefaultCooldown":300,"NewInstancesProtectedFromScaleIn":false,
        "ServiceLinkedRoleARN":format!("arn:{}:iam::{}:role/aws-service-role/autoscaling.amazonaws.com/AWSServiceRoleForAutoScaling",ctx.partition(),ctx.account)
    },"internal":{"eks":{"runtime":"eks","cluster":"cluster","nodegroup":"workers","groupId":OWNER,"remote":true},"memberTimes":{},"nextAttempt":0,"createdWithTargets":[]}})
}
fn with_store(test: impl FnOnce(&Store, &Context, &std::path::Path)) {
    let directory = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("eks-scaling-{}", uuid::Uuid::new_v4()));
    let path = directory.join("state.sqlite");
    let store = Store::open(&path).unwrap();
    let ctx = Context::from_request(&axum::http::HeaderMap::new(), &"/".parse().unwrap(), "");
    test(&store, &ctx, &path);
    drop(store);
    std::fs::remove_dir_all(directory).unwrap();
}
fn reserve(store: &Store, ctx: &Context, sequence: i64) -> (Value, Value) {
    let mut input = request(sequence);
    input["create"] = create(ctx);
    let snapshot = handle(store, ctx, "ReserveEksScaling", &input).unwrap();
    (input, snapshot)
}
fn finish_input(input: &Value, snapshot: &Value) -> Value {
    let mut input = input.clone();
    input["result"] = json!({"group":snapshot[0],"internal":snapshot[1]});
    input
}
fn add_member(input: &mut Value) {
    let group = &mut input["result"]["group"];
    group["Instances"] = json!([{"InstanceId":"i-worker","InstanceType":"t3.small","AvailabilityZone":"us-east-1a","LifecycleState":"InService","HealthStatus":"Healthy","ProtectedFromScaleIn":true,"LaunchTemplate":group["LaunchTemplate"]}]);
    input["result"]["internal"]["memberTimes"] = json!({"i-worker":1});
}
fn count(store: &Store, table: &str) -> i64 {
    store
        .lock()
        .unwrap()
        .query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0))
        .unwrap()
}

#[test]
fn malformed_creation_never_poisons_the_public_catalog() {
    with_store(|store, ctx, _| {
        let valid = create(ctx);
        for (pointer, value) in [
            ("/group/MinSize", Value::Null),
            ("/group/MaxSize", json!(0)),
            ("/group/DesiredCapacity", json!(4)),
            ("/group/Instances", json!({})),
            ("/group/Tags", Value::Null),
            ("/group/SuspendedProcesses", json!("bad")),
            ("/group/LaunchTemplate", Value::Null),
            ("/internal/memberTimes", json!([])),
            ("/internal/eks/groupId", json!("wrong")),
            (
                "/group/AutoScalingGroupARN",
                json!("arn:aws:autoscaling:us-west-2:other:group"),
            ),
        ] {
            let mut input = request(1);
            input["create"] = valid.clone();
            *input["create"].pointer_mut(pointer).unwrap() = value;
            assert!(
                handle(store, ctx, "ReserveEksScaling", &input).is_err(),
                "{pointer}"
            );
            assert_eq!(count(store, "autoscaling_groups"), 0);
            assert_eq!(count(store, "autoscaling_eks_owners"), 0);
            assert_eq!(count(store, "autoscaling_eks_requests"), 0);
        }
        reserve(store, ctx, 1);
    });
}

#[test]
fn finish_preserves_configuration_and_protection() {
    with_store(|store, ctx, _| {
        let (input, snapshot) = reserve(store, ctx, 1);
        let mut finish = finish_input(&input, &snapshot);
        add_member(&mut finish);
        let snapshot = handle(store, ctx, "FinishEksScaling", &finish).unwrap();
        let (input, fresh) = reserve(store, ctx, 2);
        assert_eq!(fresh, snapshot);
        let valid = finish_input(&input, &fresh);
        for (pointer, value) in [
            ("/result/group/Tags", json!([{"Key":"overwritten"}])),
            (
                "/result/group/Instances/0/ProtectedFromScaleIn",
                json!(false),
            ),
            ("/result/group/Instances/0/HealthStatus", json!("Unhealthy")),
            ("/result/group/LaunchTemplate/Version", json!("2")),
            ("/result/internal/eks/cluster", json!("other")),
            ("/result/internal/memberTimes", json!([])),
        ] {
            let mut changed = valid.clone();
            *changed.pointer_mut(pointer).unwrap() = value;
            assert!(
                handle(store, ctx, "FinishEksScaling", &changed).is_err(),
                "{pointer}"
            );
            assert_eq!(
                handle(store, ctx, "ReserveEksScaling", &input).unwrap(),
                fresh
            );
        }
        let mut valid = valid;
        valid["result"]["group"]["Instances"][0]["LifecycleState"] = json!("Terminating");
        assert_eq!(
            handle(store, ctx, "FinishEksScaling", &valid).unwrap()[0]["Instances"][0]["ProtectedFromScaleIn"],
            true
        );
    });
}

#[test]
fn recovery_fences_stale_requests_and_bounds_receipts() {
    with_store(|store, ctx, _| {
        let cancelled = request(1);
        assert!(
            handle(store, ctx, "FinishEksScaling", &cancelled)
                .unwrap()
                .is_null()
        );
        let mut delayed = cancelled.clone();
        delayed["create"] = create(ctx);
        assert!(handle(store, ctx, "ReserveEksScaling", &delayed).is_err());
        assert_eq!(count(store, "autoscaling_groups"), 0);
        let (input, snapshot) = reserve(store, ctx, 2);
        assert_eq!(
            handle(store, ctx, "ReserveEksScaling", &input).unwrap(),
            snapshot
        );
        assert_eq!(
            handle(store, ctx, "ReserveEksScaling", &input).unwrap(),
            snapshot
        );
        assert!(handle(store, ctx, "ReserveEksScaling", &request(3)).is_err());
        let mut collision = input.clone();
        collision["token"] = json!("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa");
        assert!(handle(store, ctx, "FinishEksScaling", &collision).is_err());
        let finished = finish_input(&input, &snapshot);
        assert_eq!(
            handle(store, ctx, "FinishEksScaling", &finished).unwrap(),
            snapshot
        );
        assert_eq!(
            handle(store, ctx, "FinishEksScaling", &finished).unwrap(),
            snapshot
        );
        for sequence in 3..103 {
            let (input, snapshot) = reserve(store, ctx, sequence);
            assert!(
                handle(store, ctx, "FinishEksScaling", &cancelled)
                    .unwrap()
                    .is_null()
            );
            assert!(handle(store, ctx, "ReserveEksScaling", &delayed).is_err());
            assert_eq!(
                handle(store, ctx, "ReserveEksScaling", &input).unwrap(),
                snapshot
            );
            handle(store, ctx, "FinishEksScaling", &input).unwrap();
        }
        assert_eq!(count(store, "autoscaling_eks_requests"), 1);
        assert_eq!(count(store, "autoscaling_eks_owners"), 1);
    });
}

#[test]
fn failed_finish_rolls_back_membership_activity_receipt_and_unlock() {
    with_store(|store, ctx, _| {
        let (input, snapshot) = reserve(store, ctx, 1);
        let mut finish = finish_input(&input, &snapshot);
        add_member(&mut finish);
        for table in ["autoscaling_activities", "autoscaling_eks_requests"] {
            let operation = if table == "autoscaling_activities" {
                "INSERT"
            } else {
                "UPDATE"
            };
            store.lock().unwrap().execute_batch(&format!("CREATE TRIGGER fail BEFORE {operation} ON {table} BEGIN SELECT RAISE(ABORT,'injected handoff failure'); END;")).unwrap();
            assert!(handle(store, ctx, "FinishEksScaling", &finish).is_err());
            assert_eq!(
                handle(store, ctx, "ReserveEksScaling", &input).unwrap(),
                snapshot
            );
            assert_eq!(count(store, "autoscaling_activities"), 0);
            let db = store.lock().unwrap();
            let (document, internal): (String, String) = db
                .query_row(
                    "SELECT document,internal FROM autoscaling_groups",
                    [],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .unwrap();
            assert_eq!(
                serde_json::from_str::<Value>(&document).unwrap(),
                snapshot[0]
            );
            assert_eq!(
                serde_json::from_str::<Value>(&internal).unwrap()["eksTask"],
                input["token"]
            );
            db.execute_batch("DROP TRIGGER fail").unwrap();
        }
        let committed = handle(store, ctx, "FinishEksScaling", &finish).unwrap();
        assert_eq!(count(store, "autoscaling_activities"), 1);
        assert_eq!(
            handle(store, ctx, "FinishEksScaling", &finish).unwrap(),
            committed
        );
        assert_eq!(count(store, "autoscaling_activities"), 1);
    });
}

#[test]
fn deletion_and_scope_do_not_recreate_owned_resources() {
    with_store(|store, ctx, _| {
        let (input, snapshot) = reserve(store, ctx, 1);
        let mut other = ctx.clone();
        other.account = "999999999999".into();
        assert!(handle(store, &other, "ReserveEksScaling", &input).is_err());
        assert!(
            handle(store, &other, "FinishEksScaling", &input)
                .unwrap()
                .is_null()
        );
        assert_eq!(
            handle(store, ctx, "ReserveEksScaling", &input).unwrap(),
            snapshot
        );
        let mut delete = finish_input(&input, &snapshot);
        delete["result"]["delete"] = json!(true);
        assert!(
            handle(store, ctx, "FinishEksScaling", &delete)
                .unwrap()
                .is_null()
        );
        assert_eq!(count(store, "autoscaling_groups"), 0);
        let (input, snapshot) = reserve(store, ctx, 2);
        assert!(snapshot.is_null());
        assert!(
            handle(store, ctx, "FinishEksScaling", &input)
                .unwrap()
                .is_null()
        );
        assert_eq!(count(store, "autoscaling_groups"), 0);
    });
}

#[test]
fn pending_handoff_survives_owner_restart() {
    let directory = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("eks-scaling-{}", uuid::Uuid::new_v4()));
    let path = directory.join("state.sqlite");
    let ctx = Context::from_request(&axum::http::HeaderMap::new(), &"/".parse().unwrap(), "");
    let (input, snapshot) = {
        let store = Store::open(&path).unwrap();
        reserve(&store, &ctx, 1)
    };
    {
        let store = Store::open(&path).unwrap();
        assert_eq!(
            handle(&store, &ctx, "ReserveEksScaling", &input).unwrap(),
            snapshot
        );
        let mut finish = finish_input(&input, &snapshot);
        add_member(&mut finish);
        handle(&store, &ctx, "FinishEksScaling", &finish).unwrap();
    }
    {
        let store = Store::open(&path).unwrap();
        let mut finish = finish_input(&input, &snapshot);
        add_member(&mut finish);
        assert_eq!(
            handle(&store, &ctx, "FinishEksScaling", &finish).unwrap()[0]["Instances"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
        assert_eq!(count(&store, "autoscaling_activities"), 1);
    }
    std::fs::remove_dir_all(directory).unwrap();
}

#[test]
fn failed_reservation_rolls_back_group_owner_and_receipt() {
    with_store(|store, ctx, _| {
        let mut input = request(1);
        input["create"] = create(ctx);
        for table in ["autoscaling_eks_owners", "autoscaling_eks_requests"] {
            store.lock().unwrap().execute_batch(&format!("CREATE TRIGGER fail BEFORE INSERT ON {table} BEGIN SELECT RAISE(ABORT,'injected reserve failure'); END;")).unwrap();
            assert!(handle(store, ctx, "ReserveEksScaling", &input).is_err());
            for table in [
                "autoscaling_groups",
                "autoscaling_eks_owners",
                "autoscaling_eks_requests",
            ] {
                assert_eq!(count(store, table), 0);
            }
            store
                .lock()
                .unwrap()
                .execute_batch("DROP TRIGGER fail")
                .unwrap();
        }
        assert!(
            handle(store, ctx, "ReserveEksScaling", &input)
                .unwrap()
                .is_array()
        );
    });
}

#![cfg(feature = "ec2")]
use aws_mock::{
    Context, Store,
    ec2_catalog::{self as ec2, eks, eks_compute::handle},
};
use rusqlite::params;
use serde_json::{Value, json};
const OWNER: &str = "11111111111111111111111111111111";
const CLUSTER: &str = "22222222222222222222222222222222";
const NODE: &str = "33333333333333333333333333333333";
fn with_store(test: impl FnOnce(Store, Context, &std::path::Path)) {
    let directory = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("eks-compute-owner-{}", uuid::Uuid::new_v4()));
    let path = directory.join("state.sqlite");
    let store = Store::open(&path).unwrap();
    let ctx = Context::from_request(&axum::http::HeaderMap::new(), &"/".parse().unwrap(), "");
    {
        let db = store.lock().unwrap();
        ec2::save(
            &db,
            &ctx,
            "vpc",
            "vpc-test",
            &json!({"vpcId":"vpc-test","cidrBlock":"10.80.0.0/16"}),
        )
        .unwrap();
        for (n, zone) in [(0, "a"), (1, "b"), (2, "a")] {
            let id = format!("subnet-{n}");
            ec2::save(&db,&ctx,"subnet",&id,&json!({"subnetId":id,"vpcId":"vpc-test","cidrBlock":format!("10.80.{n}.0/24"),"availabilityZone":format!("{}{zone}",ctx.region),"availableIpAddressCount":251})).unwrap();
        }
    }
    eks::handle(&store,&ctx,"AcquireEksNetwork",&json!({"owner":CLUSTER,"request":{"name":"app","resourcesVpcConfig":{"subnetIds":["subnet-0","subnet-1"]}}})).unwrap();
    test(store, ctx, &path);
    std::fs::remove_dir_all(directory).unwrap();
}
fn acquire() -> Value {
    json!({"owner":OWNER,"request":{"clusterOwner":CLUSTER,"clusterName":"app","nodegroupName":"workers","subnets":["subnet-2"],"instanceTypes":["t3.medium"],"diskSize":20}})
}
fn allocation() -> Value {
    json!({"owner":OWNER,"node":NODE,"request":{"ordinal":0,"tags":[{"Key":"application","Value":"local","PropagateAtLaunch":true}]}})
}
fn count(store: &Store, table: &str) -> i64 {
    store
        .lock()
        .unwrap()
        .query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0))
        .unwrap()
}
fn resources(store: &Store) -> Vec<(String, String)> {
    let db = store.lock().unwrap();
    let mut q = db
        .prepare("SELECT document,attributes FROM ec2_resources ORDER BY account,region,kind,id")
        .unwrap();
    q.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
}
#[test]
fn validated_group_ownership_protects_zero_capacity_dependencies_and_replays() {
    with_store(|store, ctx, path| {
        for (pointer, value) in [
            ("/request/diskSize", json!(0)),
            ("/request/instanceTypes", json!([])),
            ("/request/subnets", json!([])),
            ("/request/subnets", json!(["subnet-2", "subnet-2"])),
            ("/request/clusterName", json!("other")),
            ("/request/clusterOwner", json!("a".repeat(32))),
            ("/request/nodegroupName", json!("bad/name")),
        ] {
            let mut input = acquire();
            *input.pointer_mut(pointer).unwrap() = value;
            let before = resources(&store);
            assert!(
                handle(&store, &ctx, "AcquireEksCompute", &input).is_err(),
                "{pointer}"
            );
            assert_eq!(count(&store, "ec2_eks_compute"), 0);
            assert_eq!(resources(&store), before);
        }
        let group = handle(&store, &ctx, "AcquireEksCompute", &acquire()).unwrap();
        assert_eq!(
            handle(&store, &ctx, "AcquireEksCompute", &acquire()).unwrap(),
            group
        );
        let mut changed = acquire();
        changed["request"]["diskSize"] = json!(30);
        assert_eq!(
            handle(&store, &ctx, "AcquireEksCompute", &changed)
                .unwrap_err()
                .code,
            "IdempotentParameterMismatch"
        );
        for (account, region) in [
            ("111122223333", ctx.region.as_str()),
            (ctx.account.as_str(), "eu-west-1"),
        ] {
            let mut other = ctx.clone();
            other.account = account.into();
            other.region = region.into();
            assert!(handle(&store, &other, "ReadEksCompute", &json!({"owner":OWNER})).is_err());
        }
        assert_eq!(
            ec2::check_eks_dependency(&*store.lock().unwrap(), &ctx, "subnetIds", "subnet-2")
                .unwrap_err()
                .code,
            "DependencyViolation"
        );
        assert_eq!(
            eks::handle(&store, &ctx, "ReleaseEksNetwork", &json!({"owner":CLUSTER}))
                .unwrap_err()
                .code,
            "DependencyViolation"
        );
        drop(store);
        let store = Store::open(path).unwrap();
        assert_eq!(
            handle(&store, &ctx, "AcquireEksCompute", &acquire()).unwrap(),
            group
        );
        handle(&store, &ctx, "ReleaseEksCompute", &json!({"owner":OWNER})).unwrap();
        ec2::check_eks_dependency(&*store.lock().unwrap(), &ctx, "subnetIds", "subnet-2").unwrap();
        eks::handle(&store, &ctx, "ReleaseEksNetwork", &json!({"owner":CLUSTER})).unwrap();
        assert!(handle(&store, &ctx, "AcquireEksCompute", &acquire()).is_err());
    });
}
#[test]
fn worker_receipts_fence_reordered_requests_and_preserve_lifecycle_intent() {
    with_store(|store, ctx, _| {
        handle(&store, &ctx, "AcquireEksCompute", &acquire()).unwrap();
        let first = handle(&store, &ctx, "AllocateEksWorker", &allocation()).unwrap();
        let id = first["instance"]["instanceId"].as_str().unwrap();
        assert_eq!(
            handle(&store, &ctx, "AllocateEksWorker", &allocation()).unwrap(),
            first
        );
        assert_eq!(count(&store, "ec2_eks_workers"), 1);
        assert!(
            aws_mock::ec2_catalog::eks_compute::owns(&*store.lock().unwrap(), &ctx, id).unwrap()
        );
        let mut different = allocation();
        different["request"]["tags"][0]["Value"] = json!("changed");
        assert_eq!(
            handle(&store, &ctx, "AllocateEksWorker", &different)
                .unwrap_err()
                .code,
            "IdempotentParameterMismatch"
        );
        assert!(handle(&store, &ctx, "ReleaseEksCompute", &json!({"owner":OWNER})).is_err());
        let mut checkpoint = json!({"owner":OWNER,"node":NODE,"operation":"ready"});
        assert_eq!(
            handle(&store, &ctx, "CheckpointEksWorker", &checkpoint).unwrap()["instance"]["instanceState"]
                ["name"],
            "running"
        );
        {
            let db = store.lock().unwrap();
            db.execute("UPDATE ec2_resources SET attributes=json_set(attributes,'$.restartRequested','new') WHERE account=?1 AND region=?2 AND id=?3",params![ctx.account,ctx.region,id]).unwrap();
        }
        checkpoint["operation"] = json!("begin_restart");
        checkpoint["restart"] = json!("new");
        checkpoint["started"] = json!("first-start");
        assert_eq!(
            handle(&store, &ctx, "CheckpointEksWorker", &checkpoint).unwrap()["applied"],
            true
        );
        // A retry after Docker restarted must not replace the saved baseline.
        checkpoint["started"] = json!("second-start");
        let replay = handle(&store, &ctx, "CheckpointEksWorker", &checkpoint).unwrap();
        assert_eq!(replay["applied"], false);
        assert_eq!(replay["attributes"]["restartStartedAt"], "first-start");
        checkpoint["operation"] = json!("finish_restart");
        checkpoint["restart"] = json!("old");
        assert_eq!(
            handle(&store, &ctx, "CheckpointEksWorker", &checkpoint).unwrap()["attributes"]["restartRequested"],
            "new"
        );
        handle(&store, &ctx, "ReleaseEksWorker", &allocation()).unwrap();
        handle(&store, &ctx, "ReleaseEksWorker", &allocation()).unwrap();
        assert!(handle(&store, &ctx, "AllocateEksWorker", &allocation()).is_err());
        assert!(
            aws_mock::ec2_catalog::eks_compute::owns(&*store.lock().unwrap(), &ctx, id).unwrap()
        );
        assert_eq!(
            handle(
                &store,
                &ctx,
                "ReadEksCompute",
                &json!({"owner":OWNER,"nodes":[NODE]})
            )
            .unwrap()[NODE]["instance"]["instanceState"]["name"],
            "terminated"
        );
        let mut late = allocation();
        late["node"] = json!("4".repeat(32));
        handle(&store, &ctx, "ReleaseEksWorker", &late).unwrap();
        assert!(handle(&store, &ctx, "AllocateEksWorker", &late).is_err());
        handle(&store, &ctx, "ReleaseEksCompute", &json!({"owner":OWNER})).unwrap();
        assert_eq!(count(&store, "ec2_eks_workers"), 0);
        assert!(handle(&store, &ctx, "AllocateEksWorker", &late).is_err());
        let db = store.lock().unwrap();
        assert_eq!(
            ec2::load(&db, &ctx, "subnet", "subnet-2").unwrap()["availableIpAddressCount"],
            251
        );
        assert_eq!(
            ec2::load(&db, &ctx, "instance", id).unwrap()["instanceState"]["name"],
            "terminated"
        );
    });
}
#[test]
fn owner_checkpoint_failures_roll_back_allocations_and_cleanup() {
    with_store(|store, ctx, _| {
        for (action, input, trigger) in [
            (
                "AcquireEksCompute",
                acquire(),
                "CREATE TRIGGER fail BEFORE INSERT ON ec2_eks_compute BEGIN SELECT RAISE(FAIL,'group receipt'); END",
            ),
            (
                "AllocateEksWorker",
                allocation(),
                "CREATE TRIGGER fail BEFORE INSERT ON ec2_eks_workers BEGIN SELECT RAISE(FAIL,'worker receipt'); END",
            ),
            (
                "ReleaseEksWorker",
                allocation(),
                "CREATE TRIGGER fail BEFORE UPDATE OF released ON ec2_eks_workers BEGIN SELECT RAISE(FAIL,'worker release'); END",
            ),
            (
                "ReleaseEksCompute",
                json!({"owner":OWNER}),
                "CREATE TRIGGER fail BEFORE UPDATE OF released ON ec2_eks_compute BEGIN SELECT RAISE(FAIL,'group release'); END",
            ),
        ] {
            let before = resources(&store);
            store.lock().unwrap().execute_batch(trigger).unwrap();
            assert!(handle(&store, &ctx, action, &input).is_err(), "{action}");
            assert_eq!(resources(&store), before, "{action}");
            store
                .lock()
                .unwrap()
                .execute_batch("DROP TRIGGER fail")
                .unwrap();
            handle(&store, &ctx, action, &input).unwrap();
        }
    });
}
#[test]
fn release_before_acquisition_is_durable_and_invalid_tags_never_allocate() {
    with_store(|store, ctx, path| {
        handle(
            &store,
            &ctx,
            "ReleaseEksCompute",
            &json!({"owner":"f".repeat(32)}),
        )
        .unwrap();
        handle(&store, &ctx, "AcquireEksCompute", &acquire()).unwrap();
        for tags in [
            json!({}),
            json!([{"Key":"missing-value","PropagateAtLaunch":true}]),
            json!([{"Key":"k","Value":"v","PropagateAtLaunch":"true"}]),
        ] {
            let mut input = allocation();
            input["request"]["tags"] = tags;
            let before = resources(&store);
            assert!(handle(&store, &ctx, "AllocateEksWorker", &input).is_err());
            assert_eq!(resources(&store), before);
            assert_eq!(count(&store, "ec2_eks_workers"), 0);
        }
        drop(store);
        let store = Store::open(path).unwrap();
        let mut late = acquire();
        late["owner"] = json!("f".repeat(32));
        assert!(handle(&store, &ctx, "AcquireEksCompute", &late).is_err());
    });
}

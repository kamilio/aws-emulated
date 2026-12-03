#![cfg(feature = "ec2")]
use aws_mock::{
    Context, Store,
    ec2_catalog::{self as ec2, eks_workers as workers},
};
use rusqlite::{Connection, params};
use serde_json::{Value, json};

fn with_store(test: impl FnOnce(Store, &Context, &std::path::Path)) {
    let directory = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("eks-worker-catalog-{}", uuid::Uuid::new_v4()));
    let path = directory.join("state.sqlite");
    let store = Store::open(&path).unwrap();
    let ctx = Context::from_request(&axum::http::HeaderMap::new(), &"/".parse().unwrap(), "");
    test(store, &ctx, &path);
    std::fs::remove_dir_all(directory).unwrap();
}
fn setup(db: &Connection, ctx: &Context) -> (Value, Value) {
    #[cfg(not(feature = "eks"))]
    assert_eq!(
        db.query_row(
            "SELECT count(*) FROM sqlite_master WHERE name='eks_nodegroups'",
            [],
            |r| r.get::<_, i64>(0)
        )
        .unwrap(),
        0
    );
    #[cfg(not(feature = "autoscaling"))]
    assert_eq!(
        db.query_row(
            "SELECT count(*) FROM sqlite_master WHERE name='autoscaling_groups'",
            [],
            |r| r.get::<_, i64>(0)
        )
        .unwrap(),
        0
    );
    ec2::save(
        db,
        ctx,
        "vpc",
        "vpc-worker",
        &json!({"vpcId":"vpc-worker","cidrBlock":"10.80.0.0/16"}),
    )
    .unwrap();
    for (id, cidr, zone) in [
        ("subnet-a", "10.80.0.0/24", "a"),
        ("subnet-b", "10.80.1.0/24", "b"),
    ] {
        ec2::save(db, ctx, "subnet", id, &json!({"subnetId":id,"vpcId":"vpc-worker","cidrBlock":cidr,"availabilityZone":format!("{}{zone}",ctx.region),"availableIpAddressCount":251})).unwrap();
    }
    ec2::save(
        db,
        ctx,
        "security-group",
        "sg-worker",
        &json!({"groupId":"sg-worker","groupName":"cluster","vpcId":"vpc-worker"}),
    )
    .unwrap();
    let doc = json!({"clusterName":"app","nodegroupName":"workers","diskSize":20,"instanceTypes":["t3.small","t3.medium"],"subnets":["subnet-a","subnet-b"]});
    let mut group = json!({"id":"11111111111111111111111111111111"});
    group["compute"] = workers::provision(
        db,
        ctx,
        &doc,
        &group,
        &json!("sg-worker"),
        "rancher/k3s:test",
    )
    .unwrap();
    group["compute"]["group"] = json!("managed-workers");
    (doc, group)
}
fn allocate(db: &Connection, ctx: &Context, doc: &Value, group: &Value, ordinal: usize) -> Value {
    let mut node = json!({"id":format!("{:032x}",ordinal+1),"ordinal":ordinal});
    workers::allocate(
        db,
        ctx,
        doc,
        group,
        &mut node,
        &json!("sg-worker"),
        &json!([
            {"Key":"application","Value":"local","PropagateAtLaunch":true},
            {"Key":"private","Value":"group-only","PropagateAtLaunch":false}
        ]),
    )
    .unwrap();
    node
}
fn resources(db: &Connection, ctx: &Context) -> Vec<(String, Value)> {
    [
        "image",
        "launch-template",
        "instance",
        "network-interface",
        "volume",
        "subnet",
    ]
    .into_iter()
    .flat_map(|kind| {
        ec2::list(db, ctx, kind)
            .unwrap()
            .into_iter()
            .map(move |v| (kind.to_owned(), v))
    })
    .collect()
}

#[test]
fn resources_need_only_ec2_and_survive_restart() {
    with_store(|store, ctx, path| {
        let (group, nodes, saved) = {
            let mut db = store.lock().unwrap();
            let tx = db.transaction().unwrap();
            let (doc, group) = setup(&tx, ctx);
            let nodes = [
                allocate(&tx, ctx, &doc, &group, 0),
                allocate(&tx, ctx, &doc, &group, 1),
            ];
            for (index, node) in nodes.iter().enumerate() {
                let instance = workers::instance(&tx, ctx, node).unwrap();
                assert_eq!(instance["subnetId"], doc["subnets"][index]);
                assert_eq!(instance["instanceType"], doc["instanceTypes"][index]);
                assert_eq!(instance["imageId"], group["compute"]["image"]);
                assert_eq!(instance["groupSet"][0]["groupId"], "sg-worker");
                assert!(
                    instance["tagSet"]
                        .as_array()
                        .unwrap()
                        .contains(&json!({"key":"application","value":"local"}))
                );
                assert!(
                    !instance["tagSet"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .any(|v| v["key"] == "private")
                );
                let interface = &instance["networkInterfaceSet"][0];
                assert_eq!(interface["attachment"]["instanceId"], node["instanceId"]);
                let volume = ec2::load(
                    &tx,
                    ctx,
                    "volume",
                    instance["blockDeviceMapping"][0]["ebs"]["volumeId"]
                        .as_str()
                        .unwrap(),
                )
                .unwrap();
                assert_eq!(volume["attachmentSet"][0]["instanceId"], node["instanceId"]);
                assert_eq!(
                    ec2::instance_attributes(&tx, ctx, node["instanceId"].as_str().unwrap())
                        .unwrap()["runtime"],
                    "eks"
                );
            }
            let saved = resources(&tx, ctx);
            tx.commit().unwrap();
            (group, nodes, saved)
        };
        drop(store);
        let reopened = Store::open(path).unwrap();
        let mut db = reopened.lock().unwrap();
        assert_eq!(resources(&db, ctx), saved);
        let tx = db.transaction().unwrap();
        for node in &nodes {
            workers::terminate(&tx, ctx, node).unwrap();
            workers::terminate(&tx, ctx, node).unwrap();
            assert_eq!(
                workers::instance(&tx, ctx, node).unwrap()["instanceState"]["name"],
                "terminated"
            );
        }
        workers::delete_group(&tx, ctx, &group).unwrap();
        workers::delete_group(&tx, ctx, &group).unwrap();
        for kind in ["image", "launch-template", "network-interface", "volume"] {
            assert!(ec2::list(&tx, ctx, kind).unwrap().is_empty(), "{kind}");
        }
        for subnet in ec2::list(&tx, ctx, "subnet").unwrap() {
            assert_eq!(subnet["availableIpAddressCount"], 251);
        }
        tx.commit().unwrap();
    });
}

#[test]
fn failed_resource_writes_roll_back_address_and_ownership_changes() {
    with_store(|store, ctx, _| {
        let mut db = store.lock().unwrap();
        let (doc, group) = setup(&db, ctx);
        let before = resources(&db, ctx);
        db.execute_batch("CREATE TRIGGER fail_worker BEFORE INSERT ON ec2_resources WHEN NEW.kind='instance' BEGIN SELECT RAISE(FAIL,'instance checkpoint'); END").unwrap();
        {
            let tx = db.transaction().unwrap();
            let mut node = json!({"id":"worker","ordinal":0});
            assert!(
                workers::allocate(
                    &tx,
                    ctx,
                    &doc,
                    &group,
                    &mut node,
                    &json!("sg-worker"),
                    &json!([])
                )
                .is_err()
            );
            assert!(node.get("instanceId").is_none());
        }
        assert_eq!(resources(&db, ctx), before);
        db.execute_batch("DROP TRIGGER fail_worker").unwrap();
        let node = allocate(&db, ctx, &doc, &group, 0);
        let before = resources(&db, ctx);
        db.execute_batch("CREATE TRIGGER fail_terminate BEFORE UPDATE ON ec2_resources WHEN NEW.kind='instance' AND json_extract(NEW.document,'$.instanceState.name')='terminated' BEGIN SELECT RAISE(FAIL,'termination checkpoint'); END").unwrap();
        {
            let tx = db.transaction().unwrap();
            assert!(workers::terminate(&tx, ctx, &node).is_err());
        }
        assert_eq!(resources(&db, ctx), before);
        db.execute_batch("DROP TRIGGER fail_terminate").unwrap();
        {
            let tx = db.transaction().unwrap();
            workers::terminate(&tx, ctx, &node).unwrap();
            tx.commit().unwrap();
        }
        let before = resources(&db, ctx);
        db.execute_batch("CREATE TRIGGER fail_cleanup BEFORE DELETE ON ec2_resources WHEN OLD.kind='image' BEGIN SELECT RAISE(FAIL,'image cleanup checkpoint'); END").unwrap();
        {
            let tx = db.transaction().unwrap();
            assert!(workers::delete_group(&tx, ctx, &group).is_err());
        }
        assert_eq!(resources(&db, ctx), before);
    });
}

#[test]
fn foreign_workers_and_scopes_cannot_be_adopted_or_removed() {
    with_store(|store, ctx, _| {
        let mut db = store.lock().unwrap();
        let (doc, group) = setup(&db, ctx);
        let node = allocate(&db, ctx, &doc, &group, 0);
        let before = resources(&db, ctx);
        let mut wrong = node.clone();
        wrong["id"] = json!("other");
        assert!(workers::instance(&db, ctx, &wrong).is_err());
        assert!(workers::terminate(&db, ctx, &wrong).is_err());
        for (account, region) in [
            ("111111111111", ctx.region.as_str()),
            (ctx.account.as_str(), "eu-west-1"),
        ] {
            let mut other = ctx.clone();
            other.account = account.into();
            other.region = region.into();
            assert!(workers::instance(&db, &other, &node).is_err());
            assert!(workers::terminate(&db, &other, &node).is_err());
            workers::delete_group(&db, &other, &group).unwrap();
        }
        let mut wrong = group.clone();
        wrong["id"] = json!("other");
        assert!(workers::delete_group(&db, ctx, &wrong).is_err());
        assert_eq!(resources(&db, ctx), before);
        // A foreign volume must also prevent partial removal of the owned ENI.
        let instance = workers::instance(&db, ctx, &node).unwrap();
        let volume = instance["blockDeviceMapping"][0]["ebs"]["volumeId"]
            .as_str()
            .unwrap();
        db.execute("UPDATE ec2_resources SET attributes=json_set(attributes,'$.nodeId','foreign') WHERE account=?1 AND region=?2 AND id=?3",params![ctx.account,ctx.region,volume]).unwrap();
        {
            let tx = db.transaction().unwrap();
            assert!(workers::terminate(&tx, ctx, &node).is_err());
        }
        assert_eq!(resources(&db, ctx), before);
    });
}

#[test]
fn lifecycle_checkpoints_preserve_newer_commands() {
    with_store(|store, ctx, _| {
        let db = store.lock().unwrap();
        let (doc, group) = setup(&db, ctx);
        let node = allocate(&db, ctx, &doc, &group, 0);
        let id = node["instanceId"].as_str().unwrap();
        workers::ready(&db, ctx, &node).unwrap();
        let mut instance = workers::instance(&db, ctx, &node).unwrap();
        assert_eq!(instance["instanceState"]["name"], "running");
        instance["instanceState"] = json!({"code":64,"name":"stopping"});
        ec2::save(&db, ctx, "instance", id, &instance).unwrap();
        workers::ready(&db, ctx, &node).unwrap();
        assert_eq!(
            workers::instance(&db, ctx, &node).unwrap()["instanceState"]["name"],
            "stopping"
        );
        workers::stopped(&db, ctx, &node).unwrap();
        assert_eq!(
            workers::instance(&db, ctx, &node).unwrap()["instanceState"]["name"],
            "stopped"
        );
        // A delayed stop acknowledgement must not erase a later start.
        instance["instanceState"] = json!({"code":0,"name":"pending"});
        ec2::save(&db, ctx, "instance", id, &instance).unwrap();
        workers::stopped(&db, ctx, &node).unwrap();
        assert_eq!(
            workers::instance(&db, ctx, &node).unwrap()["instanceState"]["name"],
            "pending"
        );
        let mut attrs = ec2::instance_attributes(&db, ctx, id).unwrap();
        attrs["restartRequested"] = json!("first");
        ec2::save_instance_attributes(&db, ctx, id, &attrs).unwrap();
        assert!(workers::begin_restart(&db, ctx, &node, "first", "native-start-1").unwrap());
        let mut attrs = ec2::instance_attributes(&db, ctx, id).unwrap();
        assert_eq!(attrs["restartStartedAt"], "native-start-1");
        attrs["restartRequested"] = json!("second");
        attrs.as_object_mut().unwrap().remove("restartStartedAt");
        ec2::save_instance_attributes(&db, ctx, id, &attrs).unwrap();
        assert!(!workers::begin_restart(&db, ctx, &node, "first", "native-start-1").unwrap());
        workers::finish_restart(&db, ctx, &node, "first").unwrap();
        assert_eq!(ec2::instance_attributes(&db, ctx, id).unwrap(), attrs);
        assert!(workers::begin_restart(&db, ctx, &node, "second", "native-start-2").unwrap());
        workers::finish_restart(&db, ctx, &node, "second").unwrap();
        let attrs = ec2::instance_attributes(&db, ctx, id).unwrap();
        assert!(attrs.get("restartRequested").is_none());
        assert!(attrs.get("restartStartedAt").is_none());
    });
}

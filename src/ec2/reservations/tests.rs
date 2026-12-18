use super::*;
use aws_mock::Store;
use std::{path::PathBuf, sync::Arc};

struct Fixture {
    path: PathBuf,
    store: Arc<Store>,
    ctx: Context,
}
impl Fixture {
    fn new() -> Self {
        let path = std::env::current_dir()
            .unwrap()
            .join(".work")
            .join(format!("capacity-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&path).unwrap();
        let store = Arc::new(Store::open(&path.join("state.sqlite")).unwrap());
        Self {
            path,
            store,
            ctx: Context {
                account: "111111111111".into(),
                region: "us-east-1".into(),
                endpoint: String::new(),
                identity: None,
                access_key: String::new(),
            },
        }
    }
    fn call(&self, action: &str, input: Value) -> Result<Value, Error> {
        let mut db = self.store.lock()?;
        let tx = db.transaction()?;
        let result = control(&tx, &self.ctx, action, &input)?;
        tx.commit()?;
        Ok(result)
    }
    fn create(&self, matching: &str, count: &str) -> Value {
        self.call("CreateCapacityReservation", request(matching, count))
            .unwrap()["capacityReservation"]
            .clone()
    }
    fn get(&self, id: &Value) -> Value {
        self.call(
            "DescribeCapacityReservations",
            json!({"CapacityReservationId.1":id}),
        )
        .unwrap()["capacityReservationSet"][0]
            .clone()
    }
    fn admit(&self, mut instance: Value) -> Result<Value, Error> {
        let mut db = self.store.lock()?;
        let tx = db.transaction()?;
        acquire(&tx, &self.ctx, &mut instance, None)?;
        save(
            &tx,
            &self.ctx,
            "instance",
            text(&instance, "instanceId"),
            &instance,
        )?;
        tx.commit()?;
        Ok(instance)
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}
fn request(matching: &str, count: &str) -> Value {
    json!({"InstanceType":"t3.micro","InstancePlatform":"Linux/UNIX","AvailabilityZone":"us-east-1a","InstanceCount":count,"InstanceMatchCriteria":matching})
}
fn instance(id: &str, target: Option<&Value>, preference: &str) -> Value {
    let mut v = json!({"instanceId":id,"instanceType":"t3.micro","instanceState":{"code":0,"name":"pending"},"placement":{"availabilityZone":"us-east-1a","tenancy":"default"},"capacityReservationSpecification":{"capacityReservationPreference":preference}});
    if let Some(target) = target {
        v["capacityReservationSpecification"]["capacityReservationTarget"] =
            json!({"capacityReservationId":target});
    }
    v
}

#[test]
fn lifecycle_tokens_tags_pagination_scope_and_restart() {
    let f = Fixture::new();
    let mut req = request("targeted", "2");
    req["ClientToken"] = json!("token");
    req["TagSpecification.1.ResourceType"] = json!(KIND);
    req["TagSpecification.1.Tag.1.Key"] = json!("Name");
    req["TagSpecification.1.Tag.1.Value"] = json!("original");
    let r =
        f.call("CreateCapacityReservation", req.clone()).unwrap()["capacityReservation"].clone();
    let id = &r["capacityReservationId"];
    let plural = Value::Object(
        req.as_object()
            .unwrap()
            .iter()
            .map(|(k, v)| {
                (
                    k.replace("TagSpecification.", "TagSpecifications."),
                    v.clone(),
                )
            })
            .collect(),
    );
    assert_eq!(
        f.call("CreateCapacityReservation", plural).unwrap()["capacityReservation"]["capacityReservationId"],
        *id
    );
    assert_eq!(r["availabilityZoneId"], "use1-az1");
    assert_eq!(
        r["capacityReservationArn"],
        format!(
            "arn:aws:ec2:us-east-1:111111111111:capacity-reservation/{}",
            id.as_str().unwrap()
        )
    );
    {
        let mut db = f.store.lock().unwrap();
        let tx = db.transaction().unwrap();
        aws_mock::ec2_catalog::change_tags(
            &tx,
            &f.ctx,
            "CreateTags",
            &json!({"ResourceId.1":id,"Tag.1.Key":"Name","Tag.1.Value":"updated"}),
        )
        .unwrap();
        tx.commit().unwrap();
    }
    assert_eq!(
        f.call("CreateCapacityReservation", req.clone()).unwrap()["capacityReservation"]["tagSet"]
            [0]["value"],
        "updated"
    );
    let mut changed = req.clone();
    changed["InstanceCount"] = json!("3");
    assert_eq!(
        f.call("CreateCapacityReservation", changed)
            .unwrap_err()
            .code,
        "IdempotentParameterMismatch"
    );
    f.create("open", "1");
    let page = f
        .call("DescribeCapacityReservations", json!({"MaxResults":"1"}))
        .unwrap();
    assert_eq!(page["capacityReservationSet"].as_array().unwrap().len(), 1);
    let next = json!({"NextToken":page["nextToken"],"MaxResults":"1"});
    assert_eq!(
        f.call("DescribeCapacityReservations", next.clone())
            .unwrap()["capacityReservationSet"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    let mut db = f.store.lock().unwrap();
    let tx = db.transaction().unwrap();
    let mut other = f.ctx.clone();
    other.account = "222222222222".into();
    assert_eq!(
        control(&tx, &other, "DescribeCapacityReservations", &next)
            .unwrap_err()
            .code,
        "InvalidNextToken"
    );
    assert_eq!(
        control(
            &tx,
            &other,
            "CancelCapacityReservation",
            &json!({"CapacityReservationId":id})
        )
        .unwrap_err()
        .code,
        "InvalidCapacityReservationId.NotFound"
    );
    tx.commit().unwrap();
    drop(db);
    f.call(
        "ModifyCapacityReservation",
        json!({"CapacityReservationId":id,"InstanceCount":"4","InstanceMatchCriteria":"open"}),
    )
    .unwrap();
    f.call(
        "CancelCapacityReservation",
        json!({"CapacityReservationId":id}),
    )
    .unwrap();
    assert_eq!(f.get(id)["availableInstanceCount"], 0);
    assert_eq!(f.get(id)["state"], "cancelled");
    assert_eq!(
        f.call("CreateCapacityReservation", req).unwrap()["capacityReservation"]["state"],
        "cancelled"
    );
    let path = f.path.join("state.sqlite");
    let readonly = rusqlite::Connection::open(path).unwrap();
    assert_eq!(
        load(&readonly, &f.ctx, KIND, id.as_str().unwrap()).unwrap()["state"],
        "cancelled"
    );
}

#[test]
fn targeted_open_none_capacity_limits_and_released_ownership() {
    let f = Fixture::new();
    let target = f.create("targeted", "1");
    let id = &target["capacityReservationId"];
    assert!(f.admit(instance("i-free", None, "open")).unwrap()["capacityReservationId"].is_null());
    assert!(f.admit(instance("i-none", None, "none")).unwrap()["capacityReservationId"].is_null());
    assert_eq!(
        f.admit(instance("i-first", Some(id), "capacity-reservations-only"))
            .unwrap()["capacityReservationId"],
        *id
    );
    assert_eq!(f.get(id)["availableInstanceCount"], 0);
    assert_eq!(
        f.admit(instance("i-second", Some(id), "capacity-reservations-only"))
            .unwrap_err()
            .code,
        "ReservationCapacityExceeded"
    );
    assert_eq!(
        f.admit(instance("i-open", None, "capacity-reservations-only"))
            .unwrap_err()
            .code,
        "InsufficientInstanceCapacity"
    );
    {
        let db = f.store.lock().unwrap();
        let mut i = load(&db, &f.ctx, "instance", "i-first").unwrap();
        i["instanceState"]["name"] = json!("stopped");
        save(&db, &f.ctx, "instance", "i-first", &i).unwrap();
    }
    assert_eq!(f.get(id)["availableInstanceCount"], 1);
    let replacement = f
        .admit(instance("i-second", Some(id), "capacity-reservations-only"))
        .unwrap();
    f.call(
        "CancelCapacityReservation",
        json!({"CapacityReservationId":id}),
    )
    .unwrap();
    let db = f.store.lock().unwrap();
    let current = load(&db, &f.ctx, "instance", "i-second").unwrap();
    assert_eq!(current["instanceState"], replacement["instanceState"]);
    assert!(current["capacityReservationId"].is_null());
}

#[test]
fn creating_open_capacity_claims_existing_running_instances_and_rolls_back_on_failure() {
    let f = Fixture::new();
    let mut i = instance("i-existing", None, "open");
    i["instanceState"]["name"] = json!("running");
    f.admit(i).unwrap();
    f.store.lock().unwrap().execute_batch("CREATE TRIGGER reject_capacity BEFORE INSERT ON ec2_resources WHEN NEW.kind='capacity-reservation' BEGIN SELECT RAISE(FAIL,'write failed'); END").unwrap();
    assert!(
        f.call("CreateCapacityReservation", request("open", "1"))
            .is_err()
    );
    {
        let db = f.store.lock().unwrap();
        assert!(
            load(&db, &f.ctx, "instance", "i-existing").unwrap()["capacityReservationId"].is_null()
        );
        db.execute_batch("DROP TRIGGER reject_capacity").unwrap();
    }
    let r = f.create("open", "1");
    assert_eq!(r["availableInstanceCount"], 0);
    assert_eq!(f.store.lock().unwrap().query_row("SELECT json_extract(document,'$.capacityReservationId') FROM ec2_resources WHERE id='i-existing'",[],|r|r.get::<_,String>(0)).unwrap(),r["capacityReservationId"].as_str().unwrap());
    assert_eq!(
        f.call(
            "ModifyCapacityReservation",
            json!({"CapacityReservationId":r["capacityReservationId"],"InstanceCount":"0"})
        )
        .unwrap_err()
        .code,
        "InvalidParameterValue"
    );
}

#[test]
fn batch_and_competing_admissions_never_overallocate_or_leave_partial_claims() {
    let f = Fixture::new();
    let r = f.create("targeted", "1");
    let id = r["capacityReservationId"].clone();
    {
        let mut db = f.store.lock().unwrap();
        let tx = db.transaction().unwrap();
        let mut first = instance("i-batch-one", Some(&id), "capacity-reservations-only");
        acquire(&tx, &f.ctx, &mut first, None).unwrap();
        save(&tx, &f.ctx, "instance", "i-batch-one", &first).unwrap();
        assert!(
            acquire(
                &tx,
                &f.ctx,
                &mut instance("i-batch-two", Some(&id), "capacity-reservations-only"),
                None
            )
            .is_err()
        );
    }
    assert_eq!(f.get(&id)["availableInstanceCount"], 1);
    let results = std::thread::scope(|scope| {
        let workers = (0..2)
            .map(|n| {
                let f = &f;
                let id = &id;
                scope.spawn(move || {
                    f.admit(instance(
                        &format!("i-worker-{n}"),
                        Some(id),
                        "capacity-reservations-only",
                    ))
                })
            })
            .collect::<Vec<_>>();
        workers
            .into_iter()
            .map(|w| w.join().unwrap())
            .collect::<Vec<_>>()
    });
    assert_eq!(results.iter().filter(|r| r.is_ok()).count(), 1);
    assert_eq!(f.get(&id)["availableInstanceCount"], 0);
    assert_eq!(
        list(&*f.store.lock().unwrap(), &f.ctx, "instance")
            .unwrap()
            .len(),
        1
    );
}

#[test]
fn future_activation_commitments_and_expiry_keep_running_instances() {
    let f = Fixture::new();
    let mut req = request("targeted", "16");
    req["StartDate"] = json!((Utc::now() + chrono::Duration::days(6)).to_rfc3339());
    req["CommitmentDuration"] = json!("3600");
    req["DeliveryPreference"] = json!("incremental");
    let r = f.call("CreateCapacityReservation", req).unwrap()["capacityReservation"].clone();
    let id = &r["capacityReservationId"];
    assert_eq!(r["state"], "scheduled");
    assert_eq!(r["availableInstanceCount"], 0);
    assert_eq!(
        f.admit(instance("i-early", Some(id), "capacity-reservations-only"))
            .unwrap_err()
            .code,
        "InsufficientInstanceCapacity"
    );
    {
        let db = f.store.lock().unwrap();
        let mut r = r.clone();
        r["startDate"] = json!((Utc::now() - chrono::Duration::seconds(1)).to_rfc3339());
        save(&db, &f.ctx, KIND, id.as_str().unwrap(), &r).unwrap();
    }
    assert_eq!(f.get(id)["state"], "active");
    f.admit(instance("i-active", Some(id), "capacity-reservations-only"))
        .unwrap();
    assert_eq!(
        f.call(
            "ModifyCapacityReservation",
            json!({"CapacityReservationId":id,"InstanceCount":"15"})
        )
        .unwrap_err()
        .code,
        "InvalidParameterValue"
    );
    {
        let db = f.store.lock().unwrap();
        let mut r = load(&db, &f.ctx, KIND, id.as_str().unwrap()).unwrap();
        r["endDate"] = json!((Utc::now() - chrono::Duration::seconds(1)).to_rfc3339());
        save(&db, &f.ctx, KIND, id.as_str().unwrap(), &r).unwrap();
    }
    assert_eq!(f.get(id)["state"], "expired");
    assert_eq!(f.get(id)["availableInstanceCount"], 0);
    let i = load(&*f.store.lock().unwrap(), &f.ctx, "instance", "i-active").unwrap();
    assert_eq!(i["instanceState"]["name"], "pending");
    assert!(i["capacityReservationId"].is_null());
}

#[test]
fn validation_does_not_create_or_replace_resources() {
    let f = Fixture::new();
    for (key, value) in [
        ("InstanceCount", "0"),
        ("InstancePlatform", "unknown"),
        ("Tenancy", "host"),
        ("InstanceMatchCriteria", "bad"),
        ("AvailabilityZone", "eu-west-1a"),
        ("EbsOptimized", "yes"),
        ("StartDate", "tomorrow"),
        ("DeliveryPreference", "incremental"),
        ("EndDateType", "limited"),
    ] {
        let mut r = request("open", "1");
        r[key] = json!(value);
        assert!(f.call("CreateCapacityReservation", r).is_err(), "{key}");
    }
    assert!(
        list(&*f.store.lock().unwrap(), &f.ctx, KIND)
            .unwrap()
            .is_empty()
    );
    let id = json!("cr-00000000000000001");
    assert_eq!(
        specification(
            &json!({format!("{PREFIX}CapacityReservationTarget.CapacityReservationId"):id})
        )
        .unwrap()["capacityReservationTarget"]["capacityReservationId"],
        id
    );
    for value in ["none", "bad"] {
        assert!(specification(&json!({format!("{PREFIX}CapacityReservationPreference"):value,format!("{PREFIX}CapacityReservationTarget.CapacityReservationId"):id})).is_err());
    }
}

#[test]
fn group_targets_select_only_members_and_control_fallback() {
    let f = Fixture::new();
    let unrelated = f.create("open", "1");
    let member = f.create("targeted", "1");
    let group = (
        "remote".to_owned(),
        vec![
            member["capacityReservationArn"]
                .as_str()
                .unwrap()
                .to_owned(),
        ],
    );
    let mut first = instance("i-group-one", None, "capacity-reservations-only");
    first["capacityReservationSpecification"]["capacityReservationTarget"] = json!({"capacityReservationResourceGroupArn":"arn:aws:resource-groups:us-east-1:111111111111:group/pool"});
    {
        let mut db = f.store.lock().unwrap();
        let tx = db.transaction().unwrap();
        acquire(&tx, &f.ctx, &mut first, Some(&group)).unwrap();
        assert_eq!(
            first["capacityReservationId"],
            member["capacityReservationId"]
        );
        save(&tx, &f.ctx, "instance", "i-group-one", &first).unwrap();
        tx.commit().unwrap();
    }
    let mut second = first.clone();
    second["instanceId"] = json!("i-group-two");
    {
        let mut db = f.store.lock().unwrap();
        let tx = db.transaction().unwrap();
        assert_eq!(
            acquire(&tx, &f.ctx, &mut second, Some(&group))
                .unwrap_err()
                .code,
            "InsufficientInstanceCapacity"
        );
        second["capacityReservationSpecification"]["capacityReservationPreference"] = json!("open");
        acquire(&tx, &f.ctx, &mut second, Some(&group)).unwrap();
        assert!(second["capacityReservationId"].is_null());
    }
    assert_eq!(
        f.get(&unrelated["capacityReservationId"])["availableInstanceCount"],
        1
    );
    let prefix = "CapacityReservationSpecification.CapacityReservationTarget.";
    assert!(specification(&json!({format!("{prefix}CapacityReservationResourceGroupArn"):"arn:aws:resource-groups:us-east-1:111111111111:group/pool",format!("{prefix}CapacityReservationId"):member["capacityReservationId"]})).is_err());
    assert!(specification(&json!({format!("{prefix}CapacityReservationId"):member["capacityReservationId"],"CapacityReservationSpecification.CapacityReservationPreference":"open"})).is_ok());
}

#[cfg(feature = "resourcegroups")]
#[tokio::test]
async fn local_group_admission_reads_current_members_inside_the_transaction() {
    let f = Fixture::new();
    let reservation = f.create("targeted", "1");
    let group=aws_mock::resourcegroups::handle(&f.store,&f.ctx,"CreateGroup",&json!({"Name":"pool","Configuration":[{"Type":"AWS::EC2::CapacityReservationPool"},{"Type":"AWS::ResourceGroups::Generic","Parameters":[{"Name":"allowed-resource-types","Values":["AWS::EC2::CapacityReservation"]}]}]}),None).await.unwrap()["Group"]["GroupArn"].clone();
    aws_mock::resourcegroups::handle(
        &f.store,
        &f.ctx,
        "GroupResources",
        &json!({"Group":group,"ResourceArns":[reservation["capacityReservationArn"]]}),
        None,
    )
    .await
    .unwrap();
    let mut i = instance("i-local", None, "capacity-reservations-only");
    i["capacityReservationSpecification"]["capacityReservationTarget"] =
        json!({"capacityReservationResourceGroupArn":group});
    let cached = ("local".to_owned(), Vec::new());
    {
        let mut db = f.store.lock().unwrap();
        let tx = db.transaction().unwrap();
        acquire(&tx, &f.ctx, &mut i, Some(&cached)).unwrap();
        assert_eq!(
            i["capacityReservationId"],
            reservation["capacityReservationId"]
        );
        // Do not save this instance: the transaction must not consume capacity by itself.
    }
    aws_mock::resourcegroups::handle(
        &f.store,
        &f.ctx,
        "UngroupResources",
        &json!({"Group":group,"ResourceArns":[reservation["capacityReservationArn"]]}),
        None,
    )
    .await
    .unwrap();
    let stale = (
        "local".to_owned(),
        vec![
            reservation["capacityReservationArn"]
                .as_str()
                .unwrap()
                .to_owned(),
        ],
    );
    let mut db = f.store.lock().unwrap();
    let tx = db.transaction().unwrap();
    assert_eq!(
        acquire(&tx, &f.ctx, &mut i, Some(&stale)).unwrap_err().code,
        "InsufficientInstanceCapacity"
    );
}

#[test]
fn splitting_and_moving_use_available_capacity_before_running_open_instances() {
    for action in [
        "CreateCapacityReservationBySplitting",
        "MoveCapacityReservationInstances",
    ] {
        let f = Fixture::new();
        let source = f.create("open", "6");
        let source_id = &source["capacityReservationId"];
        for id in ["i-open-one", "i-open-two", "i-open-three", "i-targeted"] {
            let mut i = instance(id, (id == "i-targeted").then_some(source_id), "open");
            i["instanceState"] = json!({"code":16,"name":"running"});
            assert_eq!(f.admit(i).unwrap()["capacityReservationId"], *source_id);
        }
        let destination = f.create("open", "1");
        let destination_id = &destination["capacityReservationId"];
        let before = list(&*f.store.lock().unwrap(), &f.ctx, "instance").unwrap();
        let mut input = json!({"SourceCapacityReservationId":source_id,"InstanceCount":"1"});
        if action == "MoveCapacityReservationInstances" {
            input["DestinationCapacityReservationId"] = destination_id.clone();
        }
        let first = f.call(action, input.clone()).unwrap();
        assert_eq!(first["instanceCount"], 1);
        assert_eq!(f.get(source_id)["totalInstanceCount"], 5);
        assert_eq!(f.get(source_id)["availableInstanceCount"], 1);
        assert_eq!(
            list(&*f.store.lock().unwrap(), &f.ctx, "instance").unwrap(),
            before
        );

        input["InstanceCount"] = json!("2");
        let result = f.call(action, input).unwrap();
        let moved_to = &result["destinationCapacityReservation"]["capacityReservationId"];
        assert!(moved_to.is_string());
        assert_eq!(result["instanceCount"], 2);
        assert_eq!(f.get(source_id)["totalInstanceCount"], 3);
        assert_eq!(f.get(source_id)["availableInstanceCount"], 0);
        let destination = f.get(moved_to);
        assert_eq!(
            destination["availableInstanceCount"].as_u64().unwrap(),
            destination["totalInstanceCount"].as_u64().unwrap() - 1
        );
        let after = list(&*f.store.lock().unwrap(), &f.ctx, "instance").unwrap();
        // Any one of the three eligible instances may be selected at random.
        assert_eq!(
            after
                .iter()
                .filter(|i| i["capacityReservationId"] == *moved_to)
                .count(),
            1
        );
        for original in &before {
            let current = after
                .iter()
                .find(|i| i["instanceId"] == original["instanceId"])
                .unwrap();
            let mut expected = original.clone();
            if original["instanceId"] == "i-targeted" {
                assert_eq!(current["capacityReservationId"], *source_id);
            } else {
                assert!(
                    current["capacityReservationId"] == *source_id
                        || current["capacityReservationId"] == *moved_to
                );
                expected["capacityReservationId"] = current["capacityReservationId"].clone();
            }
            assert_eq!(*current, expected);
        }
    }
}

#[test]
fn insufficient_eligible_used_capacity_leaves_reservations_and_instances_unchanged() {
    for action in [
        "CreateCapacityReservationBySplitting",
        "MoveCapacityReservationInstances",
    ] {
        let f = Fixture::new();
        let source = f.create("open", "4");
        let source_id = &source["capacityReservationId"];
        for (id, target, running) in [
            ("i-running-open", None, true),
            ("i-running-targeted", Some(source_id), true),
            ("i-pending-open", None, false),
        ] {
            let mut i = instance(id, target, "open");
            if running {
                i["instanceState"] = json!({"code":16,"name":"running"});
            }
            f.admit(i).unwrap();
        }
        let destination = f.create("open", "1");
        assert_eq!(f.get(source_id)["availableInstanceCount"], 1);
        let before_reservations = list(&*f.store.lock().unwrap(), &f.ctx, KIND).unwrap();
        let before_instances = list(&*f.store.lock().unwrap(), &f.ctx, "instance").unwrap();
        let mut input = json!({"SourceCapacityReservationId":source_id,"InstanceCount":"3"});
        if action == "MoveCapacityReservationInstances" {
            input["DestinationCapacityReservationId"] =
                destination["capacityReservationId"].clone();
        }
        assert!(f.call(action, input).is_err());
        assert_eq!(
            list(&*f.store.lock().unwrap(), &f.ctx, KIND).unwrap(),
            before_reservations
        );
        assert_eq!(
            list(&*f.store.lock().unwrap(), &f.ctx, "instance").unwrap(),
            before_instances
        );
    }
}

#[test]
fn moving_all_used_capacity_cancels_source_without_stopping_instances() {
    let f = Fixture::new();
    let source = f.create("open", "2");
    let source_id = &source["capacityReservationId"];
    for id in ["i-running-one", "i-running-two"] {
        let mut i = instance(id, None, "open");
        i["instanceState"] = json!({"code":16,"name":"running"});
        f.admit(i).unwrap();
    }
    let destination = f.create("open", "1");
    let destination_id = &destination["capacityReservationId"];
    f.call(
        "MoveCapacityReservationInstances",
        json!({
            "SourceCapacityReservationId":source_id,
            "DestinationCapacityReservationId":destination_id,
            "InstanceCount":"2"
        }),
    )
    .unwrap();
    assert_eq!(f.get(source_id)["state"], "cancelled");
    assert_eq!(f.get(source_id)["availableInstanceCount"], 0);
    assert_eq!(f.get(destination_id)["totalInstanceCount"], 3);
    assert_eq!(f.get(destination_id)["availableInstanceCount"], 1);
    for i in list(&*f.store.lock().unwrap(), &f.ctx, "instance").unwrap() {
        assert_eq!(i["capacityReservationId"], *destination_id);
        assert_eq!(i["instanceState"], json!({"code":16,"name":"running"}));
    }
}

#[test]
fn usage_reports_the_account_and_used_capacity() {
    let f = Fixture::new();
    let reservation = f.create("open", "4");
    let id = &reservation["capacityReservationId"];
    for (instance_id, target) in [("i-open", None), ("i-targeted", Some(id))] {
        let mut i = instance(instance_id, target, "open");
        i["instanceState"] = json!({"code":16,"name":"running"});
        f.admit(i).unwrap();
    }
    let mut unreserved = instance("i-unreserved", None, "none");
    unreserved["instanceState"] = json!({"code":16,"name":"running"});
    f.admit(unreserved).unwrap();
    let usage = f
        .call(
            "GetCapacityReservationUsage",
            json!({"CapacityReservationId":id}),
        )
        .unwrap();
    assert_eq!(usage["capacityReservationId"], *id);
    assert_eq!(usage["totalInstanceCount"], 4);
    assert_eq!(usage["availableInstanceCount"], 2);
    assert_eq!(
        usage["instanceUsageSet"],
        json!([{"accountId":f.ctx.account,"usedInstanceCount":2}])
    );
}

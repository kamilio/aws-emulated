use super::*;
use aws_mock::Store;
use std::path::PathBuf;

struct Fixture {
    root: PathBuf,
    store: Store,
    ctx: Context,
}
impl Fixture {
    fn new() -> Self {
        let root = std::env::current_dir()
            .unwrap()
            .join(".work")
            .join(format!("fleet-{}", uuid::Uuid::new_v4()));
        let store = Store::open(&root.join("state.sqlite")).unwrap();
        Self {
            root,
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
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

#[test]
fn plans_pin_templates_merge_tags_and_replace_subnet_placement() {
    let f = Fixture::new();
    let db = f.store.lock().unwrap();
    let template = json!({"launchTemplateId":"lt-example","launchTemplateName":"example","defaultVersionNumber":1,"latestVersionNumber":2});
    save(&db, &f.ctx, "launch-template", "lt-example", &template).unwrap();
    let data = json!({"ImageId":"ami-example","InstanceType":"t3.micro","Placement.AvailabilityZone":"us-east-1a",
        "NetworkInterface.1.DeviceIndex":"0","NetworkInterface.1.SubnetId":"subnet-original",
        "TagSpecification.1.ResourceType":"instance","TagSpecification.1.Tag.1.Key":"Name","TagSpecification.1.Tag.1.Value":"template",
        "TagSpecification.1.Tag.2.Key":"keep","TagSpecification.1.Tag.2.Value":"unchanged"});
    db.execute("UPDATE ec2_resources SET attributes=?1 WHERE kind='launch-template'",[json!({"versions":{"1":{"data":data},"2":{"data":{"ImageId":"ami-latest","InstanceType":"t3.small"}}}}).to_string()]).unwrap();
    let input = normalized(
        &json!({"LaunchTemplateConfigs.1.LaunchTemplateSpecification.LaunchTemplateName":"example",
        "LaunchTemplateConfigs.1.Overrides.1.SubnetId":"subnet-new","TargetCapacitySpecification.TotalTargetCapacity":"3",
        "TagSpecifications.1.ResourceType":"instance","TagSpecifications.1.Tag.1.Key":"Name","TagSpecifications.1.Tag.1.Value":"fleet"}),
    );
    let result = plans(&db, &f.ctx, &input).unwrap();
    assert_eq!(result.len(), 1);
    assert_eq!(result[0]["template"]["version"], "1");
    assert_eq!(result[0]["request"]["ImageId"], "ami-example");
    assert_eq!(
        result[0]["request"]["NetworkInterface.1.SubnetId"],
        "subnet-new"
    );
    assert!(result[0]["request"]["Placement.AvailabilityZone"].is_null());
    assert_eq!(
        tags(&result[0]["request"], "instance").unwrap(),
        json!([{"key":"Name","value":"fleet"},{"key":"keep","value":"unchanged"}])
    );
    let mut explicit = input.clone();
    explicit["LaunchTemplateConfig.1.Overrides.1.AvailabilityZone"] = json!("us-east-1b");
    assert_eq!(
        plans(&db, &f.ctx, &explicit).unwrap()[0]["request"]["Placement.AvailabilityZone"],
        "us-east-1b"
    );
    explicit["LaunchTemplateConfig.1.LaunchTemplateSpecification.Version"] = json!("$Latest");
    assert_eq!(
        plans(&db, &f.ctx, &explicit).unwrap()[0]["request"]["ImageId"],
        "ami-latest"
    );
    explicit["LaunchTemplateConfig.1.Overrides.1.WeightedCapacity"] = json!("2");
    assert_eq!(
        plans(&db, &f.ctx, &explicit).unwrap_err().code,
        "NotImplemented"
    );
    let mut other = f.ctx.clone();
    other.account = "222222222222".into();
    assert_eq!(
        plans(&db, &other, &input).unwrap_err().code,
        "InvalidLaunchTemplateName.NotFoundException"
    );
}

#[test]
fn fleet_pages_filters_and_tokens_are_scoped() {
    let f = Fixture::new();
    let db = f.store.lock().unwrap();
    for (id, state) in [
        ("fleet-a", "active"),
        ("fleet-b", "failed"),
        ("fleet-c", "active"),
    ] {
        save(
            &db,
            &f.ctx,
            "fleet",
            id,
            &json!({"fleetId":id,"fleetState":state,"tagSet":[{"key":"Name","value":"app"}]}),
        )
        .unwrap();
    }
    let first = describe(
        &db,
        &f.ctx,
        &json!({"MaxResults":"1","Filter.1.Name":"fleet-state","Filter.1.Value.1":"active"}),
    )
    .unwrap();
    assert_eq!(first["fleetSet"][0]["fleetId"], "fleet-a");
    let query = json!({"MaxResults":"1","NextToken":first["nextToken"],"Filter.1.Name":"fleet-state","Filter.1.Value.1":"active"});
    let second = describe(&db, &f.ctx, &query).unwrap();
    assert_eq!(second["fleetSet"][0]["fleetId"], "fleet-c");
    assert!(second["nextToken"].is_null());
    assert_eq!(
        describe(&db, &f.ctx, &query).unwrap(),
        second,
        "Tokens are retryable"
    );
    let mut other = f.ctx.clone();
    other.region = "eu-west-1".into();
    assert_eq!(
        describe(&db, &other, &query).unwrap_err().code,
        "InvalidNextToken"
    );
    assert_eq!(
        describe(&db, &other, &json!({"FleetId.1":"fleet-a"}))
            .unwrap_err()
            .code,
        "InvalidFleetId.NotFound"
    );
    assert_eq!(
        describe(
            &db,
            &f.ctx,
            &json!({"Filter.1.Name":"tag:Name","Filter.1.Value.1":"app"})
        )
        .unwrap()["fleetSet"]
            .as_array()
            .unwrap()
            .len(),
        3
    );
    let mut changed = query;
    changed["Filter.1.Value.1"] = json!("failed");
    assert_eq!(
        describe(&db, &f.ctx, &changed).unwrap_err().code,
        "InvalidNextToken"
    );
}

#[test]
fn signing_fields_do_not_change_fleet_request_identity() {
    assert_eq!(
        normalized(
            &json!({"Action":"CreateFleet","Version":"2016-11-15","X-Amz-Date":"today","Signature":"one","ClientToken":"same","LaunchTemplateConfigs.1.Overrides.1.SubnetId":"subnet-a","TagSpecifications.1.ResourceType":"fleet"})
        ),
        normalized(
            &json!({"ClientToken":"same","LaunchTemplateConfig.1.Overrides.1.SubnetId":"subnet-a","TagSpecification.1.ResourceType":"fleet","Timestamp":"tomorrow","Signature":"two"})
        )
    );
}

#[test]
fn unchanged_fleet_updates_do_not_resize_or_relaunch() {
    let f = Fixture::new();
    let db = f.store.lock().unwrap();
    let input = json!({"FleetId":"fleet-test","LaunchTemplateConfig.1.LaunchTemplateSpecification.LaunchTemplateId":"lt-one","LaunchTemplateConfig.1.LaunchTemplateSpecification.Version":"1","TargetCapacitySpecification.TotalTargetCapacity":"2"});
    save(
        &db,
        &f.ctx,
        "fleet",
        "fleet-test",
        &json!({"fleetId":"fleet-test","fleetState":"active"}),
    )
    .unwrap();
    db.execute(
        "UPDATE ec2_resources SET attributes=?1 WHERE kind='fleet'",
        [json!({"phase":"complete","count":2,"request":input}).to_string()],
    )
    .unwrap();
    assert_eq!(modify(&db, &f.ctx, &input).unwrap(), json!({"return":true}));
    let mut changed = input.clone();
    changed["TargetCapacitySpecification.TotalTargetCapacity"] = json!("3");
    assert_eq!(
        modify(&db, &f.ctx, &changed).unwrap_err().code,
        "NotImplemented"
    );
    changed = input.clone();
    changed["LaunchTemplateConfig.1.LaunchTemplateSpecification.Version"] = json!("2");
    assert_eq!(
        modify(&db, &f.ctx, &changed).unwrap_err().code,
        "NotImplemented"
    );
    changed = input;
    changed["Context"] = json!("different");
    assert_eq!(
        modify(&db, &f.ctx, &changed).unwrap_err().code,
        "NotImplemented"
    );
    assert_eq!(list(&db, &f.ctx, "instance").unwrap().len(), 0);
}

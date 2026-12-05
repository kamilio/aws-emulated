use super::*;

fn setup(server: &Server, name: &str, retain: bool) -> Value {
    let subnets = server.api("describe-subnets", json!({}))["Subnets"]
        .as_array()
        .unwrap()
        .clone();
    let subnet = subnets
        .iter()
        .find(|s| s["AvailabilityZone"] == "us-east-1a")
        .unwrap();
    let group = server.api(
        "create-security-group",
        json!({"GroupName":name,"Description":"fleet workload","VpcId":subnet["VpcId"]}),
    )["GroupId"]
        .clone();
    server.api("authorize-security-group-ingress",json!({"GroupId":group,"IpPermissions":[{"IpProtocol":"tcp","FromPort":8080,"ToPort":8080,"IpRanges":[{"CidrIp":"127.0.0.0/8"}]}]}));
    let template = server.api("create-launch-template", json!({"LaunchTemplateName":name,"LaunchTemplateData":{
        "ImageId":"ami-00000000000000001","InstanceType":"t3.micro","Placement":{"AvailabilityZone":"us-east-1a"},
        "UserData":base64::engine::general_purpose::STANDARD.encode(user_data()),
        "DisableApiTermination":retain,"MetadataOptions":{"HttpTokens":"required"},
        "NetworkInterfaces":[{"DeviceIndex":0,"SubnetId":subnet["SubnetId"],"Groups":[group],"AssociatePublicIpAddress":true,"DeleteOnTermination":!retain}],
        "BlockDeviceMappings":[{"DeviceName":"/dev/sda1","Ebs":{"VolumeType":"gp3","VolumeSize":8,"DeleteOnTermination":!retain}}],
        "TagSpecifications":[{"ResourceType":"instance","Tags":[{"Key":"source","Value":"template"},{"Key":"keep","Value":"template"}]}]
    }}))["LaunchTemplate"]["LaunchTemplateId"].clone();
    json!({"template":template,"subnets":subnets,"group":group})
}
fn request(template: &Value, token: &str, count: u64) -> Value {
    json!({"Type":"instant","ClientToken":token,"LaunchTemplateConfigs":[{"LaunchTemplateSpecification":{"LaunchTemplateId":template,"Version":"$Default"}}],
        "TargetCapacitySpecification":{"TotalTargetCapacity":count,"DefaultTargetCapacityType":"on-demand"}})
}
fn ids(result: &Value) -> Vec<Value> {
    result["Instances"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|g| g["InstanceIds"].as_array().unwrap().clone())
        .collect()
}
fn all_instances(server: &Server) -> Vec<Value> {
    server.api("describe-instances", json!({}))["Reservations"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|r| r["Instances"].as_array().unwrap().clone())
        .collect()
}
fn fleet(server: &Server, id: &Value) -> Value {
    server.api("describe-fleets", json!({"FleetIds":[id]}))["Fleets"][0].clone()
}
fn wait_cleanup(server: &Server) {
    let until = Instant::now() + Duration::from_secs(30);
    loop {
        if all_instances(server)
            .iter()
            .all(|i| i["State"]["Name"] == "terminated")
        {
            break;
        }
        assert!(Instant::now() < until, "Fleet cleanup did not recover");
        std::thread::sleep(Duration::from_millis(100));
    }
    assert_eq!(
        server.api("describe-volumes", json!({}))["Volumes"],
        json!([])
    );
    assert_eq!(
        fs::read_dir(server.root.join("state.ec2")).unwrap().count(),
        0
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "Requires AWS CLI, QEMU and the Debian cloud image"]
async fn native_fleet_grouping_overrides_tags_replay_spot_and_restart() {
    let mut server = Server::new();
    let setup = setup(&server, "fleet-success", false);
    let mut input = request(&setup["template"], "fleet-success", 3);
    let subnet_a = setup["subnets"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["AvailabilityZone"] == "us-east-1a")
        .unwrap();
    let subnet_b = setup["subnets"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["AvailabilityZone"] == "us-east-1b")
        .unwrap();
    input["LaunchTemplateConfigs"][0]["Overrides"] =
        json!([{"SubnetId":subnet_a["SubnetId"]},{"SubnetId":subnet_b["SubnetId"]}]);
    input["TagSpecifications"] = json!([{"ResourceType":"instance","Tags":[{"Key":"source","Value":"fleet"}]},{"ResourceType":"fleet","Tags":[{"Key":"Name","Value":"native-fleet"}]}]);
    let result = server.api("create-fleet", input.clone());
    let fleet_id = &result["FleetId"];
    let members = ids(&result);
    assert_eq!(members.len(), 3);
    assert_eq!(result["Instances"].as_array().unwrap().len(), 2);
    assert_eq!(
        result["Instances"][0]["InstanceIds"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    assert_eq!(
        result["Instances"][1]["LaunchTemplateAndOverrides"]["Overrides"]["AvailabilityZone"],
        "us-east-1b"
    );
    let mut contents = Vec::new();
    for id in &members {
        let instance = server.instance(id);
        assert_eq!(instance["MetadataOptions"]["HttpTokens"], "required");
        for (key, value) in [("source", "fleet"), ("keep", "template")] {
            assert!(
                instance["Tags"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|t| t["Key"] == key && t["Value"] == value)
            );
        }
        let volume = server.api(
            "describe-volumes",
            json!({"VolumeIds":[instance["BlockDeviceMappings"][0]["Ebs"]["VolumeId"]]}),
        )["Volumes"][0]
            .clone();
        assert_eq!(volume["VolumeType"], "gp3");
        contents.push(application(&server, &instance).await);
    }
    assert_eq!(server.api("create-fleet", input.clone()), result);
    assert_eq!(fleet(&server, fleet_id)["FleetState"], "active");
    assert_eq!(fleet(&server, fleet_id)["FulfilledCapacity"], 3.0);
    let mut mismatch = input.clone();
    mismatch["TargetCapacitySpecification"]["TotalTargetCapacity"] = json!(4);
    server.error("create-fleet", mismatch, "IdempotentParameterMismatch");
    server.stop();
    server.start(false);
    assert_eq!(server.api("create-fleet", input), result);
    for (id, content) in members.iter().zip(&contents) {
        assert_eq!(application(&server, &server.instance(id)).await, *content);
    }
    server.api(
        "delete-fleets",
        json!({"FleetIds":[fleet_id],"TerminateInstances":true}),
    );
    assert_eq!(fleet(&server, fleet_id)["FleetState"], "deleted");
    wait_cleanup(&server);
    let mut spot = request(&setup["template"], "spot-fleet", 1);
    spot["TargetCapacitySpecification"]["DefaultTargetCapacityType"] = json!("spot");
    let result = server.api("create-fleet", spot);
    let spot_id = &ids(&result)[0];
    let instance = server.instance(spot_id);
    assert_eq!(instance["InstanceLifecycle"], "spot");
    assert_eq!(result["Instances"][0]["Lifecycle"], "spot");
    assert!(
        application(&server, &instance)
            .await
            .starts_with("Terraform launched")
    );
    server.api(
        "delete-fleets",
        json!({"FleetIds":[result["FleetId"]],"TerminateInstances":false}),
    );
    assert_eq!(server.instance(spot_id)["State"]["Name"], "running");
    server.api(
        "terminate-instances",
        json!({"InstanceIds":[spot_id],"Force":true}),
    );
    wait_cleanup(&server);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "Requires AWS CLI, QEMU and the Debian cloud image"]
async fn native_fleet_rollback_continues_after_failure_and_recovers_without_booting_guests() {
    let mut server = Server::new();
    let setup = setup(&server, "fleet-rollback", true);
    let reservation=server.api("create-capacity-reservation",json!({"InstanceType":"t3.micro","InstancePlatform":"Linux/UNIX","AvailabilityZone":"us-east-1a","InstanceCount":2,"InstanceMatchCriteria":"targeted"}))["CapacityReservation"]["CapacityReservationId"].clone();
    server.api("create-launch-template-version",json!({"LaunchTemplateId":setup["template"],"SourceVersion":"1","LaunchTemplateData":{"CapacityReservationSpecification":{"CapacityReservationTarget":{"CapacityReservationId":reservation}}}}));
    let mut input = request(&setup["template"], "fleet-rollback", 3);
    input["LaunchTemplateConfigs"][0]["LaunchTemplateSpecification"]["Version"] = json!("2");
    server.database().execute_batch("CREATE TRIGGER fail_first_fleet_cleanup BEFORE UPDATE ON ec2_resources WHEN NEW.kind='instance' AND json_extract(NEW.attributes,'$.fleetIndex')=0 AND json_extract(NEW.document,'$.instanceState.name')='terminated' BEGIN SELECT RAISE(ABORT,'cleanup checkpoint'); END").unwrap();
    let output = server.command("create-fleet", input.clone());
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success());
    assert!(
        error.contains("ReservationCapacityExceeded")
            && error.contains("CreateFleet rollback incomplete"),
        "{error}"
    );
    let members = all_instances(&server);
    assert_eq!(members.len(), 2);
    assert_eq!(
        members
            .iter()
            .filter(|i| i["State"]["Name"] == "terminated")
            .count(),
        1,
        "Cleanup must continue after the first member fails"
    );
    assert_eq!(
        members
            .iter()
            .filter(|i| i["State"]["Name"] == "shutting-down")
            .count(),
        1
    );
    server.stop();
    server.start(false);
    assert!(
        !all_instances(&server)
            .iter()
            .any(|i| i["State"]["Name"] == "running")
    );
    server
        .database()
        .execute_batch("DROP TRIGGER fail_first_fleet_cleanup")
        .unwrap();
    wait_cleanup(&server);
    assert_eq!(server.capacity(&reservation)["AvailableInstanceCount"], 2);
    assert_eq!(
        server.api("describe-network-interfaces", json!({}))["NetworkInterfaces"],
        json!([])
    );
    server.error("create-fleet", input.clone(), "ReservationCapacityExceeded");
    let failed = server.api("describe-fleets", json!({}))["Fleets"][0]["FleetId"].clone();
    server.api(
        "delete-fleets",
        json!({"FleetIds":[failed],"TerminateInstances":false}),
    );
    assert_eq!(fleet(&server, &failed)["FleetState"], "deleted");
    server.error("create-fleet", input, "ReservationCapacityExceeded");
    assert_eq!(
        all_instances(&server).len(),
        2,
        "Failed token replay must not launch more guests"
    );
    server.stop();
    server.start(true);
    let mut failed_start = request(&setup["template"], "fleet-native-start-failure", 1);
    failed_start["LaunchTemplateConfigs"][0]["LaunchTemplateSpecification"]["Version"] = json!("2");
    server.error("create-fleet", failed_start.clone(), "InternalError");
    wait_cleanup(&server);
    assert_eq!(
        all_instances(&server).len(),
        3,
        "The failed native start retains fleet ownership for cleanup"
    );
    assert_eq!(server.capacity(&reservation)["AvailableInstanceCount"], 2);
    server.stop();
    server.start(false);
    server.error("create-fleet", failed_start, "InternalError");
    assert_eq!(all_instances(&server).len(), 3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "Requires AWS CLI, QEMU and the Debian cloud image"]
async fn native_fleet_rollback_preserves_caller_interface_and_recovers_receipt_checkpoint() {
    let mut server = Server::new();
    let setup = setup(&server, "fleet-owned-interface", true);
    let subnet = setup["subnets"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["AvailabilityZone"] == "us-east-1a")
        .unwrap();
    let interface = server.api(
        "create-network-interface",
        json!({"SubnetId":subnet["SubnetId"],"Groups":[setup["group"]]}),
    )["NetworkInterface"]["NetworkInterfaceId"]
        .clone();
    server.api("create-launch-template-version",json!({"LaunchTemplateId":setup["template"],"SourceVersion":"1","LaunchTemplateData":{"NetworkInterfaces":[{"DeviceIndex":0,"NetworkInterfaceId":interface,"DeleteOnTermination":true}]}}));
    let mut input = request(&setup["template"], "caller-interface", 2);
    input["LaunchTemplateConfigs"][0]["LaunchTemplateSpecification"]["Version"] = json!("2");
    server.error("create-fleet", input, "InvalidNetworkInterface.InUse");
    wait_cleanup(&server);
    let interface_read = server.api(
        "describe-network-interfaces",
        json!({"NetworkInterfaceIds":[interface]}),
    )["NetworkInterfaces"][0]
        .clone();
    assert_eq!(interface_read["Status"], "available");
    assert!(interface_read["Attachment"].is_null());
    server.api(
        "delete-network-interface",
        json!({"NetworkInterfaceId":interface}),
    );
    // Lose the final fleet receipt after both native launches succeeded. Recovery
    // must find those exact instances, even after the source template is deleted.
    server.database().execute_batch("CREATE TRIGGER fail_fleet_receipt BEFORE UPDATE ON ec2_resources WHEN NEW.kind='fleet' AND json_extract(NEW.attributes,'$.phase')='complete' BEGIN SELECT RAISE(ABORT,'fleet receipt checkpoint'); END").unwrap();
    let input = request(&setup["template"], "fleet-receipt", 2);
    server.error("create-fleet", input.clone(), "InternalError");
    let live = all_instances(&server)
        .into_iter()
        .filter(|i| i["State"]["Name"] == "running")
        .collect::<Vec<_>>();
    assert_eq!(live.len(), 2);
    let mut contents = Vec::new();
    for i in &live {
        contents.push(application(&server, i).await);
    }
    server.api(
        "delete-launch-template",
        json!({"LaunchTemplateId":setup["template"]}),
    );
    server.stop();
    server
        .database()
        .execute_batch("DROP TRIGGER fail_fleet_receipt")
        .unwrap();
    server.start(false);
    let result = server.api("create-fleet", input);
    let members = ids(&result);
    for (i, content) in live.iter().zip(contents) {
        assert!(members.contains(&i["InstanceId"]));
        assert_eq!(
            application(&server, &server.instance(&i["InstanceId"])).await,
            content
        );
        server.api(
            "modify-instance-attribute",
            json!({"InstanceId":i["InstanceId"],"DisableApiTermination":{"Value":false}}),
        );
    }
    server.api(
        "delete-fleets",
        json!({"FleetIds":[result["FleetId"]],"TerminateInstances":true}),
    );
    // Successful fleet deletion honors the template's retained-volume setting.
    let volumes = server.api("describe-volumes", json!({}))["Volumes"]
        .as_array()
        .unwrap()
        .clone();
    assert_eq!(volumes.len(), 2);
    for v in volumes {
        server.api("delete-volume", json!({"VolumeId":v["VolumeId"]}));
    }
}

async fn terraform_fleet(version: &str) {
    let mut server = Server::new();
    let work = server.root.join("tf");
    fs::create_dir_all(&work).unwrap();
    fs::write(
        work.join("main.tf"),
        fs::read_to_string("tests/terraform/ec2-fleet/main.tf")
            .unwrap()
            .replace("= 6.74.0", &format!("= {version}")),
    )
    .unwrap();
    fs::copy(
        "tests/terraform/ec2-fleet/user-data.sh",
        work.join("user-data.sh"),
    )
    .unwrap();
    fs::copy(
        format!("tests/terraform/provider-compatibility/{version}.lock.hcl"),
        work.join(".terraform.lock.hcl"),
    )
    .unwrap();
    let mut vars = vec![format!("-var=endpoint={}", server.endpoint)];
    terraform(&work, &["init", "-input=false", "-lockfile=readonly"], &[]);
    terraform(&work, &["apply", "-input=false", "-auto-approve"], &vars);
    terraform(
        &work,
        &["plan", "-input=false", "-detailed-exitcode"],
        &vars,
    );
    let result = server.api("describe-fleets", json!({}));
    let fleet_id = &result["Fleets"][0]["FleetId"];
    let members = all_instances(&server);
    assert_eq!(members.len(), 2);
    let mut contents = Vec::new();
    for member in &members {
        assert!(member["CapacityReservationId"].is_string());
        contents.push(application(&server, member).await);
    }
    let removed = Command::new(std::env::current_dir().unwrap().join(".tools/terraform"))
        .current_dir(&work)
        .args(["state", "rm", "aws_ec2_fleet.app"])
        .output()
        .unwrap();
    assert!(removed.status.success());
    let mut args = vec!["import", "-input=false"];
    args.extend(vars.iter().map(String::as_str));
    args.extend(["aws_ec2_fleet.app", fleet_id.as_str().unwrap()]);
    terraform(&work, &args, &[]);
    // The AWS API cannot return Terraform's destroy-only terminate_instances
    // preference. Verify that this is the only import difference before applying it.
    terraform(
        &work,
        &["plan", "-input=false", "-out=import.tfplan"],
        &vars,
    );
    let plan = terraform(&work, &["show", "-json", "import.tfplan"], &[]);
    let plan: Value = serde_json::from_str(&plan).unwrap();
    let changes = plan["resource_changes"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|r| r["change"]["actions"] != json!(["no-op"]))
        .collect::<Vec<_>>();
    assert_eq!(changes.len(), 1, "{changes:?}");
    let change = changes[0];
    assert_eq!(change["address"], "aws_ec2_fleet.app");
    assert_eq!(change["change"]["actions"], json!(["update"]));
    let before = change["change"]["before"].as_object().unwrap();
    let after = change["change"]["after"].as_object().unwrap();
    let fields = before
        .keys()
        .chain(after.keys())
        .filter(|key| before.get(*key) != after.get(*key))
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(
        fields.into_iter().map(String::as_str).collect::<Vec<_>>(),
        vec!["terminate_instances"]
    );
    assert_eq!(after["terminate_instances"], true);
    terraform(&work, &["apply", "-input=false", "-auto-approve"], &vars);

    terraform(
        &work,
        &["plan", "-input=false", "-detailed-exitcode"],
        &vars,
    );
    vars.push("-var=environment=updated".into());
    terraform(&work, &["apply", "-input=false", "-auto-approve"], &vars);
    server.api(
        "create-tags",
        json!({"Resources":[fleet_id],"Tags":[{"Key":"Stage","Value":"drift"}]}),
    );
    terraform(&work, &["apply", "-input=false", "-auto-approve"], &vars);
    server.stop();
    server.start(false);
    terraform(
        &work,
        &["plan", "-input=false", "-detailed-exitcode"],
        &vars,
    );
    for (member, content) in members.iter().zip(contents) {
        assert_eq!(
            application(&server, &server.instance(&member["InstanceId"])).await,
            content
        );
    }
    terraform(&work, &["destroy", "-input=false", "-auto-approve"], &vars);
    assert_eq!(fleet(&server, fleet_id)["FleetState"], "deleted");
    wait_cleanup(&server);
    assert_eq!(
        server.api("describe-network-interfaces", json!({}))["NetworkInterfaces"],
        json!([])
    );
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "Requires AWS CLI, Terraform, QEMU and the Debian cloud image"]
async fn terraform_fleet_aws_5() {
    terraform_fleet("5.100.0").await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "Requires AWS CLI, Terraform, QEMU and the Debian cloud image"]
async fn terraform_fleet_aws_6() {
    terraform_fleet("6.74.0").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "Requires AWS CLI, QEMU and the Debian cloud image"]
async fn native_fleet_rollback_preserves_later_attached_volume() {
    let server = Server::new();
    let setup = setup(&server, "fleet-external-volume", false);
    server.database().execute_batch("CREATE TRIGGER hold_fleet_receipt BEFORE UPDATE ON ec2_resources WHEN NEW.kind='fleet' AND json_extract(NEW.attributes,'$.phase')='complete' BEGIN SELECT RAISE(ABORT,'hold fleet receipt'); END").unwrap();
    server.error(
        "create-fleet",
        request(&setup["template"], "held-fleet", 1),
        "InternalError",
    );
    let instance = all_instances(&server)[0].clone();
    let id = &instance["InstanceId"];
    let volume = server.api(
        "create-volume",
        json!({"AvailabilityZone":"us-east-1a","VolumeType":"gp3","Size":1}),
    )["VolumeId"]
        .clone();
    server.api(
        "attach-volume",
        json!({"InstanceId":id,"VolumeId":volume,"Device":"/dev/sdf"}),
    );
    server.api("modify-instance-attribute",json!({"InstanceId":id,"BlockDeviceMappings":[{"DeviceName":"/dev/sdf","Ebs":{"DeleteOnTermination":true}}]}));
    // Interrupted admission must now roll back, despite this caller's later attachment.
    server.api("stop-instances", json!({"InstanceIds":[id],"Force":true}));
    let until = Instant::now() + Duration::from_secs(30);
    while server.instance(id)["State"]["Name"] != "terminated" {
        assert!(Instant::now() < until);
        std::thread::sleep(Duration::from_millis(100));
    }
    let volumes = server.api("describe-volumes", json!({}))["Volumes"]
        .as_array()
        .unwrap()
        .clone();
    assert_eq!(volumes.len(), 1);
    assert_eq!(volumes[0]["VolumeId"], volume);
    assert_eq!(volumes[0]["State"], "available");
    assert_eq!(volumes[0]["Attachments"], json!([]));
    server.api("delete-volume", json!({"VolumeId":volume}));
    wait_cleanup(&server);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "Requires independent EC2/Resource Groups binaries, AWS CLI and native QEMU"]
async fn independent_fleet_capacity_pool_outage_rollback_and_restart() {
    let mut server = Server::new();
    let mut groups = Server::for_service(
        "resource-groups",
        std::env::var_os("AWS_MOCK_RESOURCEGROUPS_BINARY")
            .expect("AWS_MOCK_RESOURCEGROUPS_BINARY")
            .into(),
    );
    let publication = json!({"services":{"ec2":server.endpoint,"resource-groups":groups.endpoint}});
    for process in [&server, &groups] {
        fs::write(process.root.join("services.json"), publication.to_string()).unwrap();
    }
    let setup = setup(&server, "fleet-pool", false);
    let pool=groups.api("create-group",json!({"Name":"fleet-pool","Configuration":[{"Type":"AWS::EC2::CapacityReservationPool"},{"Type":"AWS::ResourceGroups::Generic","Parameters":[{"Name":"allowed-resource-types","Values":["AWS::EC2::CapacityReservation"]}]}]}))["Group"]["GroupArn"].clone();
    let reservation=server.api("create-capacity-reservation",json!({"InstanceType":"t3.micro","InstancePlatform":"Linux/UNIX","AvailabilityZone":"us-east-1a","InstanceCount":1,"InstanceMatchCriteria":"targeted"}))["CapacityReservation"].clone();
    let rid = &reservation["CapacityReservationId"];
    groups.api(
        "group-resources",
        json!({"Group":pool,"ResourceArns":[reservation["CapacityReservationArn"]]}),
    );
    server.api("create-launch-template-version",json!({"LaunchTemplateId":setup["template"],"SourceVersion":"1","LaunchTemplateData":{"CapacityReservationSpecification":{"CapacityReservationPreference":"capacity-reservations-only","CapacityReservationTarget":{"CapacityReservationResourceGroupArn":pool}}}}));
    let mut input = request(&setup["template"], "pool-exhausted", 2);
    input["LaunchTemplateConfigs"][0]["LaunchTemplateSpecification"]["Version"] = json!("2");
    server.error(
        "create-fleet",
        input.clone(),
        "InsufficientInstanceCapacity",
    );
    wait_cleanup(&server);
    assert_eq!(server.capacity(rid)["AvailableInstanceCount"], 1);
    groups.stop();
    input["ClientToken"] = json!("pool-outage");
    input["TargetCapacitySpecification"]["TotalTargetCapacity"] = json!(1);
    server.error("create-fleet", input.clone(), "InternalError");
    assert_eq!(all_instances(&server).len(), 1);
    groups.start(false);
    // Failed admission receipts remain failures; a new token starts a new attempt.
    input["ClientToken"] = json!("pool-recovered");
    let result = server.api("create-fleet", input.clone());
    let id = &ids(&result)[0];
    assert_eq!(server.instance(id)["CapacityReservationId"], *rid);
    let content = application(&server, &server.instance(id)).await;
    groups.stop();
    assert_eq!(
        server.api("create-fleet", input.clone()),
        result,
        "Already accepted members do not depend on group availability"
    );
    server.stop();
    server.start(false);
    assert_eq!(application(&server, &server.instance(id)).await, content);
    groups.start(false);
    assert_eq!(server.capacity(rid)["AvailableInstanceCount"], 0);
    server.api(
        "delete-fleets",
        json!({"FleetIds":[result["FleetId"]],"TerminateInstances":true}),
    );
    wait_cleanup(&server);
    assert_eq!(server.capacity(rid)["AvailableInstanceCount"], 1);
}

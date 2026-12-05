use super::*;
use std::collections::BTreeSet;

fn ids(result: &Value) -> Vec<Value> {
    result["Instances"]
        .as_array()
        .unwrap()
        .iter()
        .map(|i| i["InstanceId"].clone())
        .collect()
}
fn request(token: &str, minimum: u64, maximum: u64) -> Value {
    json!({"ImageId":"ami-00000000000000001","InstanceType":"t3.micro","MinCount":minimum,"MaxCount":maximum,"ClientToken":token})
}
fn reservation(server: &Server, count: u64) -> Value {
    server.api("create-capacity-reservation", json!({"InstanceType":"t3.micro","InstancePlatform":"Linux/UNIX","AvailabilityZone":"us-east-1a","InstanceCount":count,"InstanceMatchCriteria":"targeted"}))["CapacityReservation"]["CapacityReservationId"].clone()
}
fn empty(server: &Server) {
    for (action, field) in [
        ("describe-instances", "Reservations"),
        ("describe-volumes", "Volumes"),
        ("describe-network-interfaces", "NetworkInterfaces"),
    ] {
        assert_eq!(server.api(action, json!({}))[field], json!([]), "{action}");
    }
    assert_eq!(
        fs::read_dir(server.root.join("state.ec2")).unwrap().count(),
        0
    );
}
fn wait_terminated(server: &Server, members: &[Value]) {
    let until = Instant::now() + Duration::from_secs(40);
    loop {
        if members
            .iter()
            .all(|id| server.instance(id)["State"]["Name"] == "terminated")
        {
            break;
        }
        assert!(
            Instant::now() < until,
            "Pending launch cleanup did not complete"
        );
        std::thread::sleep(Duration::from_millis(100));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "Requires AWS CLI, QEMU and the Debian cloud image"]
async fn native_batch_shares_reservation_preserves_guests_and_replays_after_template_deletion() {
    let mut server = Server::new();
    let subnet = server.api(
        "describe-subnets",
        json!({"Filters":[{"Name":"availability-zone","Values":["us-east-1a"]}]}),
    )["Subnets"][0]
        .clone();
    let group = server.api(
        "create-security-group",
        json!({"GroupName":"batch","Description":"native batch guests","VpcId":subnet["VpcId"]}),
    )["GroupId"]
        .clone();
    server.api("authorize-security-group-ingress",json!({"GroupId":group,"IpPermissions":[{"IpProtocol":"tcp","FromPort":8080,"ToPort":8080,"IpRanges":[{"CidrIp":"127.0.0.0/8"}]}]}));
    let capacity = reservation(&server, 3);
    let script = user_data().replace("sync\n", r#"python3 - <<'METADATA'
import urllib.request
base = 'http://169.254.169.254/latest/'
token = urllib.request.urlopen(urllib.request.Request(base+'api/token', method='PUT', headers={'X-aws-ec2-metadata-token-ttl-seconds':'60'})).read().decode()
with open('/srv/app/index.html','a') as output:
    for field in ['instance-id', 'reservation-id', 'ami-launch-index']:
        value = urllib.request.urlopen(urllib.request.Request(base+'meta-data/'+field, headers={'X-aws-ec2-metadata-token':token})).read().decode()
        output.write(field+'='+value+'\n')
METADATA
sync
"#);
    let template = server.api("create-launch-template", json!({"LaunchTemplateName":"batch","LaunchTemplateData":{
        "ImageId":"ami-00000000000000001","InstanceType":"t3.micro","NetworkInterfaces":[{"DeviceIndex":0,"SubnetId":subnet["SubnetId"],"Groups":[group],"AssociatePublicIpAddress":true}],
        "UserData":base64::engine::general_purpose::STANDARD.encode(script),"MetadataOptions":{"HttpTokens":"required"},
        "CapacityReservationSpecification":{"CapacityReservationTarget":{"CapacityReservationId":capacity}},
        "TagSpecifications":[{"ResourceType":"instance","Tags":[{"Key":"source","Value":"template"}]}]
    }}))["LaunchTemplate"]["LaunchTemplateId"].clone();
    let input = json!({"MinCount":2,"MaxCount":4,"ClientToken":"native-batch","LaunchTemplate":{"LaunchTemplateId":template},
        "TagSpecifications":[{"ResourceType":"instance","Tags":[{"Key":"source","Value":"request"}]},{"ResourceType":"volume","Tags":[{"Key":"owner","Value":"batch"}]}]});
    server.database().execute_batch("CREATE TRIGGER hold_batch_running BEFORE UPDATE ON ec2_resources WHEN NEW.kind='instance' AND json_extract(NEW.document,'$.instanceState.name')='running' BEGIN SELECT RAISE(ABORT,'hold running checkpoint'); END").unwrap();
    let result = server.api("run-instances", input.clone());
    let members = ids(&result);
    assert_eq!(members.len(), 3);
    assert_eq!(server.capacity(&capacity)["AvailableInstanceCount"], 0);
    assert_eq!(
        result["Instances"]
            .as_array()
            .unwrap()
            .iter()
            .map(|i| i["PrivateIpAddress"].as_str().unwrap())
            .collect::<BTreeSet<_>>()
            .len(),
        3
    );
    assert_eq!(server.database().query_row("SELECT COUNT(DISTINCT json_extract(attributes,'$.qmpPort')) FROM ec2_resources WHERE kind='instance'", [], |r|r.get::<_,i64>(0)).unwrap(),3);
    let mut contents = Vec::new();
    for (index, id) in members.iter().enumerate() {
        let instance = server.instance(id);
        assert_eq!(instance["AmiLaunchIndex"], index);
        assert_eq!(instance["ClientToken"], "native-batch");
        assert!(
            instance["Tags"]
                .as_array()
                .unwrap()
                .contains(&json!({"Key":"source","Value":"request"}))
        );
        let volume = server.api(
            "describe-volumes",
            json!({"VolumeIds":[instance["BlockDeviceMappings"][0]["Ebs"]["VolumeId"]]}),
        )["Volumes"][0]
            .clone();
        assert!(
            volume["Tags"]
                .as_array()
                .unwrap()
                .contains(&json!({"Key":"owner","Value":"batch"}))
        );
        let content = application(&server, &instance).await;
        assert!(content.contains(&format!(
            "reservation-id={}\n",
            result["ReservationId"].as_str().unwrap()
        )));
        assert!(content.contains(&format!("ami-launch-index={index}\n")));
        assert!(content.contains(&format!("instance-id={}\n", id.as_str().unwrap())));
        contents.push(content);
    }
    // Preserve the upstream reservation-grouping assertion across repeated reads.
    for _ in 0..2 {
        let described = server.api("describe-instances", json!({"InstanceIds":members}));
        assert_eq!(described["Reservations"].as_array().unwrap().len(), 1);
        assert_eq!(
            described["Reservations"][0]["ReservationId"],
            result["ReservationId"]
        );
        assert_eq!(
            described["Reservations"][0]["Instances"]
                .as_array()
                .unwrap()
                .len(),
            3
        );
    }
    server.api(
        "delete-launch-template",
        json!({"LaunchTemplateId":template}),
    );
    assert_eq!(ids(&server.api("run-instances", input.clone())), members);
    let mut changed = input.clone();
    changed["MaxCount"] = json!(3);
    server.error("run-instances", changed, "IdempotentParameterMismatch");
    assert!(
        members
            .iter()
            .all(|id| server.instance(id)["State"]["Name"] == "pending")
    );
    server.stop();
    server
        .database()
        .execute_batch("DROP TRIGGER hold_batch_running")
        .unwrap();
    server.start(false);
    let replay = server.api("run-instances", input.clone());
    assert_eq!(ids(&replay), members);
    assert_eq!(replay["ReservationId"], result["ReservationId"]);
    for (id, content) in members.iter().zip(contents) {
        assert_eq!(application(&server, &server.instance(id)).await, content);
    }
    server.api(
        "terminate-instances",
        json!({"InstanceIds":[members[0]],"Force":true}),
    );
    let replay = server.api("run-instances", input.clone());
    assert_eq!(ids(&replay), members);
    assert_eq!(replay["Instances"][0]["State"]["Name"], "terminated");
    server.api(
        "terminate-instances",
        json!({"InstanceIds":members,"Force":true}),
    );
    assert_eq!(server.capacity(&capacity)["AvailableInstanceCount"], 3);
    assert_eq!(ids(&server.api("run-instances", input)), members);
    assert_eq!(
        server.api("describe-volumes", json!({}))["Volumes"],
        json!([])
    );
    assert_eq!(
        server.api("describe-network-interfaces", json!({}))["NetworkInterfaces"],
        json!([])
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "Requires AWS CLI, QEMU and the Debian cloud image"]
async fn native_batch_admission_is_atomic_and_failed_guest_receipts_survive_restart() {
    let mut server = Server::new();
    server.stop();
    server.start(true);
    let capacity = reservation(&server, 2);
    let mut input = request("batch-retry", 3, 4);
    input["CapacityReservationSpecification"] =
        json!({"CapacityReservationTarget":{"CapacityReservationId":capacity}});
    server.database().execute_batch("CREATE TRIGGER fail_second_batch_member BEFORE INSERT ON ec2_resources WHEN NEW.kind='instance' AND json_extract(NEW.document,'$.amiLaunchIndex')=1 BEGIN SELECT RAISE(ABORT,'second member checkpoint'); END").unwrap();
    server.error("run-instances", input.clone(), "InternalError");
    empty(&server);
    assert_eq!(server.capacity(&capacity)["AvailableInstanceCount"], 2);
    server
        .database()
        .execute_batch("DROP TRIGGER fail_second_batch_member")
        .unwrap();
    server.error(
        "run-instances",
        input.clone(),
        "ReservationCapacityExceeded",
    );
    empty(&server);
    assert_eq!(server.capacity(&capacity)["AvailableInstanceCount"], 2);
    server.api(
        "modify-capacity-reservation",
        json!({"CapacityReservationId":capacity,"InstanceCount":3}),
    );
    // Failed cleanup of one member must not prevent cleanup of the other members.
    server.database().execute_batch("CREATE TRIGGER fail_batch_cleanup BEFORE UPDATE ON ec2_resources WHEN NEW.kind='instance' AND json_extract(NEW.document,'$.amiLaunchIndex')=0 AND json_extract(NEW.document,'$.instanceState.name')='terminated' BEGIN SELECT RAISE(ABORT,'batch cleanup checkpoint'); END").unwrap();
    let result = server.api("run-instances", input.clone());
    let members = ids(&result);
    assert_eq!(members.len(), 3);
    wait_terminated(&server, &members[1..]);
    assert_eq!(
        server.instance(&members[0])["State"]["Name"],
        "shutting-down"
    );
    server.stop();
    server
        .database()
        .execute_batch("DROP TRIGGER fail_batch_cleanup")
        .unwrap();
    server.start(false);
    wait_terminated(&server, &members);
    let replay = server.api("run-instances", input);
    assert_eq!(ids(&replay), members);
    assert!(
        replay["Instances"]
            .as_array()
            .unwrap()
            .iter()
            .all(|i| i["State"]["Name"] == "terminated")
    );
    assert_eq!(server.capacity(&capacity)["AvailableInstanceCount"], 3);
    assert_eq!(
        server.api("describe-volumes", json!({}))["Volumes"],
        json!([])
    );
    assert_eq!(
        server.api("describe-network-interfaces", json!({}))["NetworkInterfaces"],
        json!([])
    );
    assert_eq!(
        fs::read_dir(server.root.join("state.ec2")).unwrap().count(),
        0
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "Requires AWS CLI, QEMU and the Debian cloud image"]
async fn native_batch_validates_counts_addresses_and_subnet_capacity_before_committing() {
    let mut server = Server::new();
    server.stop();
    server.start(true);
    for (minimum, maximum) in [(0, 1), (2, 1), (1, 0), (1, 1001)] {
        server.error(
            "run-instances",
            request("invalid-count", minimum, maximum),
            "InvalidParameterValue",
        );
    }
    let mut explicit = request("explicit-address", 1, 2);
    explicit["PrivateIpAddress"] = json!("172.31.0.8");
    server.error("run-instances", explicit, "InvalidParameterCombination");
    let mut explicit = request("explicit-ipv6", 1, 2);
    explicit["Ipv6Addresses"] = json!([{"Ipv6Address":"2001:db8::8"}]);
    server.error("run-instances", explicit, "InvalidParameterCombination");
    empty(&server);
    let subnet = server.api("describe-subnets", json!({}))["Subnets"][0]["SubnetId"].clone();
    let eni = server.api("create-network-interface",json!({"SubnetId":subnet}))["NetworkInterface"]["NetworkInterfaceId"].clone();
    let mut explicit = request("existing-interface", 1, 2);
    explicit["NetworkInterfaces"] = json!([{"DeviceIndex":0,"NetworkInterfaceId":eni}]);
    server.error("run-instances", explicit, "InvalidParameterCombination");
    assert_eq!(
        server.api(
            "describe-network-interfaces",
            json!({"NetworkInterfaceIds":[eni]})
        )["NetworkInterfaces"][0]["Status"],
        "available"
    );
    server.api(
        "delete-network-interface",
        json!({"NetworkInterfaceId":eni}),
    );
    empty(&server);
    let vpc = server.api("create-vpc", json!({"CidrBlock":"10.87.0.0/16"}))["Vpc"]["VpcId"].clone();
    let subnet = server.api(
        "create-subnet",
        json!({"VpcId":vpc,"CidrBlock":"10.87.0.0/28"}),
    )["Subnet"]["SubnetId"]
        .clone();
    // Leave exactly two addresses free, without starting any guests.
    let eni = server.api(
        "create-network-interface",
        json!({"SubnetId":subnet,"SecondaryPrivateIpAddressCount":8}),
    )["NetworkInterface"]["NetworkInterfaceId"]
        .clone();
    let mut input = request("subnet-capacity", 3, 4);
    input["SubnetId"] = subnet.clone();
    server.error(
        "run-instances",
        input.clone(),
        "InsufficientFreeAddressesInSubnet",
    );
    assert_eq!(
        server.api("describe-instances", json!({}))["Reservations"],
        json!([])
    );
    assert_eq!(
        server.api("describe-volumes", json!({}))["Volumes"],
        json!([])
    );
    assert_eq!(
        server.api("describe-subnets", json!({"SubnetIds":[subnet]}))["Subnets"][0]["AvailableIpAddressCount"],
        2
    );
    input["MinCount"] = json!(2);
    let result = server.api("run-instances", input.clone());
    assert_eq!(ids(&result).len(), 2);
    wait_terminated(&server, &ids(&result));
    assert_eq!(ids(&server.api("run-instances", input)), ids(&result));
    assert_eq!(
        server.api("describe-subnets", json!({"SubnetIds":[subnet]}))["Subnets"][0]["AvailableIpAddressCount"],
        2
    );
    server.api(
        "delete-network-interface",
        json!({"NetworkInterfaceId":eni}),
    );
    server.api("delete-subnet", json!({"SubnetId":subnet}));
    server.api("delete-vpc", json!({"VpcId":vpc}));
}

async fn query(server: &Server, input: &Value, account: &str, region: &str) -> (u16, String) {
    let response = reqwest::Client::new()
        .post(&server.endpoint)
        .header(
            "Authorization",
            format!("AWS4-HMAC-SHA256 Credential={account}/20261205/{region}/ec2/aws4_request"),
        )
        .form(input)
        .send()
        .await
        .unwrap();
    (response.status().as_u16(), response.text().await.unwrap())
}
fn query_ids(body: &str) -> Vec<String> {
    let document = roxmltree::Document::parse(body).unwrap();
    document
        .descendants()
        .find(|n| n.has_tag_name("instancesSet"))
        .unwrap()
        .children()
        .filter(|n| n.has_tag_name("item"))
        .map(|item| {
            item.children()
                .find(|n| n.has_tag_name("instanceId"))
                .unwrap()
                .text()
                .unwrap()
                .to_owned()
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "Requires AWS CLI, QEMU and the Debian cloud image"]
async fn native_batch_concurrent_tokens_ignore_signing_fields_and_preserve_account_region_scope() {
    let mut server = Server::new();
    server.stop();
    server.start(true);
    let input = json!({"Action":"RunInstances","Version":"2016-11-15","ImageId":"ami-00000000000000001","InstanceType":"t3.micro","MinCount":"2","MaxCount":"2","ClientToken":"shared-token","Timestamp":"first"});
    let mut retry = input.clone();
    retry["Timestamp"] = json!("second");
    retry["X-Amz-Signature"] = json!("new-signature");
    let (a, b) = tokio::join!(
        query(&server, &input, "111111111111", "us-east-1"),
        query(&server, &retry, "111111111111", "us-east-1")
    );
    assert_eq!(a.0, 200, "{}", a.1);
    assert_eq!(b.0, 200, "{}", b.1);
    let members = query_ids(&a.1);
    assert_eq!(members.len(), 2);
    assert_eq!(members, query_ids(&b.1));
    let other_account = query(&server, &input, "222222222222", "us-east-1").await;
    let other_region = query(&server, &input, "111111111111", "us-west-2").await;
    assert_eq!(other_account.0, 200, "{}", other_account.1);
    assert_eq!(other_region.0, 200, "{}", other_region.1);
    assert!(
        query_ids(&other_account.1)
            .iter()
            .chain(query_ids(&other_region.1).iter())
            .all(|id| !members.contains(id))
    );
    assert_eq!(
        server
            .database()
            .query_row(
                "SELECT COUNT(*) FROM ec2_resources WHERE kind='instance'",
                [],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
        6
    );
    assert_eq!(server.database().query_row("SELECT COUNT(*) FROM ec2_resources WHERE kind='instance' AND (json_extract(attributes,'$.request.Timestamp') IS NOT NULL OR json_extract(attributes,'$.request.\"X-Amz-Signature\"') IS NOT NULL)",[],|r|r.get::<_,i64>(0)).unwrap(),0);
    // Older receipts included protocol fields. They must remain replayable.
    server.database().execute_batch("UPDATE ec2_resources SET attributes=json_set(attributes,'$.request.Action','RunInstances','$.request.Version','2016-11-15','$.request.Timestamp','old') WHERE kind='instance'").unwrap();
    let replay = query(&server, &retry, "111111111111", "us-east-1").await;
    assert_eq!(replay.0, 200, "{}", replay.1);
    assert_eq!(query_ids(&replay.1), members);
    retry["MaxCount"] = json!("3");
    let mismatch = query(&server, &retry, "111111111111", "us-east-1").await;
    assert_eq!(mismatch.0, 400);
    assert!(mismatch.1.contains("IdempotentParameterMismatch"));
    for value in ["invalid", "-1", "0", "1001"] {
        let mut invalid = input.clone();
        invalid["ClientToken"] = json!("invalid");
        invalid["MinCount"] = json!(value);
        let response = query(&server, &invalid, "111111111111", "us-east-1").await;
        assert_eq!(response.0, 400);
        assert!(
            response.1.contains("InvalidParameterValue"),
            "{}",
            response.1
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "Requires independent EC2/Resource Groups binaries, AWS CLI and QEMU"]
async fn native_batch_uses_independent_capacity_pool_and_replays_during_outage() {
    let mut ec2 = Server::new();
    let mut groups = Server::for_service(
        "resource-groups",
        std::env::var_os("AWS_MOCK_RESOURCEGROUPS_BINARY")
            .expect("AWS_MOCK_RESOURCEGROUPS_BINARY")
            .into(),
    );
    let publication = json!({"services":{"ec2":ec2.endpoint,"resource-groups":groups.endpoint}});
    for server in [&ec2, &groups] {
        fs::write(server.root.join("services.json"), publication.to_string()).unwrap();
    }
    let group = groups.api("create-group",json!({"Name":"batch-pool","Configuration":[{"Type":"AWS::EC2::CapacityReservationPool"},{"Type":"AWS::ResourceGroups::Generic","Parameters":[{"Name":"allowed-resource-types","Values":["AWS::EC2::CapacityReservation"]}]}]}))["Group"]["GroupArn"].clone();
    let mut capacities = Vec::new();
    for _ in 0..2 {
        let id = reservation(&ec2, 1);
        let arn = ec2.capacity(&id)["CapacityReservationArn"].clone();
        groups.api(
            "group-resources",
            json!({"Group":group,"ResourceArns":[arn]}),
        );
        capacities.push(id);
    }
    let unrelated = reservation(&ec2, 4);
    let subnet = ec2.api(
        "describe-subnets",
        json!({"Filters":[{"Name":"availability-zone","Values":["us-east-1a"]}]}),
    )["Subnets"][0]
        .clone();
    let sg = ec2.api(
        "create-security-group",
        json!({"GroupName":"batch-pool-http","Description":"HTTP guests","VpcId":subnet["VpcId"]}),
    )["GroupId"]
        .clone();
    ec2.api("authorize-security-group-ingress",json!({"GroupId":sg,"IpPermissions":[{"IpProtocol":"tcp","FromPort":8080,"ToPort":8080,"IpRanges":[{"CidrIp":"127.0.0.0/8"}]}]}));
    let mut input = request("batch-pool", 3, 4);
    input["UserData"] = json!(user_data());
    input["NetworkInterfaces"] = json!([{"DeviceIndex":0,"SubnetId":subnet["SubnetId"],"Groups":[sg],"AssociatePublicIpAddress":true}]);
    input["CapacityReservationSpecification"] = json!({"CapacityReservationPreference":"capacity-reservations-only","CapacityReservationTarget":{"CapacityReservationResourceGroupArn":group}});
    ec2.error(
        "run-instances",
        input.clone(),
        "InsufficientInstanceCapacity",
    );
    empty(&ec2);
    input["MinCount"] = json!(2);
    groups.stop();
    ec2.error("run-instances", input.clone(), "InternalError");
    empty(&ec2);
    groups.start(false);
    let accepted = ec2.api("run-instances", input.clone());
    assert_eq!(ids(&accepted).len(), 2);
    assert_eq!(
        accepted["Instances"]
            .as_array()
            .unwrap()
            .iter()
            .map(|i| i["CapacityReservationId"].as_str().unwrap())
            .collect::<BTreeSet<_>>(),
        capacities.iter().map(|id| id.as_str().unwrap()).collect()
    );
    groups.stop();
    assert_eq!(
        ids(&ec2.api("run-instances", input.clone())),
        ids(&accepted)
    );
    let mut contents = Vec::new();
    for id in ids(&accepted) {
        contents.push(application(&ec2, &ec2.instance(&id)).await);
    }
    ec2.stop();
    ec2.start(false);
    assert_eq!(ids(&ec2.api("run-instances", input)), ids(&accepted));
    for (id, content) in ids(&accepted).iter().zip(contents) {
        assert_eq!(application(&ec2, &ec2.instance(id)).await, content);
    }
    ec2.api(
        "terminate-instances",
        json!({"InstanceIds":ids(&accepted),"Force":true}),
    );
    for id in &capacities {
        assert_eq!(ec2.capacity(id)["AvailableInstanceCount"], 1);
    }
    assert_eq!(ec2.capacity(&unrelated)["AvailableInstanceCount"], 4);
    groups.start(false);
    groups.api("delete-group", json!({"Group":group}));
    ec2.api("delete-security-group", json!({"GroupId":sg}));
}

async fn terraform_batch(version: &str) {
    let mut server = Server::new();
    let work = server.root.join("tf");
    fs::create_dir_all(&work).unwrap();
    fs::write(
        work.join("main.tf"),
        fs::read_to_string("tests/terraform/ec2-batch/main.tf")
            .unwrap()
            .replace("= 6.74.0", &format!("= {version}")),
    )
    .unwrap();
    fs::copy(
        "tests/terraform/ec2-batch/user-data.sh",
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
    let output: Value = serde_json::from_str(&terraform(&work, &["output", "-json"], &[])).unwrap();
    let input = json!({"ImageId":"ami-00000000000000001","InstanceType":"t3.micro","MinCount":2,"MaxCount":2,"ClientToken":"terraform-batch",
        "SubnetId":output["subnet_id"]["value"],"SecurityGroupIds":[output["group_id"]["value"]],"UserData":user_data(),
        "MetadataOptions":{"HttpEndpoint":"disabled"},"BlockDeviceMappings":[{"DeviceName":"/dev/vda","Ebs":{"VolumeSize":8,"VolumeType":"gp3","Encrypted":false}}],
        "CapacityReservationSpecification":{"CapacityReservationTarget":{"CapacityReservationId":output["capacity_id"]["value"]}},
        "TagSpecifications":[{"ResourceType":"instance","Tags":[{"Key":"Environment","Value":"local"},{"Key":"Name","Value":"rust-terraform-batch"},{"Key":"Stage","Value":"development"}]}]});
    let result = server.api("run-instances", input.clone());
    let members = ids(&result);
    assert_eq!(members.len(), 2);
    let mut contents = Vec::new();
    for id in &members {
        contents.push(application(&server, &server.instance(id)).await);
    }
    vars.push("-var=instances=2".into());
    for (index, id) in members.iter().enumerate() {
        let resource = format!("aws_instance.app[{index}]");
        let mut args = vec!["import", "-input=false"];
        args.extend(vars.iter().map(String::as_str));
        args.extend([resource.as_str(), id.as_str().unwrap()]);
        terraform(&work, &args, &[]);
    }
    terraform(
        &work,
        &["plan", "-input=false", "-out=import.tfplan"],
        &vars,
    );
    let plan: Value =
        serde_json::from_str(&terraform(&work, &["show", "-json", "import.tfplan"], &[])).unwrap();
    for change in plan["resource_changes"].as_array().unwrap() {
        assert_eq!(
            change["change"]["actions"],
            json!(["no-op"]),
            "Import changed resource: {change}"
        );
    }
    // Save newly populated outputs; imported resource configurations need no edits.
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
        json!({"Resources":[members[0]],"Tags":[{"Key":"Stage","Value":"drift"}]}),
    );
    terraform(&work, &["apply", "-input=false", "-auto-approve"], &vars);
    for id in &members {
        assert!(
            server.instance(id)["Tags"]
                .as_array()
                .unwrap()
                .contains(&json!({"Key":"Stage","Value":"updated"}))
        );
    }
    server.stop();
    server.start(false);
    for (id, content) in members.iter().zip(contents) {
        assert_eq!(application(&server, &server.instance(id)).await, content);
    }
    assert_eq!(ids(&server.api("run-instances", input.clone())), members);
    terraform(
        &work,
        &["plan", "-input=false", "-detailed-exitcode"],
        &vars,
    );
    terraform(&work, &["destroy", "-input=false", "-auto-approve"], &vars);
    let replay = server.api("run-instances", input);
    assert_eq!(ids(&replay), members);
    assert!(
        replay["Instances"]
            .as_array()
            .unwrap()
            .iter()
            .all(|i| i["State"]["Name"] == "terminated")
    );
    assert_eq!(
        server.api("describe-volumes", json!({}))["Volumes"],
        json!([])
    );
    assert_eq!(
        server.api("describe-network-interfaces", json!({}))["NetworkInterfaces"],
        json!([])
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "Requires AWS CLI, Terraform, QEMU and the Debian cloud image"]
async fn terraform_batch_aws_5() {
    terraform_batch("5.100.0").await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "Requires AWS CLI, Terraform, QEMU and the Debian cloud image"]
async fn terraform_batch_aws_6() {
    terraform_batch("6.74.0").await;
}

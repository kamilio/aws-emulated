#![cfg(all(feature = "cli", feature = "ec2", unix))]
use base64::Engine;
use serde_json::{Value, json};
use std::{
    fs,
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};

struct Server {
    root: PathBuf,
    process: Option<Child>,
    endpoint: String,
    binary: PathBuf,
    service: String,
}
impl Server {
    fn new() -> Self {
        Self::for_service(
            "ec2",
            std::env::var_os("AWS_MOCK_EC2_BINARY")
                .map(PathBuf::from)
                .unwrap_or(env!("CARGO_BIN_EXE_aws-mock").into()),
        )
    }
    fn for_service(service: &str, binary: PathBuf) -> Self {
        let root = std::env::current_dir()
            .unwrap()
            .join(".work")
            .join(format!("cr-{}", uuid::Uuid::new_v4().simple()));
        fs::create_dir_all(root.join("s")).unwrap();
        let mut server = Self {
            root,
            process: None,
            endpoint: String::new(),
            binary,
            service: service.into(),
        };
        server.start(false);
        server
    }
    fn start(&mut self, broken_qemu: bool) {
        let cwd = std::env::current_dir().unwrap();
        let image = std::env::var_os("AWS_MOCK_TEST_IMAGE")
            .map(PathBuf::from)
            .unwrap_or(cwd.join(".tools/images/debian-12-genericcloud-amd64.qcow2"));
        let qemu = if broken_qemu {
            self.root.join("missing-qemu")
        } else {
            std::env::var_os("AWS_MOCK_QEMU")
                .map(PathBuf::from)
                .unwrap_or(cwd.join(".tools/qemu/run"))
        };
        let qemu_img = std::env::var_os("AWS_MOCK_QEMU_IMG")
            .map(PathBuf::from)
            .unwrap_or(cwd.join(".tools/qemu/img"));
        let log = fs::File::create(self.root.join("server.log")).unwrap();
        let mut command = Command::new(&self.binary);
        if self.service == "ec2" {
            command
                .arg("--qemu")
                .arg(qemu)
                .arg("--qemu-img")
                .arg(qemu_img)
                .arg("--ec2-image")
                .arg(format!("ami-00000000000000001={}", image.display()));
        }
        self.process = Some(
            command
                .args(["--bind", "127.0.0.1:0", "--data"])
                .arg(self.root.join("state.sqlite"))
                .arg("--endpoint-file")
                .arg(self.root.join("endpoints.json"))
                .arg("--service-endpoints")
                .arg(self.root.join("services.json"))
                .env_remove("AWS_MOCK_ENDPOINT")
                .env("DOCKER_HOST", "unix:///nonexistent/docker.sock")
                .stdout(Stdio::from(log.try_clone().unwrap()))
                .stderr(Stdio::from(log))
                .spawn()
                .unwrap(),
        );
        let until = Instant::now() + Duration::from_secs(30);
        loop {
            let child = self.process.as_mut().unwrap();
            assert!(
                child.try_wait().unwrap().is_none(),
                "{}",
                fs::read_to_string(self.root.join("server.log")).unwrap()
            );
            if let Ok(bytes) = fs::read(self.root.join("endpoints.json")) {
                let doc: Value = serde_json::from_slice(&bytes).unwrap();
                if doc["pid"] == child.id() {
                    let endpoint = doc["services"][&self.service].as_str().unwrap();
                    if !self.endpoint.is_empty() {
                        assert_eq!(self.endpoint, endpoint);
                    }
                    self.endpoint = endpoint.into();
                    break;
                }
            }
            assert!(Instant::now() < until, "No endpoint publication");
            std::thread::sleep(Duration::from_millis(50));
        }
    }
    fn stop(&mut self) {
        if let Some(mut p) = self.process.take() {
            let _ = p.kill();
            let _ = p.wait();
        }
    }
    fn command(&self, action: &str, input: Value) -> std::process::Output {
        Command::new("aws")
            .args([
                "--endpoint-url",
                &self.endpoint,
                "--region",
                "us-east-1",
                "--no-cli-pager",
                &self.service,
                action,
                "--cli-input-json",
                &input.to_string(),
                "--output",
                "json",
            ])
            .env("AWS_ACCESS_KEY_ID", "test")
            .env("AWS_SECRET_ACCESS_KEY", "test")
            .env_remove("AWS_SESSION_TOKEN")
            .env("AWS_EC2_METADATA_DISABLED", "true")
            .env("AWS_MAX_ATTEMPTS", "1")
            .output()
            .unwrap()
    }
    fn api(&self, action: &str, input: Value) -> Value {
        let r = self.command(action, input);
        assert!(
            r.status.success(),
            "{action}: {}",
            String::from_utf8_lossy(&r.stderr)
        );
        if r.stdout.is_empty() {
            json!({})
        } else {
            serde_json::from_slice(&r.stdout).unwrap()
        }
    }
    fn error(&self, action: &str, input: Value, code: &str) {
        let r = self.command(action, input);
        assert!(!r.status.success());
        assert!(
            String::from_utf8_lossy(&r.stderr).contains(code),
            "{}",
            String::from_utf8_lossy(&r.stderr)
        );
    }
    fn capacity(&self, id: &Value) -> Value {
        self.api(
            "describe-capacity-reservations",
            json!({"CapacityReservationIds":[id]}),
        )["CapacityReservations"][0]
            .clone()
    }
    fn instance(&self, id: &Value) -> Value {
        self.api("describe-instances", json!({"InstanceIds":[id]}))["Reservations"][0]["Instances"]
            [0]
        .clone()
    }
    fn database(&self) -> rusqlite::Connection {
        rusqlite::Connection::open(self.root.join("state.sqlite")).unwrap()
    }
}
impl Drop for Server {
    fn drop(&mut self) {
        self.stop();
        let _ = fs::remove_dir_all(&self.root);
    }
}
async fn application(server: &Server, instance: &Value) -> String {
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(2))
        .build()
        .unwrap();
    let until = Instant::now() + Duration::from_secs(150);
    loop {
        if let Ok(response) = client
            .get(format!(
                "http://{}:8080/",
                instance["PublicIpAddress"].as_str().unwrap()
            ))
            .send()
            .await
        {
            if response.status().is_success() {
                return response.text().await.unwrap();
            }
        }
        assert!(
            Instant::now() < until,
            "Guest HTTP server did not start: {}\n{}\n{}",
            instance,
            fs::read_to_string(server.root.join("server.log")).unwrap_or_default(),
            fs::read_to_string(
                server
                    .root
                    .join("state.ec2")
                    .join(instance["InstanceId"].as_str().unwrap())
                    .join("console.log")
            )
            .unwrap_or_default()
        );
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}
fn user_data() -> String {
    fs::read_to_string("tests/terraform/ec2-capacity/user-data.sh").unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "Requires AWS CLI, QEMU and the Debian cloud image"]
async fn native_capacity_admission_release_restart_and_failed_start_preserve_guest_data() {
    let mut server = Server::new();
    let subnet = server.api(
        "describe-subnets",
        json!({"Filters":[{"Name":"availability-zone","Values":["us-east-1a"]}]}),
    )["Subnets"][0]
        .clone();
    let group = server.api(
        "create-security-group",
        json!({"GroupName":"capacity-test","Description":"guest traffic","VpcId":subnet["VpcId"]}),
    )["GroupId"]
        .clone();
    server.api("authorize-security-group-ingress",json!({"GroupId":group,"IpPermissions":[{"IpProtocol":"tcp","FromPort":8080,"ToPort":8080,"IpRanges":[{"CidrIp":"127.0.0.0/8"}]}]}));
    let r=server.api("create-capacity-reservation",json!({"InstanceType":"t3.micro","InstancePlatform":"Linux/UNIX","AvailabilityZone":"us-east-1a","InstanceCount":1,"InstanceMatchCriteria":"targeted","ClientToken":"capacity"}))["CapacityReservation"].clone();
    let id = &r["CapacityReservationId"];
    let template=server.api("create-launch-template",json!({"LaunchTemplateName":"capacity-test","LaunchTemplateData":{"ImageId":"ami-00000000000000001","InstanceType":"t3.micro","UserData":base64::engine::general_purpose::STANDARD.encode(user_data()),"NetworkInterfaces":[{"DeviceIndex":0,"SubnetId":subnet["SubnetId"],"Groups":[group],"AssociatePublicIpAddress":true}],"CapacityReservationSpecification":{"CapacityReservationTarget":{"CapacityReservationId":id}}}}))["LaunchTemplate"]["LaunchTemplateId"].clone();
    let mut run = json!({"MinCount":1,"MaxCount":1,"LaunchTemplate":{"LaunchTemplateId":template},"ClientToken":"first"});
    let first = server.api("run-instances", run.clone())["Instances"][0].clone();
    let iid = &first["InstanceId"];
    assert_eq!(first["CapacityReservationId"], *id);
    let content = application(&server, &first).await;
    assert!(content.starts_with("Terraform launched"));
    assert_eq!(content.lines().nth(1).unwrap().len(), 36);
    assert_eq!(server.capacity(id)["AvailableInstanceCount"], 0);
    assert_eq!(
        server.api("run-instances", run.clone())["Instances"][0]["InstanceId"],
        *iid
    );
    run["ClientToken"] = json!("second");
    server.error("run-instances", run.clone(), "ReservationCapacityExceeded");
    assert_eq!(
        server.api("describe-instances", json!({}))["Reservations"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    eprintln!("Checking first crash recovery");
    server.stop();
    server.start(false);
    assert_eq!(application(&server, &server.instance(iid)).await, content);
    assert_eq!(server.capacity(id)["AvailableInstanceCount"], 0);
    server.api("stop-instances", json!({"InstanceIds":[iid],"Force":true}));
    assert_eq!(server.capacity(id)["AvailableInstanceCount"], 1);
    let second = server.api("run-instances", run)["Instances"][0].clone();
    let other = &second["InstanceId"];
    server.error(
        "start-instances",
        json!({"InstanceIds":[iid]}),
        "ReservationCapacityExceeded",
    );
    assert_eq!(server.instance(iid)["State"]["Name"], "stopped");
    server.api(
        "stop-instances",
        json!({"InstanceIds":[other],"Force":true}),
    );
    server.error(
        "start-instances",
        json!({"InstanceIds":[iid,other]}),
        "ReservationCapacityExceeded",
    );
    assert_eq!(server.instance(iid)["State"]["Name"], "stopped");
    assert_eq!(server.instance(other)["State"]["Name"], "stopped");
    server.api(
        "terminate-instances",
        json!({"InstanceIds":[other],"Force":true}),
    );
    assert_eq!(server.capacity(id)["AvailableInstanceCount"], 1);
    // A failed restart must release its claim without deleting the existing root disk.
    let disk = server
        .root
        .join("state.ec2")
        .join(iid.as_str().unwrap())
        .join("root.qcow2");
    assert!(disk.is_file());
    eprintln!("Checking failed start disk preservation");
    server.stop();
    server.start(true);
    server.error(
        "start-instances",
        json!({"InstanceIds":[iid]}),
        "InternalError",
    );
    assert!(disk.is_file());
    assert_eq!(server.instance(iid)["State"]["Name"], "stopped");
    assert_eq!(server.capacity(id)["AvailableInstanceCount"], 1);
    server.stop();
    server.start(false);
    server.api("start-instances", json!({"InstanceIds":[iid]}));
    assert_eq!(application(&server, &server.instance(iid)).await, content);
    server.api("stop-instances", json!({"InstanceIds":[iid],"Force":true}));
    eprintln!("Checking failed running checkpoint recovery");
    server.database().execute_batch("CREATE TRIGGER fail_running BEFORE UPDATE OF document ON ec2_resources WHEN NEW.kind='instance' AND json_extract(OLD.document,'$.instanceState.name')='pending' AND json_extract(NEW.document,'$.instanceState.name')='running' BEGIN SELECT RAISE(FAIL,'running checkpoint'); END").unwrap();
    server.error(
        "start-instances",
        json!({"InstanceIds":[iid]}),
        "InternalError",
    );
    assert_eq!(server.instance(iid)["State"]["Name"], "pending");
    assert_eq!(
        server
            .database()
            .query_row(
                "SELECT json_extract(attributes,'$.pendingStart') FROM ec2_resources WHERE id=?1",
                [iid.as_str().unwrap()],
                |r| r.get::<_, bool>(0)
            )
            .unwrap(),
        true
    );
    server.stop();
    server
        .database()
        .execute_batch("DROP TRIGGER fail_running")
        .unwrap();
    server.start(false);
    assert_eq!(application(&server, &server.instance(iid)).await, content);
    assert_eq!(server.capacity(id)["AvailableInstanceCount"], 0);
    server.api(
        "cancel-capacity-reservation",
        json!({"CapacityReservationId":id}),
    );
    assert!(server.instance(iid)["CapacityReservationId"].is_null());
    assert_eq!(application(&server, &server.instance(iid)).await, content);
    server.api(
        "terminate-instances",
        json!({"InstanceIds":[iid],"Force":true}),
    );
    server.api(
        "delete-launch-template",
        json!({"LaunchTemplateId":template}),
    );
    server.api("delete-security-group", json!({"GroupId":group}));
}

fn terraform(work: &Path, args: &[&str], vars: &[String]) -> String {
    let mut command = Command::new(std::env::current_dir().unwrap().join(".tools/terraform"));
    command.current_dir(work).args(args).arg("-no-color");
    if matches!(args[0], "apply" | "plan" | "destroy" | "import") {
        command.args(vars);
    }
    command
        .env("TMPDIR", work.parent().unwrap().join("s"))
        .env("TF_IN_AUTOMATION", "1");
    let result = command.output().unwrap();
    assert!(
        result.status.success(),
        "terraform {args:?}: {}\n{}",
        String::from_utf8_lossy(&result.stdout),
        String::from_utf8_lossy(&result.stderr)
    );
    String::from_utf8(result.stdout).unwrap()
}
async fn terraform_lifecycle(version: &str, pools: bool) {
    let mut server = Server::new();
    let mut groups = pools.then(|| {
        Server::for_service(
            "resource-groups",
            std::env::var_os("AWS_MOCK_RESOURCEGROUPS_BINARY")
                .expect("AWS_MOCK_RESOURCEGROUPS_BINARY")
                .into(),
        )
    });
    if let Some(groups) = &groups {
        let publication =
            json!({"services":{"ec2":server.endpoint,"resource-groups":groups.endpoint}});
        for process in [&server, groups] {
            fs::write(process.root.join("services.json"), publication.to_string()).unwrap();
        }
    }
    let work = server.root.join("tf");
    fs::create_dir_all(&work).unwrap();
    fs::write(
        work.join("main.tf"),
        fs::read_to_string(if pools {
            "tests/terraform/resourcegroups/main.tf"
        } else {
            "tests/terraform/ec2-capacity/main.tf"
        })
        .unwrap()
        .replace("= 6.74.0", &format!("= {version}")),
    )
    .unwrap();
    fs::copy(
        if pools { "tests/terraform/resourcegroups/user-data.sh" } else { "tests/terraform/ec2-capacity/user-data.sh" },
        work.join("user-data.sh"),
    )
    .unwrap();
    fs::copy(
        format!("tests/terraform/provider-compatibility/{version}.lock.hcl"),
        work.join(".terraform.lock.hcl"),
    )
    .unwrap();
    let mut vars = vec![format!("-var=endpoint={}", server.endpoint)];
    if let Some(groups) = &groups {
        vars.push(format!("-var=resource_groups_endpoint={}", groups.endpoint));
    }
    terraform(&work, &["init", "-input=false", "-lockfile=readonly"], &[]);
    terraform(&work, &["apply", "-input=false", "-auto-approve"], &vars);
    terraform(
        &work,
        &["plan", "-input=false", "-detailed-exitcode"],
        &vars,
    );
    let output = Command::new(std::env::current_dir().unwrap().join(".tools/terraform"))
        .current_dir(&work)
        .args(["output", "-json"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let output: Value = serde_json::from_slice(&output.stdout).unwrap();
    let capacity = output["capacity_id"]["value"].clone();
    let instance =
        server.api("describe-instances", json!({}))["Reservations"][0]["Instances"][0].clone();
    let iid = &instance["InstanceId"];
    assert_eq!(instance["CapacityReservationId"], capacity);
    assert_eq!(server.capacity(&capacity)["AvailableInstanceCount"], 1);
    let content = application(&server, &instance).await;
    assert_eq!(content.lines().nth(1).unwrap().len(), 36);
    // Import only the new reservation; the existing instance remains on its disk.
    let r = Command::new(std::env::current_dir().unwrap().join(".tools/terraform"))
        .current_dir(&work)
        .args(["state", "rm", "aws_ec2_capacity_reservation.app"])
        .output()
        .unwrap();
    assert!(r.status.success());
    let mut args = vec!["import", "-input=false"];
    args.extend(vars.iter().map(String::as_str));
    args.extend([
        "aws_ec2_capacity_reservation.app",
        capacity.as_str().unwrap(),
    ]);
    terraform(&work, &args, &[]);
    if pools {
        for (resource, id) in [
            ("aws_resourcegroups_group.pool", "terraform-capacity-pool"),
            (
                "aws_resourcegroups_resource.member",
                output["membership_id"]["value"].as_str().unwrap(),
            ),
        ] {
            let removed = Command::new(std::env::current_dir().unwrap().join(".tools/terraform"))
                .current_dir(&work)
                .args(["state", "rm", resource])
                .output()
                .unwrap();
            assert!(
                removed.status.success(),
                "{}",
                String::from_utf8_lossy(&removed.stderr)
            );
            let mut args = vec!["import", "-input=false"];
            args.extend(vars.iter().map(String::as_str));
            args.extend([resource, id]);
            terraform(&work, &args, &[]);
        }
    }
    terraform(
        &work,
        &["plan", "-input=false", "-detailed-exitcode"],
        &vars,
    );
    vars.extend([
        "-var=reserved_count=3".into(),
        "-var=environment=updated".into(),
    ]);
    terraform(&work, &["apply", "-input=false", "-auto-approve"], &vars);
    assert_eq!(server.capacity(&capacity)["AvailableInstanceCount"], 2);
    assert_eq!(application(&server, &server.instance(iid)).await, content);
    server.stop();
    if let Some(groups) = &mut groups {
        groups.stop();
        groups.start(false);
    }
    server.start(false);
    terraform(
        &work,
        &["plan", "-input=false", "-detailed-exitcode"],
        &vars,
    );
    assert_eq!(server.capacity(&capacity)["AvailableInstanceCount"], 2);
    assert_eq!(application(&server, &server.instance(iid)).await, content);
    server.api(
        "create-tags",
        json!({"Resources":[capacity],"Tags":[{"Key":"Stage","Value":"drift"}]}),
    );
    if let Some(groups) = &groups {
        groups.api("tag",json!({"Arn":output["group_arn"]["value"],"Tags":{"Stage":"drift","Unmanaged":"remove"}}));
        groups.api(
            "update-group",
            json!({"Group":output["group_arn"]["value"],"Description":"drift"}),
        );
    }
    terraform(&work, &["apply", "-input=false", "-auto-approve"], &vars);
    terraform(
        &work,
        &["plan", "-input=false", "-detailed-exitcode"],
        &vars,
    );
    terraform(&work, &["destroy", "-input=false", "-auto-approve"], &vars);
    assert_eq!(server.capacity(&capacity)["State"], "cancelled");
    assert_eq!(server.capacity(&capacity)["AvailableInstanceCount"], 0);
    assert_eq!(server.instance(iid)["State"]["Name"], "terminated");
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "Requires AWS CLI, Terraform, QEMU and the Debian cloud image"]
async fn terraform_capacity_aws_5() {
    terraform_lifecycle("5.100.0", false).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "Requires AWS CLI, Terraform, QEMU and the Debian cloud image"]
async fn terraform_capacity_aws_6() {
    terraform_lifecycle("6.74.0", false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "Requires independent EC2/Resource Groups binaries, AWS CLI and native QEMU"]
async fn independent_capacity_pool_admission_reconciliation_and_restart() {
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
    let group=groups.api("create-group",json!({"Name":"capacity-pool","Configuration":[{"Type":"AWS::EC2::CapacityReservationPool"},{"Type":"AWS::ResourceGroups::Generic","Parameters":[{"Name":"allowed-resource-types","Values":["AWS::EC2::CapacityReservation"]}]}]}))["Group"]["GroupArn"].clone();
    let subnet = ec2.api(
        "describe-subnets",
        json!({"Filters":[{"Name":"availability-zone","Values":["us-east-1a"]}]}),
    )["Subnets"][0]
        .clone();
    let sg = ec2.api(
        "create-security-group",
        json!({"GroupName":"pool-guest","Description":"HTTP","VpcId":subnet["VpcId"]}),
    )["GroupId"]
        .clone();
    ec2.api("authorize-security-group-ingress",json!({"GroupId":sg,"IpPermissions":[{"IpProtocol":"tcp","FromPort":8080,"ToPort":8080,"IpRanges":[{"CidrIp":"0.0.0.0/0"}]}]}));
    let unrelated=ec2.api("create-capacity-reservation",json!({"InstanceType":"t3.micro","InstancePlatform":"Linux/UNIX","AvailabilityZone":"us-east-1a","InstanceCount":1}))["CapacityReservation"]["CapacityReservationId"].clone();
    let mut run = json!({"MinCount":1,"MaxCount":1,"ImageId":"ami-00000000000000001","InstanceType":"t3.micro","UserData":user_data(),"NetworkInterfaces":[{"DeviceIndex":0,"SubnetId":subnet["SubnetId"],"Groups":[sg],"AssociatePublicIpAddress":true}],"CapacityReservationSpecification":{"CapacityReservationPreference":"capacity-reservations-only","CapacityReservationTarget":{"CapacityReservationResourceGroupArn":group}}});
    ec2.error("run-instances", run.clone(), "InsufficientInstanceCapacity");
    run["CapacityReservationSpecification"]["CapacityReservationPreference"] = json!("open");
    run["ClientToken"] = json!("pool-guest");
    let first = ec2.api("run-instances", run.clone())["Instances"][0].clone();
    let iid = &first["InstanceId"];
    assert_eq!(
        ec2.database()
            .query_row(
                "SELECT json_extract(attributes,'$.userData') FROM ec2_resources WHERE id=?1",
                [iid.as_str().unwrap()],
                |r| r.get::<_, String>(0)
            )
            .unwrap(),
        user_data()
    );
    assert!(first["CapacityReservationId"].is_null());
    let content = application(&ec2, &first).await;
    let r=ec2.api("create-capacity-reservation",json!({"InstanceType":"t3.micro","InstancePlatform":"Linux/UNIX","AvailabilityZone":"us-east-1a","InstanceCount":1,"InstanceMatchCriteria":"targeted"}))["CapacityReservation"].clone();
    let reservation = &r["CapacityReservationId"];
    assert_eq!(
        groups.api(
            "group-resources",
            json!({"Group":group,"ResourceArns":[r["CapacityReservationArn"]]})
        )["Succeeded"],
        json!([r["CapacityReservationArn"]])
    );
    assert_eq!(ec2.instance(iid)["CapacityReservationId"], *reservation);
    assert_eq!(ec2.capacity(reservation)["AvailableInstanceCount"], 0);
    assert_eq!(ec2.capacity(&unrelated)["AvailableInstanceCount"], 1);
    run["ClientToken"] = json!("exhausted");
    run["CapacityReservationSpecification"]["CapacityReservationPreference"] =
        json!("capacity-reservations-only");
    let template=ec2.api("create-launch-template",json!({"LaunchTemplateName":"pool","LaunchTemplateData":{"ImageId":run["ImageId"],"InstanceType":run["InstanceType"],"NetworkInterfaces":run["NetworkInterfaces"],"UserData":base64::engine::general_purpose::STANDARD.encode(user_data()),"CapacityReservationSpecification":run["CapacityReservationSpecification"]}}))["LaunchTemplate"]["LaunchTemplateId"].clone();
    ec2.error(
        "run-instances",
        json!({"MinCount":1,"MaxCount":1,"LaunchTemplate":{"LaunchTemplateId":template}}),
        "InsufficientInstanceCapacity",
    );
    ec2.api("stop-instances", json!({"InstanceIds":[iid],"Force":true}));
    groups.stop();
    ec2.error(
        "start-instances",
        json!({"InstanceIds":[iid]}),
        "InternalError",
    );
    assert_eq!(ec2.instance(iid)["State"]["Name"], "stopped");
    groups.start(false);
    ec2.api("start-instances", json!({"InstanceIds":[iid]}));
    assert_eq!(application(&ec2, &ec2.instance(iid)).await, content);
    ec2.stop();
    ec2.start(false);
    assert_eq!(application(&ec2, &ec2.instance(iid)).await, content);
    assert_eq!(ec2.instance(iid)["CapacityReservationId"], *reservation);
    assert_eq!(
        groups.api("list-group-resources", json!({"Group":group}))["Resources"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    groups.api("delete-group", json!({"Group":group}));
    assert_eq!(ec2.instance(iid)["CapacityReservationId"], *reservation);
    ec2.api("stop-instances", json!({"InstanceIds":[iid],"Force":true}));
    ec2.api("start-instances", json!({"InstanceIds":[iid]}));
    assert!(ec2.instance(iid)["CapacityReservationId"].is_null());
    assert_eq!(application(&ec2, &ec2.instance(iid)).await, content);
    ec2.api(
        "terminate-instances",
        json!({"InstanceIds":[iid],"Force":true}),
    );
    for id in [reservation, &unrelated] {
        ec2.api(
            "cancel-capacity-reservation",
            json!({"CapacityReservationId":id}),
        );
    }
    ec2.api(
        "delete-launch-template",
        json!({"LaunchTemplateId":template}),
    );
    ec2.api("delete-security-group", json!({"GroupId":sg}));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "Requires independent EC2/Resource Groups binaries, Terraform, AWS CLI and QEMU"]
async fn terraform_capacity_pool_aws_5() {
    terraform_lifecycle("5.100.0", true).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "Requires independent EC2/Resource Groups binaries, Terraform, AWS CLI and QEMU"]
async fn terraform_capacity_pool_aws_6() {
    terraform_lifecycle("6.74.0", true).await;
}

#[path = "ec2_capacity/fleet.rs"]
mod fleet;

#[path = "ec2_capacity/batch.rs"]
mod batch;

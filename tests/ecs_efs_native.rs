#![cfg(all(feature = "ecs", feature = "discovery"))]
use serde_json::{Value, json};
use std::{
    io::{BufRead, BufReader, Write},
    path::{Path, PathBuf},
    process::{Child, Command},
    time::{Duration, Instant},
};

struct Process(Child);
impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
struct Directory(PathBuf);
impl Drop for Directory {
    fn drop(&mut self) {
        // Quit only the VM created by this fixture, through its private socket.
        if let Ok(mut socket) =
            std::os::unix::net::UnixStream::connect(self.0.join("ecs/state.sqlite.ecs/qmp.sock"))
        {
            let _ = socket.set_read_timeout(Some(Duration::from_secs(3)));
            let mut reader = BufReader::new(socket.try_clone().unwrap());
            let mut line = String::new();
            let _ = reader.read_line(&mut line);
            for cmd in ["qmp_capabilities", "quit"] {
                let _ = writeln!(socket, "{}", json!({"execute":cmd}));
                loop {
                    line.clear();
                    if reader.read_line(&mut line).unwrap_or(0) == 0 {
                        break;
                    }
                    if line.contains("return") || line.contains("error") {
                        break;
                    }
                }
            }
        }
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
async fn start(root: &Path, service: &str, binary: &str, native: bool) -> (Process, String) {
    let dir = root.join(service);
    std::fs::create_dir_all(&dir).unwrap();
    let log = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(dir.join("server.log"))
        .unwrap();
    let mut cmd = Command::new(binary);
    cmd.args(["--bind", "127.0.0.1:0", "--data"])
        .arg(dir.join("state.sqlite"))
        .arg("--endpoint-file")
        .arg(dir.join("endpoint.json"))
        .arg("--service-endpoints")
        .arg(root.join("endpoints.json"))
        .env("AWS_MOCK_ECS_NATIVE", "false")
        .stdout(log.try_clone().unwrap())
        .stderr(log);
    if native {
        cmd.args([
            "--ecs-native",
            "--docker",
            "/nonexistent/ecs-efs-docker",
            "--qemu",
        ])
        .arg(std::env::var("AWS_MOCK_QEMU").unwrap())
        .arg("--qemu-img")
        .arg(std::env::var("AWS_MOCK_QEMU_IMG").unwrap())
        .arg("--ecs-image")
        .arg(std::env::var("AWS_MOCK_ECS_IMAGE").unwrap());
    }
    let mut process = Process(cmd.spawn().unwrap());
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        assert!(
            process.0.try_wait().unwrap().is_none(),
            "{}",
            std::fs::read_to_string(dir.join("server.log")).unwrap()
        );
        if let Ok(bytes) = std::fs::read(dir.join("endpoint.json")) {
            if let Ok(doc) = serde_json::from_slice::<Value>(&bytes) {
                if doc["pid"] == process.0.id() {
                    return (process, doc["services"][service].as_str().unwrap().into());
                }
            }
        }
        assert!(Instant::now() < deadline, "Service did not start");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}
fn publish(root: &Path, ecs: &str, efs: &str, sts: Option<&str>) {
    let mut doc = json!({"services":{"ecs":ecs,"efs":efs}});
    if let Some(sts) = sts {
        doc["services"]["sts"] = json!(sts);
    }
    std::fs::write(root.join("endpoints.new"), doc.to_string()).unwrap();
    std::fs::rename(root.join("endpoints.new"), root.join("endpoints.json")).unwrap();
}
fn client() -> reqwest::Client {
    reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap()
}
async fn ecs(endpoint: &str, action: &str, input: Value) -> Value {
    let response = client().post(endpoint).header("x-amz-target",format!("AmazonEC2ContainerServiceV20141113.{action}"))
        .header("content-type","application/x-amz-json-1.1")
        .header("authorization","AWS4-HMAC-SHA256 Credential=111111111111/19700101/us-east-1/ecs/aws4_request, SignedHeaders=host, Signature=local")
        .json(&input).send().await.unwrap();
    let status = response.status();
    let body: Value = response.json().await.unwrap();
    assert!(status.is_success(), "{action}: {body}");
    body
}
async fn efs(endpoint: &str, path: &str, input: Value) -> Value {
    let response=client().post(format!("{endpoint}/2015-02-01/{path}"))
        .header("authorization","AWS4-HMAC-SHA256 Credential=111111111111/19700101/us-east-1/elasticfilesystem/aws4_request, SignedHeaders=host, Signature=local")
        .json(&input).send().await.unwrap();
    let status = response.status();
    let body: Value = response.json().await.unwrap();
    assert!(status.is_success(), "{body}");
    body
}
async fn definition(
    endpoint: &str,
    name: &str,
    config: Option<Value>,
    script: &str,
    user: &str,
    readonly: bool,
) {
    let mut container = json!({"name":"app","image":"docker.io/library/alpine:3.21","memory":64,"stopTimeout":2,"user":user,"entryPoint":["/bin/sh","-c"],"command":[script]});
    let mut volumes = vec![];
    if let Some(config) = config {
        volumes.push(json!({"name":"data","efsVolumeConfiguration":config}));
        container["mountPoints"] =
            json!([{"sourceVolume":"data","containerPath":"/data","readOnly":readonly}]);
    }
    ecs(endpoint,"RegisterTaskDefinition",json!({"family":name,"networkMode":"bridge","volumes":volumes,"containerDefinitions":[container]})).await;
}
async fn run(endpoint: &str, family: &str) -> String {
    ecs(
        endpoint,
        "RunTask",
        json!({"cluster":"app","taskDefinition":family}),
    )
    .await["tasks"][0]["taskArn"]
        .as_str()
        .unwrap()
        .into()
}
async fn state(endpoint: &str, arn: &str) -> Value {
    ecs(
        endpoint,
        "DescribeTasks",
        json!({"cluster":"app","tasks":[arn]}),
    )
    .await["tasks"][0]
        .clone()
}
async fn wait(endpoint: &str, arn: &str, expected: &str) -> Value {
    let deadline = Instant::now() + Duration::from_secs(900);
    loop {
        let task = state(endpoint, arn).await;
        if task["lastStatus"] == expected {
            return task;
        }
        assert!(task["lastStatus"] != "STOPPED", "{task}");
        assert!(Instant::now() < deadline, "Task timed out: {task}");
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}
async fn workload(endpoint: &str, family: &str) {
    println!("Running EFS workload {family}");
    let arn = run(endpoint, family).await;
    let task = wait(endpoint, &arn, "STOPPED").await;
    assert_eq!(task["containers"][0]["exitCode"], 0, "{task}");
}
fn db(root: &Path) -> rusqlite::Connection {
    rusqlite::Connection::open(root.join("ecs/state.sqlite")).unwrap()
}
async fn wait_sql(root: &Path, sql: &str) {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        if db(root)
            .query_row(sql, [], |r| r.get::<_, bool>(0))
            .unwrap()
        {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "SQL condition not reached: {sql}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}
fn engine(root: &Path, arguments: &[&str]) -> String {
    let runtime = root.join("ecs/state.sqlite.ecs");
    let info: Value =
        serde_json::from_slice(&std::fs::read(runtime.join("runtime.json")).unwrap()).unwrap();
    let script = format!(
        "podman {}",
        arguments
            .iter()
            .map(|a| format!("'{}'", a.replace('\'', "'\"'\"'")))
            .collect::<Vec<_>>()
            .join(" ")
    );
    let output = Command::new("ssh")
        .args(["-T", "-i"])
        .arg(runtime.join("key"))
        .args([
            "-p",
            &info["ssh"].to_string(),
            "-o",
            "BatchMode=yes",
            "-o",
            "ConnectTimeout=3",
            "-o",
            "StrictHostKeyChecking=accept-new",
            "-o",
        ])
        .arg(format!(
            "UserKnownHostsFile={}",
            runtime.join("known_hosts").display()
        ))
        .arg("root@127.0.0.1")
        .arg(script)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap()
}
fn terraform(work: &Path, args: &[&str], variables: &[String]) -> String {
    let executable = std::env::current_dir().unwrap().join(".tools/terraform");
    let mut command = Command::new(executable);
    command
        .current_dir(work)
        .arg(args[0])
        .env("TMPDIR", work.parent().unwrap().join("s"));
    if matches!(args[0], "init" | "apply" | "plan" | "import" | "destroy") {
        command.args(["-input=false", "-no-color"]);
        if args[0] != "init" {
            command.args(variables);
        }
    }
    let output = command.args(&args[1..]).output().unwrap();
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(output.status.success(), "terraform {args:?}: {text}");
    text
}
async fn terraform_lifecycle(
    root: &Path,
    endpoint: &str,
    efs_endpoint: &str,
    ecs_bin: &str,
    efs_bin: &str,
    ecs_process: &mut Process,
    efs_process: &mut Process,
) {
    std::fs::create_dir_all(root.join("s")).unwrap();
    for version in ["5.100.0", "6.74.0"] {
        println!("Terraform EFS/ECS lifecycle with AWS provider {version}");
        let work = root.join(format!("tf-{version}"));
        std::fs::create_dir_all(&work).unwrap();
        let template = std::fs::read_to_string("tests/terraform/ecs-efs/main.tf").unwrap();
        std::fs::write(
            work.join("main.tf"),
            template.replace("= 6.74.0", &format!("= {version}")),
        )
        .unwrap();
        std::fs::copy(
            format!("tests/terraform/provider-compatibility/{version}.lock.hcl"),
            work.join(".terraform.lock.hcl"),
        )
        .unwrap();
        let mut variables = vec![format!(
            "-var=service_endpoints={}",
            root.join("endpoints.json").display()
        )];
        terraform(&work, &["init", "-lockfile=readonly"], &variables);
        terraform(&work, &["apply", "-auto-approve"], &variables);
        let output: Value =
            serde_json::from_str(&terraform(&work, &["output", "-json"], &variables)).unwrap();
        workload(endpoint, "terraform-efs").await;
        assert!(
            terraform(&work, &["plan", "-detailed-exitcode"], &variables).contains("No changes")
        );
        for (resource, key) in [
            ("aws_efs_file_system.app", "filesystem"),
            ("aws_efs_access_point.app", "access"),
            ("aws_ecs_task_definition.app", "definition"),
        ] {
            terraform(&work, &["state", "rm", resource], &variables);
            terraform(
                &work,
                &["import", resource, output[key]["value"].as_str().unwrap()],
                &variables,
            );
        }
        assert!(
            terraform(&work, &["plan", "-detailed-exitcode"], &variables).contains("No changes")
        );
        variables.push("-var=revision=two".into());
        terraform(&work, &["apply", "-auto-approve"], &variables);
        workload(endpoint, "terraform-efs").await;
        ecs_process.0.kill().unwrap();
        ecs_process.0.wait().unwrap();
        efs_process.0.kill().unwrap();
        efs_process.0.wait().unwrap();
        let (next, published) = start(root, "efs", efs_bin, false).await;
        *efs_process = next;
        assert_eq!(published, efs_endpoint);
        let (next, published) = start(root, "ecs", ecs_bin, true).await;
        *ecs_process = next;
        assert_eq!(published, endpoint);
        workload(endpoint, "terraform-efs").await;
        assert!(
            terraform(&work, &["plan", "-detailed-exitcode"], &variables).contains("No changes")
        );
        terraform(&work, &["destroy", "-auto-approve"], &variables);
    }
}
#[tokio::test]
#[ignore = "Requires standalone ECS/EFS/STS binaries, QEMU, Debian image and .tools/terraform; no Docker"]
async fn shared_files_permissions_isolation_outages_and_restart_without_docker() {
    let root = Directory(std::env::current_dir().unwrap().join(".work").join(format!(
        "ee-{}",
        &uuid::Uuid::new_v4().simple().to_string()[..12]
    )));
    std::fs::create_dir_all(&root.0).unwrap();
    let ecs_bin = std::env::var("AWS_MOCK_ECS_BINARY").unwrap();
    let efs_bin = std::env::var("AWS_MOCK_EFS_BINARY").unwrap();
    let (mut efs_process, efs_endpoint) = start(&root.0, "efs", &efs_bin, false).await;
    let (mut ecs_process, endpoint) = start(&root.0, "ecs", &ecs_bin, true).await;
    let sts_bin = std::env::var("AWS_MOCK_STS_BINARY").unwrap();
    let (sts_process, sts_endpoint) = start(&root.0, "sts", &sts_bin, false).await;
    publish(&root.0, &endpoint, &efs_endpoint, Some(&sts_endpoint));
    ecs(&endpoint, "CreateCluster", json!({"clusterName":"app"})).await;
    definition(&endpoint, "keeper", None, "exec sleep infinity", "0", false).await;
    let keeper = run(&endpoint, "keeper").await;
    println!("Booting native ECS runtime");
    wait(&endpoint, &keeper, "RUNNING").await;
    let fs = efs(
        &efs_endpoint,
        "file-systems",
        json!({"CreationToken":"shared"}),
    )
    .await;
    let id = &fs["FileSystemId"];
    let ap=efs(&efs_endpoint,"access-points",json!({"FileSystemId":id,"ClientToken":"ap","PosixUser":{"Uid":2000,"Gid":2000,"SecondaryGids":[2001]},"RootDirectory":{"Path":"/team-a","CreationInfo":{"OwnerUid":2000,"OwnerGid":2000,"Permissions":"2770"}}})).await;
    let access = json!({"fileSystemId":id,"transitEncryption":"ENABLED","authorizationConfig":{"accessPointId":ap["AccessPointId"]}});
    let a = json!({"fileSystemId":id,"rootDirectory":"/team-a"});
    definition(
        &endpoint,
        "writer",
        Some(a.clone()),
        "echo preserved > /data/value",
        "0",
        false,
    )
    .await;
    workload(&endpoint, "writer").await;
    definition(
        &endpoint,
        "reader",
        Some(json!({"fileSystemId":id,"rootDirectory":"//team-a///"})),
        "grep -qx preserved /data/value && ! touch /data/forbidden",
        "0",
        true,
    )
    .await;
    workload(&endpoint, "reader").await;
    definition(
        &endpoint,
        "isolated",
        Some(json!({"fileSystemId":id,"rootDirectory":"/team-b"})),
        "test ! -e /data/value && echo other > /data/other",
        "0",
        false,
    )
    .await;
    workload(&endpoint, "isolated").await;
    definition(&endpoint,"ap-writer",Some(access.clone()),"test ! -e /data/value && test \"$(stat -c '%u:%g %a' /data)\" = '2000:2000 2770' && id -G | grep -w 2001 && mkdir /data/sub && echo access > /data/sub/value","3000:3000",false).await;
    workload(&endpoint, "ap-writer").await;
    definition(
        &endpoint,
        "ap-reader",
        Some(access.clone()),
        "grep -qx access /data/sub/value && test \"$(stat -c '%g' /data/sub)\" = 2000",
        "4000:4000",
        false,
    )
    .await;
    workload(&endpoint, "ap-reader").await;
    // Source outage must not be mistaken for a missing filesystem. Admission and
    // unrelated API calls remain responsive while preparation retries.
    drop(efs_process);
    let pending = run(&endpoint, "reader").await;
    tokio::time::sleep(Duration::from_secs(6)).await;
    assert_eq!(state(&endpoint, &pending).await["lastStatus"], "PENDING");
    let cancelled = run(&endpoint, "reader").await;
    ecs(
        &endpoint,
        "StopTask",
        json!({"cluster":"app","task":cancelled}),
    )
    .await;
    wait(&endpoint, &cancelled, "STOPPED").await;
    (efs_process, _) = start(&root.0, "efs", &efs_bin, false).await;
    let task = wait(&endpoint, &pending, "STOPPED").await;
    assert_eq!(task["containers"][0]["exitCode"], 0, "{task}");
    // A failed root checkpoint retains the finished helper. Recovery cannot
    // duplicate a task or lose the successfully initialized volume.
    let ap2=efs(&efs_endpoint,"access-points",json!({"FileSystemId":id,"ClientToken":"ap2","PosixUser":{"Uid":2000,"Gid":2000},"RootDirectory":{"Path":"/second","CreationInfo":{"OwnerUid":2000,"OwnerGid":2000,"Permissions":"770"}}})).await;
    definition(&endpoint,"checkpoint",Some(json!({"fileSystemId":id,"transitEncryption":"ENABLED","authorizationConfig":{"accessPointId":ap2["AccessPointId"]}})),"echo once >> /data/once && test \"$(wc -l < /data/once)\" = 1","3000:3000",false).await;
    db(&root.0).execute_batch("CREATE TRIGGER fail_efs_checkpoint BEFORE INSERT ON ecs_efs_volumes BEGIN SELECT RAISE(FAIL,'injected EFS checkpoint failure'); END;").unwrap();
    let blocked = run(&endpoint, "checkpoint").await;
    let deadline = Instant::now() + Duration::from_secs(90);
    loop {
        if std::fs::read_to_string(root.0.join("ecs/server.log"))
            .unwrap()
            .contains("injected EFS checkpoint failure")
        {
            break;
        }
        assert!(Instant::now() < deadline, "Checkpoint failure not reached");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert_eq!(state(&endpoint, &blocked).await["lastStatus"], "PENDING");
    ecs_process.0.kill().unwrap();
    ecs_process.0.wait().unwrap();
    db(&root.0)
        .execute_batch("DROP TRIGGER fail_efs_checkpoint;")
        .unwrap();
    (ecs_process, _) = start(&root.0, "ecs", &ecs_bin, true).await;
    let task = wait(&endpoint, &blocked, "STOPPED").await;
    assert_eq!(task["containers"][0]["exitCode"], 0, "{task}");
    workload(&endpoint, "ap-reader").await;
    workload(&endpoint, "reader").await;
    // New definitions still need the filesystem, even when the backing volume
    // exists. An access point from another filesystem must fail before mounting.
    definition(
        &endpoint,
        "missing",
        Some(json!({"fileSystemId":"fs-missing"})),
        "exit 0",
        "0",
        false,
    )
    .await;
    let missing = run(&endpoint, "missing").await;
    assert_eq!(
        wait(&endpoint, &missing, "STOPPED").await["stopCode"],
        "TaskFailedToStart"
    );
    let other = efs(
        &efs_endpoint,
        "file-systems",
        json!({"CreationToken":"other"}),
    )
    .await;
    definition(&endpoint,"mismatched",Some(json!({"fileSystemId":other["FileSystemId"],"transitEncryption":"ENABLED","authorizationConfig":{"accessPointId":ap["AccessPointId"]}})),"exit 0","0",false).await;
    let bad = run(&endpoint, "mismatched").await;
    assert_eq!(
        wait(&endpoint, &bad, "STOPPED").await["stopCode"],
        "TaskFailedToStart"
    );
    ecs(
        &endpoint,
        "StopTask",
        json!({"cluster":"app","task":keeper}),
    )
    .await;
    wait(&endpoint, &keeper, "STOPPED").await;
    wait_sql(
        &root.0,
        "SELECT count(*)=0 FROM ecs_tasks WHERE json_extract(internal,'$.cleaned')=0",
    )
    .await;
    assert_eq!(
        db(&root.0)
            .query_row("SELECT count(*) FROM ecs_efs_volumes", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        4
    );
    terraform_lifecycle(
        &root.0,
        &endpoint,
        &efs_endpoint,
        &ecs_bin,
        &efs_bin,
        &mut ecs_process,
        &mut efs_process,
    )
    .await;
    drop(ecs_process);
    drop(efs_process);
    drop(sts_process);
}

#[tokio::test]
#[ignore = "Requires standalone ECS/EFS binaries, QEMU and Debian image; no Docker"]
async fn large_posix_ids_and_failed_helper_cleanup_without_docker() {
    let root = Directory(std::env::current_dir().unwrap().join(".work").join(format!(
        "ee-{}",
        &uuid::Uuid::new_v4().simple().to_string()[..12]
    )));
    std::fs::create_dir_all(&root.0).unwrap();
    let ecs_bin = std::env::var("AWS_MOCK_ECS_BINARY").unwrap();
    let efs_bin = std::env::var("AWS_MOCK_EFS_BINARY").unwrap();
    let (efs_process, efs_endpoint) = start(&root.0, "efs", &efs_bin, false).await;
    let (ecs_process, endpoint) = start(&root.0, "ecs", &ecs_bin, true).await;
    publish(&root.0, &endpoint, &efs_endpoint, None);
    ecs(&endpoint, "CreateCluster", json!({"clusterName":"app"})).await;
    definition(&endpoint, "keeper", None, "exec sleep infinity", "0", false).await;
    let keeper = run(&endpoint, "keeper").await;
    println!("Booting native runtime for POSIX edge cases");
    wait(&endpoint, &keeper, "RUNNING").await;
    let fs = efs(
        &efs_endpoint,
        "file-systems",
        json!({"CreationToken":"ids"}),
    )
    .await;
    let id = &fs["FileSystemId"];
    for (token, uid, succeeds) in [
        ("large-owner", 4294967294u64, true),
        ("unrepresentable-owner", 4294967295u64, false),
    ] {
        let ap=efs(&efs_endpoint,"access-points",json!({"FileSystemId":id,"ClientToken":token,"PosixUser":{"Uid":2000,"Gid":2000},"RootDirectory":{"Path":"/ids","CreationInfo":{"OwnerUid":uid,"OwnerGid":2000,"Permissions":"770"}}})).await;
        definition(&endpoint,token,Some(json!({"fileSystemId":id,"transitEncryption":"ENABLED","authorizationConfig":{"accessPointId":ap["AccessPointId"]}})),&format!("test \"$(stat -c %u /data)\" = {uid} && echo retained > /data/value"),"3000:3000",false).await;
        let arn = run(&endpoint, token).await;
        let task = wait(&endpoint, &arn, "STOPPED").await;
        if succeeds {
            assert_eq!(task["containers"][0]["exitCode"], 0, "{task}");
        } else {
            assert_eq!(task["stopCode"], "TaskFailedToStart", "{task}");
        }
        let raw: String = db(&root.0)
            .query_row("SELECT internal FROM ecs_tasks WHERE arn=?1", [&arn], |r| {
                r.get(0)
            })
            .unwrap();
        let internal: Value = serde_json::from_str(&raw).unwrap();
        let name = internal["efsVolumes"]["data"]["name"].as_str().unwrap();
        assert!(
            engine(
                &root.0,
                &[
                    "ps",
                    "-aq",
                    "--filter",
                    &format!("label=aws-emulated.ecs.efs={name}")
                ]
            )
            .trim()
            .is_empty()
        );
        assert!(
            !engine(&root.0, &["volume", "inspect", name])
                .trim()
                .is_empty()
        );
    }

    assert_eq!(
        db(&root.0)
            .query_row("SELECT count(*) FROM ecs_efs_volumes", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        1
    );
    ecs(
        &endpoint,
        "StopTask",
        json!({"cluster":"app","task":keeper}),
    )
    .await;
    wait(&endpoint, &keeper, "STOPPED").await;
    drop(ecs_process);
    drop(efs_process);
}

#[tokio::test]
#[ignore = "Requires standalone ECS/EFS/STS binaries and .tools/terraform"]
async fn terraform_6_import_uses_discovered_account_identity() {
    let root = Directory(std::env::current_dir().unwrap().join(".work").join(format!(
        "ee-{}",
        &uuid::Uuid::new_v4().simple().to_string()[..12]
    )));
    std::fs::create_dir_all(root.0.join("s")).unwrap();
    let (ecs_process, endpoint) = start(
        &root.0,
        "ecs",
        &std::env::var("AWS_MOCK_ECS_BINARY").unwrap(),
        false,
    )
    .await;
    let (efs_process, efs_endpoint) = start(
        &root.0,
        "efs",
        &std::env::var("AWS_MOCK_EFS_BINARY").unwrap(),
        false,
    )
    .await;
    let (sts_process, sts_endpoint) = start(
        &root.0,
        "sts",
        &std::env::var("AWS_MOCK_STS_BINARY").unwrap(),
        false,
    )
    .await;
    publish(&root.0, &endpoint, &efs_endpoint, Some(&sts_endpoint));
    let work = root.0.join("terraform");
    std::fs::create_dir_all(&work).unwrap();
    let template = std::fs::read_to_string("tests/terraform/ecs-efs/main.tf").unwrap();
    std::fs::write(
        work.join("main.tf"),
        template.replace(
            "provider \"aws\" {",
            "provider \"aws\" {\n  skip_requesting_account_id = true",
        ),
    )
    .unwrap();
    std::fs::copy(
        "tests/terraform/provider-compatibility/6.74.0.lock.hcl",
        work.join(".terraform.lock.hcl"),
    )
    .unwrap();
    let variables = vec![format!(
        "-var=service_endpoints={}",
        root.0.join("endpoints.json").display()
    )];
    terraform(&work, &["init", "-lockfile=readonly"], &variables);
    terraform(&work, &["apply", "-auto-approve"], &variables);
    let outputs: Value =
        serde_json::from_str(&terraform(&work, &["output", "-json"], &variables)).unwrap();
    let arn = outputs["definition"]["value"].as_str().unwrap();
    assert_eq!(
        ecs(
            &endpoint,
            "DescribeTaskDefinition",
            json!({"taskDefinition":arn})
        )
        .await["taskDefinition"]["status"],
        "ACTIVE"
    );
    terraform(
        &work,
        &["state", "rm", "aws_ecs_task_definition.app"],
        &variables,
    );
    let failed = Command::new(std::env::current_dir().unwrap().join(".tools/terraform"))
        .current_dir(&work)
        .env("TMPDIR", root.0.join("s"))
        .args(["import", "-input=false", "-no-color"])
        .args(&variables)
        .args(["aws_ecs_task_definition.app", arn])
        .output()
        .unwrap();
    assert!(!failed.status.success());
    assert!(
        String::from_utf8_lossy(&failed.stderr)
            .contains("Cannot import non-existent remote object")
    );
    // 6.74.0 reconstructs the imported ARN from its discovered account. Keeping
    // STS enabled supplies that account without changing the resource itself.
    std::fs::write(work.join("main.tf"), template).unwrap();
    terraform(
        &work,
        &["import", "aws_ecs_task_definition.app", arn],
        &variables,
    );
    assert!(terraform(&work, &["plan", "-detailed-exitcode"], &variables).contains("No changes"));
    terraform(&work, &["destroy", "-auto-approve"], &variables);
    drop(ecs_process);
    drop(efs_process);
    drop(sts_process);
}

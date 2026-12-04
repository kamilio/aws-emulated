#![cfg(feature = "efs")]
use serde_json::Value;
use std::{
    path::{Path, PathBuf},
    process::{Child, Command},
    time::{Duration, Instant},
};
struct Directory(PathBuf);
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
struct Process(Child);
impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
fn launch(binary: &str, ec2: &str, dir: &Path) -> Process {
    let log = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(dir.join("server.log"))
        .unwrap();
    let mut child = Process(
        Command::new(binary)
            .args([
                "stack",
                "--service",
                &format!("efs={binary}"),
                "--service",
                &format!("ec2={ec2}"),
                "--data-dir",
            ])
            .arg(dir.join("stack"))
            .stdout(log.try_clone().unwrap())
            .stderr(log)
            .spawn()
            .unwrap(),
    );
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        assert!(
            child.0.try_wait().unwrap().is_none(),
            "{}",
            std::fs::read_to_string(dir.join("server.log")).unwrap()
        );
        if std::fs::read(dir.join("stack/endpoints.json"))
            .ok()
            .and_then(|s| serde_json::from_slice::<Value>(&s).ok())
            .is_some_and(|v| v["services"]["efs"].is_string())
        {
            break;
        }
        assert!(Instant::now() < deadline, "launcher did not publish EFS");
        std::thread::sleep(Duration::from_millis(50));
    }
    child
}
fn terraform(binary: &Path, work: &Path, args: &[&str], variables: &[String]) -> String {
    let mut command = Command::new(binary);
    command.current_dir(work).arg(args[0]);
    if matches!(args[0], "init" | "apply" | "plan" | "import" | "destroy") {
        command.args(["-input=false", "-no-color"]);
        if args[0] != "init" {
            command.args(variables);
        }
    }
    let output = command
        .args(&args[1..])
        .env("TMPDIR", work.parent().unwrap().join("s"))
        .output()
        .unwrap();
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(output.status.success(), "terraform {args:?}: {text}");
    text
}
#[test]
#[ignore = "Requires AWS_MOCK_EFS_BINARY built with cli,efs, AWS_MOCK_EC2_BINARY built with cli,ec2, and .tools/terraform"]
fn standalone_terraform_import_update_restart_and_destroy() {
    let binary = std::env::var("AWS_MOCK_EFS_BINARY").unwrap();
    let ec2 = std::env::var("AWS_MOCK_EC2_BINARY").unwrap();
    let terraform_binary = std::env::current_dir().unwrap().join(".tools/terraform");
    for version in ["5.100.0", "6.74.0"] {
        let dir = Directory(
            std::env::current_dir()
                .unwrap()
                .join(".work")
                .join(format!("efs-tf-{}", uuid::Uuid::new_v4().simple())),
        );
        std::fs::create_dir_all(&dir.0).unwrap();
        let work = dir.0.join("terraform");
        std::fs::create_dir_all(&work).unwrap();
        std::fs::create_dir_all(work.parent().unwrap().join("s")).unwrap();
        let template = std::fs::read_to_string("tests/terraform/efs/main.tf").unwrap();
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
        let mut process = launch(&binary, &ec2, &dir.0);
        let discovery = dir.0.join("stack/endpoints.json");
        let published: Value = serde_json::from_slice(&std::fs::read(&discovery).unwrap()).unwrap();
        let mut variables = vec![format!("-var=service_endpoints={}", discovery.display())];
        let run = |args: &[&str], variables: &[String]| {
            terraform(&terraform_binary, &work, args, variables)
        };
        run(&["init", "-lockfile=readonly"], &variables);
        run(&["apply", "-auto-approve"], &variables);
        let outputs: Value = serde_json::from_str(&run(&["output", "-json"], &variables)).unwrap();
        assert!(run(&["plan", "-detailed-exitcode"], &variables).contains("No changes"));
        for (resource, key) in [
            ("aws_efs_file_system.app", "filesystem"),
            ("aws_efs_mount_target.app", "mount"),
            ("aws_efs_access_point.app", "access"),
            ("aws_efs_backup_policy.app", "filesystem"),
            ("aws_efs_file_system_policy.app", "filesystem"),
        ] {
            run(&["state", "rm", resource], &variables);
            run(
                &["import", resource, outputs[key]["value"].as_str().unwrap()],
                &variables,
            );
            assert!(run(&["plan", "-detailed-exitcode"], &variables).contains("No changes"));
        }
        variables.extend([
            "-var=revision=two".into(),
            "-var=throughput=provisioned".into(),
            "-var=protection=DISABLED".into(),
        ]);
        run(&["apply", "-auto-approve"], &variables);
        assert!(run(&["plan", "-detailed-exitcode"], &variables).contains("No changes"));
        drop(process);
        // The child receives the supervisor's death signal; wait until its database lock is released.
        std::thread::sleep(Duration::from_millis(200));
        std::fs::remove_file(&discovery).unwrap();
        process = launch(&binary, &ec2, &dir.0);
        assert_eq!(
            serde_json::from_slice::<Value>(&std::fs::read(&discovery).unwrap()).unwrap()["services"],
            published["services"]
        );
        assert!(run(&["plan", "-detailed-exitcode"], &variables).contains("No changes"));
        let database = dir.0.join("stack/efs/state.sqlite");
        let db = rusqlite::Connection::open_with_flags(
            &database,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        let document: String = db.query_row("SELECT document FROM efs_resources WHERE account='111111111111' AND region='us-east-1' AND id=?1", [outputs["filesystem"]["value"].as_str().unwrap()], |r| r.get(0)).unwrap();
        let fs: Value = serde_json::from_str(&document).unwrap();
        assert_eq!(fs["NumberOfMountTargets"], 1);
        assert_eq!(fs["ThroughputMode"], "provisioned");
        run(&["destroy", "-auto-approve"], &variables);
        assert_eq!(
            db.query_row("SELECT count(*) FROM efs_resources", [], |r| r
                .get::<_, i64>(0))
                .unwrap(),
            0
        );
        drop(db);
        drop(process);
        println!(
            "EFS provider {version}: apply, five imports, update, independent restart, unchanged plans and destroy passed"
        );
    }
}

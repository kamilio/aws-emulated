#![cfg(all(feature = "ecs", feature = "logs"))]
use aws_mock::{Context, Store, ecs};
use serde_json::{Value, json};
use std::{
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant},
};

struct Fixture {
    tasks: ecs::Tasks,
    store: Arc<Store>,
    root: PathBuf,
    ctx: Context,
}
impl Fixture {
    fn new() -> Self {
        let root = std::env::current_dir()
            .unwrap()
            .join(".work")
            .join(format!("ecs-local-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&root).unwrap();
        let store = Arc::new(Store::open(&root.join("state.sqlite")).unwrap());
        std::fs::write(root.join("images.json"),json!({"test:local":{"entryPoint":["/bin/sh"],"workingDirectory":root},"missing:local":{"entryPoint":["/missing/local-executable"],"workingDirectory":root},"args:local":{"entryPoint":["/bin/sh","-c","printf manifest"],"workingDirectory":root}}).to_string()).unwrap();
        let tasks = ecs::Tasks::new(
            store.clone(),
            "/nonexistent/docker".into(),
            &root.join("state.sqlite"),
        )
        .unwrap()
        .local(&root.join("state.sqlite"), &root.join("images.json"))
        .unwrap();
        let ctx = Context {
            account: "123456789012".into(),
            region: "us-east-1".into(),
            endpoint: "http://127.0.0.1:4566".into(),
            identity: None,
            access_key: String::new(),
        };
        ecs::handle(
            &store,
            &ctx,
            "CreateCluster",
            &json!({"clusterName":"local"}),
        )
        .unwrap();
        Self {
            tasks,
            store,
            root,
            ctx,
        }
    }
    fn definition(&self, image: &str, script: &str) -> Value {
        ecs::handle(&self.store,&self.ctx,"RegisterTaskDefinition",&json!({"family":"fixture","networkMode":"host","containerDefinitions":[{"name":"main","image":image,"command":["-ec",script],"stopTimeout":1}]})).unwrap()["taskDefinition"]["taskDefinitionArn"].clone()
    }
    fn run(&self, definition: Value, extra: Value) -> Value {
        let mut input = json!({"cluster":"local","taskDefinition":definition,"clientToken":uuid::Uuid::new_v4().to_string()});
        for (key, value) in extra.as_object().unwrap() {
            input[key] = value.clone();
        }
        self.tasks.handle(&self.ctx, "RunTask", &input).unwrap()["tasks"][0].clone()
    }
    fn read(&self, task: &Value) -> Value {
        self.tasks
            .handle(
                &self.ctx,
                "DescribeTasks",
                &json!({"cluster":"local","tasks":[task["taskArn"]]}),
            )
            .unwrap()["tasks"][0]
            .clone()
    }
    async fn stopped(&self, task: &Value) -> Value {
        let deadline = Instant::now() + Duration::from_secs(8);
        loop {
            self.tasks.tick().await.unwrap();
            let value = self.read(task);
            if value["lastStatus"] == "STOPPED" {
                return value;
            }
            assert!(Instant::now() < deadline, "task did not stop: {value}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
    fn events(&self, task: &Value) -> Vec<Value> {
        self.events_for(task, "main")
    }
    fn events_for(&self, task: &Value, name: &str) -> Vec<Value> {
        let id = task["taskArn"]
            .as_str()
            .unwrap()
            .rsplit('/')
            .next()
            .unwrap();
        aws_mock::logs::handle(
            &self.store,
            &self.ctx,
            "GetLogEvents",
            &json!({"logGroupName":"/aws/ecs/fixture","logStreamName":format!("ecs/{name}/{id}")}),
        )
        .unwrap()["events"]
            .as_array()
            .unwrap()
            .clone()
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

#[tokio::test]
async fn local_success_failure_overrides_shared_files_and_logs() {
    let fixture = Fixture::new();
    // A worker sees explicit env only, and neither HOME nor credentials from its parent.
    let first=fixture.run(fixture.definition("test:local","test -z \"$CAAS_ARTIFACTORY_READER_PASSWORD\"; test -z \"$AWS_SECRET_ACCESS_KEY\"; test \"$HOME\" != /home/kjopek; printf '%s' \"$VALUE\" > shared; printf 'one\\ntwo'; exit 7"),json!({"overrides":{"containerOverrides":[{"name":"main","environment":[{"name":"VALUE","value":"persisted"}]}]}}));
    let end = fixture.stopped(&first).await;
    assert_eq!(end["containers"][0]["exitCode"], 7);
    assert_eq!(
        fixture
            .events(&first)
            .iter()
            .map(|e| e["message"].as_str().unwrap())
            .collect::<Vec<_>>(),
        vec!["one", "two"]
    );
    let next=fixture.run(fixture.definition("test:local","exit 42"),json!({"overrides":{"containerOverrides":[{"name":"main","command":["-ec","test \"$(cat shared)\" = persisted; printf done"]}]}}));
    assert_eq!(fixture.stopped(&next).await["containers"][0]["exitCode"], 0);
    assert_eq!(fixture.events(&next)[0]["message"], "done");
    assert_eq!(
        std::fs::read_dir(fixture.root.join("state.sqlite.ecs-local"))
            .unwrap()
            .count(),
        0
    );
}

#[tokio::test]
async fn local_task_working_directory_overrides_the_image_without_fallback() {
    let fixture = Fixture::new();
    let directory = fixture.root.join("packaged worker's files");
    std::fs::create_dir(&directory).unwrap();
    let definition = |working_directory: Value| {
        ecs::handle(
            &fixture.store,
            &fixture.ctx,
            "RegisterTaskDefinition",
            &json!({
                "family":"fixture", "networkMode":"host", "containerDefinitions":[{
                    "name":"main", "image":"test:local", "workingDirectory":working_directory,
                    "command":["-ec", "pwd; printf received > receipt"], "stopTimeout":1
                }]
            }),
        )
        .unwrap()["taskDefinition"]["taskDefinitionArn"]
            .clone()
    };
    for (working_directory, expected) in
        [(json!(directory), &directory), (Value::Null, &fixture.root)]
    {
        let task = fixture.run(definition(working_directory), json!({}));
        assert_eq!(fixture.stopped(&task).await["containers"][0]["exitCode"], 0);
        assert_eq!(fixture.events(&task)[0]["message"], json!(expected));
        assert_eq!(
            std::fs::read_to_string(expected.join("receipt")).unwrap(),
            "received"
        );
        std::fs::remove_file(expected.join("receipt")).unwrap();
    }
    let file = fixture.root.join("not-a-directory");
    std::fs::write(&file, "file").unwrap();
    for invalid in [
        json!(""),
        json!("relative"),
        json!(true),
        json!([]),
        json!(file),
        json!(fixture.root.join("missing")),
    ] {
        let error = fixture
            .tasks
            .handle(
                &fixture.ctx,
                "RunTask",
                &json!({
                    "cluster":"local", "taskDefinition":definition(invalid)
                }),
            )
            .unwrap_err();
        assert!(error.message.contains("workingDirectory"), "{error:?}");
    }
    // A directory lost between admission and execution must fail, not run in
    // the image's default directory and write into a different installation.
    let pending = fixture.run(definition(json!(directory)), json!({}));
    std::fs::remove_dir(&directory).unwrap();
    let end = fixture.stopped(&pending).await;
    assert_eq!(end["stopCode"], "TaskFailedToStart");
    assert!(end["containers"][0].get("exitCode").is_none());
    assert!(!fixture.root.join("receipt").exists());
    assert_eq!(
        std::fs::read_dir(fixture.root.join("state.sqlite.ecs-local"))
            .unwrap()
            .count(),
        0
    );
}

#[tokio::test]
async fn local_cancellation_kills_descendants_without_blocking_other_tasks() {
    let fixture = Fixture::new();
    let task = fixture.run(
        fixture.definition(
            "test:local",
            "trap '' TERM; sleep 60 & echo $! > descendant; wait",
        ),
        json!({}),
    );
    fixture.tasks.tick().await.unwrap();
    for _ in 0..100 {
        if fixture.root.join("descendant").exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let pid = std::fs::read_to_string(fixture.root.join("descendant")).unwrap();
    fixture
        .tasks
        .handle(
            &fixture.ctx,
            "StopTask",
            &json!({"cluster":"local","task":task["taskArn"],"reason":"fixture cancellation"}),
        )
        .unwrap();
    let other = fixture.run(fixture.definition("test:local", "printf other"), json!({}));
    assert_eq!(
        fixture.stopped(&other).await["containers"][0]["exitCode"],
        0
    );
    let end = fixture.stopped(&task).await;
    assert_eq!(end["containers"][0]["exitCode"], 137);
    assert_eq!(end["stopCode"], "UserInitiated");
    assert_eq!(end["stoppedReason"], "fixture cancellation");
    tokio::time::sleep(Duration::from_millis(50)).await;
    if let Ok(stat) = std::fs::read_to_string(format!("/proc/{}/stat", pid.trim())) {
        assert_eq!(
            stat.rsplit_once(") ").unwrap().1.split_whitespace().next(),
            Some("Z")
        );
    }
}

#[tokio::test]
async fn local_completion_cancellation_and_restart_clean_child_process_groups() {
    for mode in ["complete", "cancel", "restart"] {
        let mut fixture = Fixture::new();
        let tail = if mode == "complete" { "" } else { "; wait" };
        let task = fixture.run(
            fixture.definition("test:local", &format!("exec /bin/bash -c 'set -m; trap \"\" TERM; sleep 60 & echo $! > descendant{tail}'")),
            json!({}),
        );
        fixture.tasks.tick().await.unwrap();
        for _ in 0..100 {
            if fixture.root.join("descendant").exists() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let pid: i32 = std::fs::read_to_string(fixture.root.join("descendant"))
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        let mut previous = None;
        if mode == "cancel" {
            fixture
                .tasks
                .handle(
                    &fixture.ctx,
                    "StopTask",
                    &json!({"cluster":"local","task":task["taskArn"]}),
                )
                .unwrap();
        } else if mode == "restart" {
            // Keep the old runtime alive so its Drop cannot hide missing cleanup
            // in the replacement. Kill and reap the entrypoint as a crashed
            // emulator's parent-death signal and init would do.
            let saved: String = fixture
                .store
                .lock()
                .unwrap()
                .query_row(
                    "SELECT internal FROM ecs_tasks WHERE arn=?1",
                    [task["taskArn"].as_str().unwrap()],
                    |r| r.get(0),
                )
                .unwrap();
            let parent = serde_json::from_str::<Value>(&saved).unwrap()["localPid"]
                .as_i64()
                .unwrap() as i32;
            nix::sys::signal::kill(
                nix::unistd::Pid::from_raw(parent),
                nix::sys::signal::Signal::SIGKILL,
            )
            .unwrap();
            nix::sys::wait::waitpid(nix::unistd::Pid::from_raw(parent), None).unwrap();
            let replacement = ecs::Tasks::new(
                fixture.store.clone(),
                "/nonexistent/docker".into(),
                &fixture.root.join("state.sqlite"),
            )
            .unwrap()
            .local(
                &fixture.root.join("state.sqlite"),
                &fixture.root.join("images.json"),
            )
            .unwrap();
            previous = Some(std::mem::replace(&mut fixture.tasks, replacement));
        }
        let end = fixture.stopped(&task).await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        let state = std::fs::read_to_string(format!("/proc/{pid}/stat"))
            .ok()
            .and_then(|s| {
                s.rsplit_once(") ")
                    .map(|(_, rest)| rest.split_whitespace().next().unwrap().to_owned())
            });
        // Also clean the child when testing a runtime with the regression.
        let _ = nix::sys::signal::kill(
            nix::unistd::Pid::from_raw(pid),
            nix::sys::signal::Signal::SIGKILL,
        );
        drop(previous);
        assert!(
            state.is_none() || state.as_deref() == Some("Z"),
            "child survived {mode}: {state:?}"
        );
        if mode == "restart" {
            assert!(
                end["stoppedReason"]
                    .as_str()
                    .unwrap()
                    .contains("interrupted")
            );
        } else {
            assert_eq!(
                end["containers"][0]["exitCode"],
                if mode == "cancel" { 137 } else { 0 }
            );
        }
    }
}

#[tokio::test]
async fn local_unknown_images_missing_programs_and_stop_before_start() {
    let fixture = Fixture::new();
    let unknown = fixture.definition("unregistered:local", "exit 0");
    assert!(
        fixture
            .tasks
            .handle(
                &fixture.ctx,
                "RunTask",
                &json!({"cluster":"local","taskDefinition":unknown})
            )
            .is_err()
    );
    let missing = fixture.run(fixture.definition("missing:local", ""), json!({}));
    let end = fixture.stopped(&missing).await;
    assert_eq!(end["stopCode"], "TaskFailedToStart");
    assert!(end["containers"][0].get("exitCode").is_none());
    let pending = fixture.run(
        fixture.definition("test:local", "touch must-not-exist"),
        json!({}),
    );
    fixture
        .tasks
        .handle(
            &fixture.ctx,
            "StopTask",
            &json!({"cluster":"local","task":pending["taskArn"]}),
        )
        .unwrap();
    fixture.stopped(&pending).await;
    assert!(!fixture.root.join("must-not-exist").exists());
}

#[tokio::test]
async fn local_pending_task_fails_cleanly_when_its_image_is_removed_on_restart() {
    let mut fixture = Fixture::new();
    let pending = fixture.run(
        fixture.definition("test:local", "touch must-not-exist"),
        json!({}),
    );
    std::fs::write(
        fixture.root.join("images.json"),
        json!({"replacement:local":{"entryPoint":["/bin/sh"],"workingDirectory":fixture.root}}).to_string(),
    ).unwrap();
    fixture.tasks = ecs::Tasks::new(
        fixture.store.clone(),
        "/nonexistent/docker".into(),
        &fixture.root.join("state.sqlite"),
    ).unwrap().local(
        &fixture.root.join("state.sqlite"),
        &fixture.root.join("images.json"),
    ).unwrap();
    let other = fixture.run(
        fixture.definition("replacement:local", "printf continued"),
        json!({}),
    );
    let end = fixture.stopped(&pending).await;
    assert_eq!(end["stopCode"], "TaskFailedToStart");
    assert!(end["stoppedReason"].as_str().unwrap().contains("image is not registered"));
    assert!(end["containers"][0].get("exitCode").is_none());
    assert!(!fixture.root.join("must-not-exist").exists());
    assert_eq!(fixture.stopped(&other).await["containers"][0]["exitCode"], 0);
    assert_eq!(fixture.events(&other)[0]["message"], "continued");
}

#[tokio::test]
async fn local_restart_does_not_replay_and_cannot_switch_to_docker() {
    let mut fixture = Fixture::new();
    let task = fixture.run(
        fixture.definition("test:local", "echo once >> count; sleep 60"),
        json!({}),
    );
    fixture.tasks.tick().await.unwrap();
    for _ in 0..100 {
        if fixture.root.join("count").exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let replacement = ecs::Tasks::new(
        fixture.store.clone(),
        "/nonexistent/docker".into(),
        &fixture.root.join("state.sqlite"),
    )
    .unwrap();
    let previous = std::mem::replace(&mut fixture.tasks, replacement);
    drop(previous);
    assert!(fixture.tasks.tick().await.is_err());
    fixture.tasks = ecs::Tasks::new(
        fixture.store.clone(),
        "/nonexistent/docker".into(),
        &fixture.root.join("state.sqlite"),
    )
    .unwrap()
    .local(
        &fixture.root.join("state.sqlite"),
        &fixture.root.join("images.json"),
    )
    .unwrap();
    let end = fixture.stopped(&task).await;
    assert!(
        end["stoppedReason"]
            .as_str()
            .unwrap()
            .contains("interrupted")
    );
    assert_eq!(
        std::fs::read_to_string(fixture.root.join("count")).unwrap(),
        "once\n"
    );
}

#[tokio::test]
async fn local_log_failure_retains_exit_receipt_and_does_not_reexecute() {
    let fixture = Fixture::new();
    fixture.store.lock().unwrap().execute_batch("CREATE TRIGGER logs_unavailable BEFORE INSERT ON logs_events BEGIN SELECT RAISE(ABORT,'fixture logs unavailable'); END;").unwrap();
    let task = fixture.run(
        fixture.definition(
            "test:local",
            "echo once >> count; printf 'preserved'; exit 17",
        ),
        json!({}),
    );
    for _ in 0..100 {
        let _ = fixture.tasks.tick().await;
        let internal: String = fixture
            .store
            .lock()
            .unwrap()
            .query_row(
                "SELECT internal FROM ecs_tasks WHERE arn=?1",
                [task["taskArn"].as_str().unwrap()],
                |r| r.get(0),
            )
            .unwrap();
        let internal: Value = serde_json::from_str(&internal).unwrap();
        if internal["localExit"] == 17 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    fixture
        .store
        .lock()
        .unwrap()
        .execute_batch("DROP TRIGGER logs_unavailable;")
        .unwrap();
    let end = fixture.stopped(&task).await;
    assert_eq!(end["containers"][0]["exitCode"], 17);
    assert_eq!(fixture.events(&task)[0]["message"], "preserved");
    assert_eq!(
        std::fs::read_to_string(fixture.root.join("count")).unwrap(),
        "once\n"
    );
}

#[tokio::test]
async fn local_log_failure_does_not_block_other_tasks_and_retries_without_duplicates() {
    let fixture = Fixture::new();
    let definition = fixture.definition("test:local", r#"echo once >> "$VALUE-count"; printf '%s\n' "$VALUE"; while test ! -f release; do sleep 0.01; done"#);
    let mut tasks = ["one", "two"].map(|value| {
        (fixture.run(definition.clone(), json!({"overrides":{"containerOverrides":[{"name":"main","environment":[{"name":"VALUE","value":value}]}]}})), value)
    });
    tasks.sort_by(|a,b| a.0["taskArn"].as_str().cmp(&b.0["taskArn"].as_str()));
    let (blocked, value) = &tasks[0];
    let (other, _) = &tasks[1];
    fixture.store.lock().unwrap().execute_batch(&format!(
        "CREATE TRIGGER logs_unavailable BEFORE INSERT ON logs_events WHEN NEW.message='{value}' BEGIN SELECT RAISE(ABORT,'fixture logs unavailable'); END;"
    )).unwrap();
    let _ = fixture.tasks.tick().await;
    for _ in 0..100 {
        if fixture.root.join(format!("{value}-count")).exists() { break; }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let _ = fixture.tasks.tick().await;
    std::fs::write(fixture.root.join("release"), "").unwrap();
    for _ in 0..100 {
        let _ = fixture.tasks.tick().await;
        if fixture.read(other)["lastStatus"] == "STOPPED" { break; }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let other_status = fixture.read(other)["lastStatus"].clone();
    fixture.store.lock().unwrap().execute_batch("DROP TRIGGER logs_unavailable").unwrap();
    assert_eq!(fixture.stopped(blocked).await["containers"][0]["exitCode"], 0);
    assert_eq!(fixture.stopped(other).await["containers"][0]["exitCode"], 0);
    assert_eq!(other_status, "STOPPED", "a task's logging failure stalled another task");
    for (task, value) in tasks {
        assert_eq!(std::fs::read_to_string(fixture.root.join(format!("{value}-count"))).unwrap(), "once\n");
        assert_eq!(fixture.events(&task).iter().map(|event| event["message"].clone()).collect::<Vec<_>>(), vec![json!(value)]);
    }
}

#[cfg(all(feature = "iam", feature = "sts"))]
#[tokio::test]
async fn local_role_credentials_are_scoped_and_revoked_after_exit() {
    use axum::{
        body::to_bytes,
        http::{HeaderMap, Method},
    };
    let fixture = Fixture::new();
    let role=aws_mock::iam::handle(&fixture.store,&fixture.ctx,"CreateRole",&json!({"RoleName":"worker","AssumeRolePolicyDocument":json!({"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"ecs-tasks.amazonaws.com"},"Action":"sts:AssumeRole"}]}).to_string()})).unwrap()["Role"]["Arn"].clone();
    let definition=ecs::handle(&fixture.store,&fixture.ctx,"RegisterTaskDefinition",&json!({"family":"fixture","networkMode":"host","taskRoleArn":role,"containerDefinitions":[{"name":"main","image":"test:local","command":["-ec","test -z \"$AWS_ACCESS_KEY_ID\"; printf '%s' \"$AWS_CONTAINER_CREDENTIALS_FULL_URI\" > role-uri; sleep 60"],"stopTimeout":1}]})).unwrap()["taskDefinition"]["taskDefinitionArn"].clone();
    let task = fixture.run(definition, json!({}));
    fixture.tasks.tick().await.unwrap();
    for _ in 0..100 {
        if fixture.root.join("role-uri").exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let url = std::fs::read_to_string(fixture.root.join("role-uri")).unwrap();
    let uri = url::Url::parse(&url).unwrap().path().parse().unwrap();
    let response = fixture
        .tasks
        .credentials_request(&Method::GET, &uri, &HeaderMap::new())
        .unwrap();
    assert_eq!(response.status(), 200);
    let value: Value =
        serde_json::from_slice(&to_bytes(response.into_body(), 4096).await.unwrap()).unwrap();
    assert_eq!(value["RoleArn"], role);
    assert!(value["AccessKeyId"].as_str().unwrap().starts_with("ASIA"));
    fixture
        .tasks
        .handle(
            &fixture.ctx,
            "StopTask",
            &json!({"cluster":"local","task":task["taskArn"]}),
        )
        .unwrap();
    fixture.stopped(&task).await;
    let response = fixture
        .tasks
        .credentials_request(&Method::GET, &uri, &HeaderMap::new())
        .unwrap();
    assert_ne!(response.status(), 200);
}

#[tokio::test]
async fn local_unused_volumes_do_not_mount_or_create_host_paths() {
    let fixture = Fixture::new();
    let path = fixture.root.join("unused-volume");
    let base = json!({"family":"fixture","networkMode":"host","volumes":[{"name":"unused","host":{"sourcePath":path}}],"containerDefinitions":[{"name":"main","image":"test:local","command":["-ec","printf ok"]}]});
    let definition = ecs::handle(
        &fixture.store,
        &fixture.ctx,
        "RegisterTaskDefinition",
        &base,
    )
    .unwrap()["taskDefinition"]["taskDefinitionArn"]
        .clone();
    let task = fixture.run(definition, json!({}));
    assert_eq!(fixture.stopped(&task).await["containers"][0]["exitCode"], 0);
    assert!(!path.exists());
    let mut mounted = base;
    mounted["containerDefinitions"][0]["mountPoints"] =
        json!([{"sourceVolume":"unused","containerPath":"/volume"}]);
    let definition = ecs::handle(
        &fixture.store,
        &fixture.ctx,
        "RegisterTaskDefinition",
        &mounted,
    )
    .unwrap()["taskDefinition"]["taskDefinitionArn"]
        .clone();
    assert!(
        fixture
            .tasks
            .handle(
                &fixture.ctx,
                "RunTask",
                &json!({"cluster":"local","taskDefinition":definition})
            )
            .is_err()
    );
}


#[tokio::test]
async fn local_explicit_entrypoint_replaces_image_arguments_and_preserves_command_overrides() {
    let fixture = Fixture::new();
    let definition = |entry: Value, command: Value| {
        ecs::handle(&fixture.store, &fixture.ctx, "RegisterTaskDefinition", &json!({
            "family":"fixture", "networkMode":"host", "containerDefinitions":[{
                "name":"main", "image":"args:local", "entryPoint":entry, "command":command
            }]
        })).unwrap()["taskDefinition"]["taskDefinitionArn"].clone()
    };
    for executable in ["/bin/sh", "sh"] {
        let task = fixture.run(definition(json!([executable, "-c"]), json!(["printf replaced"])), json!({}));
        assert_eq!(fixture.stopped(&task).await["containers"][0]["exitCode"], 0);
        assert_eq!(fixture.events(&task)[0]["message"], "replaced");
        let task = fixture.run(definition(json!([executable, "-c", "printf '%s|%s' \"$0\" \"$1\""]), json!(["task-zero", "task-one"])),
            json!({"overrides":{"containerOverrides":[{"name":"main","command":["override-zero", "override-one"]}]}}));
        assert_eq!(fixture.stopped(&task).await["containers"][0]["exitCode"], 0);
        assert_eq!(fixture.events(&task)[0]["message"], "override-zero|override-one");
    }
    for entry in [Value::Null, json!([])] {
        let task = fixture.run(definition(entry, json!([])), json!({}));
        assert_eq!(fixture.stopped(&task).await["containers"][0]["exitCode"], 0);
        assert_eq!(fixture.events(&task)[0]["message"], "manifest");
    }
    for entry in [json!(["python"]), json!(["/other/sh"]), json!(["./sh"]), json!([""]), json!(["sh", 1]), json!("sh")] {
        let error = fixture.tasks.handle(&fixture.ctx, "RunTask", &json!({"cluster":"local", "taskDefinition":definition(entry, json!([]))})).unwrap_err();
        assert!(error.message.contains("entryPoint"), "{error:?}");
    }
}

#[cfg(all(feature = "scheduler", feature = "stepfunctions", feature = "iam", feature = "sts"))]
fn scheduled_workflow_roles(fixture: &Fixture) {
    for (name, service, actions) in [
        ("scheduler", "scheduler.amazonaws.com", json!(["states:StartExecution"])),
        ("workflows", "states.amazonaws.com", json!(["ecs:RunTask", "ecs:DescribeTasks", "ecs:StopTask", "ecs:TagResource"])),
    ] {
        aws_mock::iam::handle(&fixture.store, &fixture.ctx, "CreateRole", &json!({
            "RoleName":name, "AssumeRolePolicyDocument":json!({"Version":"2012-10-17", "Statement":[{
                "Effect":"Allow", "Principal":{"Service":service}, "Action":"sts:AssumeRole"
            }]}).to_string()
        })).unwrap();
        aws_mock::iam::handle(&fixture.store, &fixture.ctx, "PutRolePolicy", &json!({
            "RoleName":name, "PolicyName":"cleanup", "PolicyDocument":json!({"Version":"2012-10-17", "Statement":[{
                "Effect":"Allow", "Action":actions, "Resource":"*"
            }]}).to_string()
        })).unwrap();
    }
}

#[cfg(all(feature = "scheduler", feature = "stepfunctions", feature = "iam", feature = "sts"))]
#[tokio::test]
async fn scheduled_workflow_waits_for_local_cleanup_and_observes_failed_exit() {
    use aws_mock::{scheduler, stepfunctions};
    for (job, exit_code, expected) in [("success", 0, "SUCCEEDED"), ("failure", 7, "FAILED")] {
        let fixture = Fixture::new();
        scheduled_workflow_roles(&fixture);
        std::fs::write(fixture.root.join(format!("{job}.expired")), "expired data").unwrap();
        let definition = volume_chain(&fixture, "printf ready > \"$AGENT_DURABLE_CONFIG\"; echo configured", &format!(
            "test \"$(cat \"$AGENT_DURABLE_CONFIG\")\" = ready; rm -f \"$JOB.expired\"; printf completed > \"$JOB.receipt\"; printf '%s\\n' \"$JOB\"; exit {exit_code}"
        ));
        let machine = stepfunctions::handle(&fixture.store, &fixture.ctx, "CreateStateMachine", &json!({
            "name":"cleanup", "roleArn":"arn:aws:iam::123456789012:role/workflows",
            "definition":json!({"StartAt":"Cleanup", "States":{"Cleanup":{
                "Type":"Task", "Resource":"arn:aws:states:::ecs:runTask.sync", "Next":"CheckExitCode",
                "Parameters":{"Cluster":"local", "TaskDefinition":definition,
                    "Overrides":{"ContainerOverrides":[{"Name":"runtime", "Environment":[{"Name":"JOB", "Value.$":"$.job"}]}]}}
            }, "CheckExitCode":{
                "Type":"Choice", "QueryLanguage":"JSONata",
                "Choices":[{"Condition":"{% $count($states.input.Containers[Name = 'runtime' and ExitCode = 0]) = 1 %}","Next":"Succeeded"}],
                "Default":"Failed"
            }, "Succeeded":{"Type":"Succeed"}, "Failed":{"Type":"Fail","Error":"CleanupFailed"}}}).to_string()
        })).unwrap()["stateMachineArn"].clone();
        let response = scheduler::handle(&fixture.store, &fixture.ctx, &axum::http::Method::POST,
            &"/schedules/cleanup".parse().unwrap(), &axum::http::HeaderMap::new(),
            json!({"ScheduleExpression":"rate(1 hour)", "FlexibleTimeWindow":{"Mode":"OFF"},
                "Target":{"Arn":machine, "RoleArn":"arn:aws:iam::123456789012:role/scheduler", "Input":json!({"job":job}).to_string()}
            }).to_string().into());
        let status = response.status();
        let body = axum::body::to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
        assert!(status.is_success(), "{}", String::from_utf8_lossy(&body));
        assert_eq!(scheduler::tick(&fixture.store, &fixture.ctx.endpoint, &fixture.tasks).unwrap(), 1);
        let list = stepfunctions::handle(&fixture.store, &fixture.ctx, "ListExecutions", &json!({"stateMachineArn":machine})).unwrap();
        assert_eq!(list["executions"].as_array().unwrap().len(), 1);
        let execution = list["executions"][0]["executionArn"].clone();
        let describe = || stepfunctions::handle(&fixture.store, &fixture.ctx, "DescribeExecution", &json!({"executionArn":execution})).unwrap();
        stepfunctions::tick(&fixture.store).unwrap();
        let delivery = stepfunctions::claim_ecs_task(&fixture.store, &fixture.ctx.endpoint).unwrap().expect("workflow ECS admission");
        delivery.deliver(&fixture.store, &fixture.tasks, #[cfg(feature = "discovery")] None).await.unwrap();
        assert_eq!(describe()["status"], "RUNNING", "sync must wait for the installed program");
        let tasks = fixture.tasks.handle(&fixture.ctx, "ListTasks", &json!({"cluster":"local"})).unwrap();
        assert_eq!(tasks["taskArns"].as_array().unwrap().len(), 1);
        let task = json!({"taskArn":tasks["taskArns"][0]});
        let deadline = Instant::now() + Duration::from_secs(8);
        loop {
            fixture.tasks.tick().await.unwrap();
            if let Some(delivery) = stepfunctions::claim_ecs_task(&fixture.store, &fixture.ctx.endpoint).unwrap() {
                delivery.deliver(&fixture.store, &fixture.tasks, #[cfg(feature = "discovery")] None).await.unwrap();
            }
            stepfunctions::tick(&fixture.store).unwrap();
            if describe()["status"] != "RUNNING" { break; }
            assert!(Instant::now() < deadline, "workflow did not settle: {}", describe());
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let result = describe();
        assert_eq!(result["status"], expected, "{result}");
        let stopped = fixture.read(&task);
        assert_eq!(stopped["lastStatus"], "STOPPED");
        assert_eq!(stopped["containers"][0]["exitCode"], exit_code);
        assert_eq!(stopped["containers"][1]["exitCode"], 0);
        assert_eq!(fixture.events_for(&task,"configure")[0]["message"], "configured");
        assert!(!fixture.root.join(format!("{job}.expired")).exists());
        assert_eq!(std::fs::read_to_string(fixture.root.join(format!("{job}.receipt"))).unwrap(), "completed");
        assert_eq!(fixture.events_for(&task,"runtime")[0]["message"], job);
        if exit_code == 0 {
            let output: Value = serde_json::from_str(result["output"].as_str().unwrap()).unwrap();
            assert_eq!(output["TaskArn"], task["taskArn"]);
        } else {
            assert_eq!(result["error"], "States.TaskFailed");
            let cause: Value = serde_json::from_str(result["cause"].as_str().unwrap()).unwrap();
            assert_eq!(cause["Containers"][0]["ExitCode"], exit_code);
        }
        let history = stepfunctions::handle(&fixture.store, &fixture.ctx, "GetExecutionHistory", &json!({"executionArn":execution})).unwrap();
        assert!(history["events"].as_array().unwrap().iter().any(|event| event["type"] == "TaskSubmitted"));
        assert_eq!(history["events"].as_array().unwrap().iter().any(|event| event["type"] == "ChoiceStateEntered"),exit_code==0);
        assert_eq!(std::fs::read_dir(fixture.root.join("state.sqlite.ecs-local")).unwrap().count(),0);
        assert_eq!(scheduler::tick(&fixture.store, &fixture.ctx.endpoint, &fixture.tasks).unwrap(), 0);
        assert_eq!(stepfunctions::handle(&fixture.store, &fixture.ctx, "ListExecutions", &json!({"stateMachineArn":machine})).unwrap()["executions"].as_array().unwrap().len(), 1);
    }
}

#[cfg(feature = "cloudwatch")]
#[tokio::test]
async fn local_container_insights_reports_service_counts_without_container_sampling() {
    let fixture = Fixture::new();
    fixture.tasks.handle(&fixture.ctx, "CreateService", &json!({
        "cluster":"local", "serviceName":"workers", "taskDefinition":fixture.definition("test:local", "sleep 60"), "desiredCount":1
    })).unwrap();
    let samples = || {
        let db = fixture.store.lock().unwrap();
        let mut query = db.prepare("SELECT m.name,s.sum FROM cloudwatch_samples s JOIN cloudwatch_metrics m ON m.id=s.metric WHERE m.namespace='ECS/ContainerInsights' ORDER BY s.id").unwrap();
        query.query_map([], |r| Ok((r.get::<_, String>(0)?,r.get::<_, f64>(1)?))).unwrap().collect::<Result<Vec<_>,_>>().unwrap()
    };
    let setting = |value| {
        ecs::handle(&fixture.store, &fixture.ctx, "UpdateClusterSettings", &json!({"cluster":"local", "settings":[{"name":"containerInsights","value":value}]})).unwrap();
        // Advance only the publisher checkpoint, avoiding wall-clock sleeps.
        fixture.store.lock().unwrap().execute("UPDATE ecs_metric_checkpoints SET slot=-1", []).unwrap();
    };
    fixture.tasks.publish_metrics().await.unwrap();
    assert!(samples().is_empty(), "Container Insights is opt-in");
    setting("enabled");
    fixture.tasks.publish_metrics().await.unwrap();
    assert_eq!(samples(), vec![("RunningTaskCount".into(),0.),("DesiredTaskCount".into(),1.)]);
    fixture.tasks.publish_metrics().await.unwrap();
    assert_eq!(samples().len(), 2, "same-slot publication is idempotent");
    fixture.tasks.tick().await.unwrap();
    setting("enhanced");
    fixture.tasks.publish_metrics().await.unwrap();
    assert_eq!(&samples()[2..], &[("RunningTaskCount".into(),1.),("DesiredTaskCount".into(),1.)]);
    let metrics = aws_mock::cloudwatch::handle(&fixture.store,&fixture.ctx,"ListMetrics",&json!({"Namespace":"ECS/ContainerInsights"})).unwrap();
    assert_eq!(metrics["Metrics"].as_array().unwrap().len(), 2);
    for metric in metrics["Metrics"].as_array().unwrap() {
        assert_eq!(metric["Dimensions"], json!([{"Name":"ClusterName","Value":"local"},{"Name":"ServiceName","Value":"workers"}]));
    }
    let other = Context { region:"eu-west-1".into(), ..fixture.ctx.clone() };
    assert_eq!(aws_mock::cloudwatch::handle(&fixture.store,&other,"ListMetrics",&json!({"Namespace":"ECS/ContainerInsights"})).unwrap()["Metrics"], json!([]));
    setting("disabled");
    fixture.tasks.publish_metrics().await.unwrap();
    assert_eq!(samples().len(), 4);
    fixture.tasks.handle(&fixture.ctx,"UpdateService",&json!({"cluster":"local","service":"workers","desiredCount":0})).unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        fixture.tasks.tick().await.unwrap();
        let service = fixture.tasks.handle(&fixture.ctx,"DescribeServices",&json!({"cluster":"local","services":["workers"]})).unwrap();
        if service["services"][0]["runningCount"] == 0 { break; }
        assert!(Instant::now() < deadline, "service did not stop");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    setting("enabled");
    fixture.tasks.publish_metrics().await.unwrap();
    assert_eq!(&samples()[4..], &[("RunningTaskCount".into(),0.),("DesiredTaskCount".into(),0.)]);
    assert_eq!(aws_mock::cloudwatch::handle(&fixture.store,&fixture.ctx,"ListMetrics",&json!({"Namespace":"AWS/ECS"})).unwrap()["Metrics"], json!([]), "local runtime does not invent container utilization");
}

#[cfg(all(feature = "cloudwatch", feature = "sqs"))]
#[tokio::test]
async fn queue_alarms_follow_real_sqs_backlog_and_local_worker_counts() {
    use aws_mock::{cloudwatch, sqs};
    let fixture = Fixture::new();
    let notify = tokio::sync::Notify::new();
    let call = |action: &'static str, input: Value| {
        let fixture = &fixture;
        let notify = &notify;
        async move { sqs::handle(&fixture.store, notify, &fixture.ctx, action, input).await.unwrap() }
    };
    let queue = call("CreateQueue",json!({"QueueName":"jobs"})).await["QueueUrl"].clone();
    call("SendMessage",json!({"QueueUrl":queue,"MessageBody":"queued cleanup"})).await;
    ecs::handle(&fixture.store,&fixture.ctx,"UpdateClusterSettings",&json!({"cluster":"local","settings":[{"name":"containerInsights","value":"enabled"}]})).unwrap();
    fixture.tasks.handle(&fixture.ctx,"CreateService",&json!({"cluster":"local","serviceName":"workers","desiredCount":1,"taskDefinition":fixture.definition("test:local","sleep 60")})).unwrap();
    let metric = |id, namespace, name, dimensions| json!({"Id":id,"ReturnData":false,"MetricStat":{"Metric":{"Namespace":namespace,"MetricName":name,"Dimensions":dimensions},"Period":60,"Stat":"Average"}});
    for (name, expression) in [
        ("no-workers", "IF(visible > 0 AND FILL(running, 0) == 0, 1, 0)"),
        ("pressure", "IF(visible > 0 AND running > 0, (visible + inflight) / (1 * running) > 0.8, 0)"),
    ] {
        cloudwatch::handle(&fixture.store,&fixture.ctx,"PutMetricAlarm",&json!({"AlarmName":name,"ComparisonOperator":"GreaterThanThreshold","Threshold":0,"EvaluationPeriods":1,"TreatMissingData":"notBreaching","Metrics":[
            {"Id":"alarm","Expression":expression,"ReturnData":true},
            metric("visible","AWS/SQS","ApproximateNumberOfMessagesVisible",json!([{"Name":"QueueName","Value":"jobs"}])),
            metric("inflight","AWS/SQS","ApproximateNumberOfMessagesNotVisible",json!([{"Name":"QueueName","Value":"jobs"}])),
            metric("running","ECS/ContainerInsights","RunningTaskCount",json!([{"Name":"ClusterName","Value":"local"},{"Name":"ServiceName","Value":"workers"}]))
        ]})).unwrap();
    }
    for (stage, expected) in [(0,["ALARM","OK"]),(1,["OK","ALARM"]),(2,["OK","OK"])] {
        if stage == 1 { fixture.tasks.tick().await.unwrap(); }
        if stage == 2 {
            let messages = call("ReceiveMessage",json!({"QueueUrl":queue})).await;
            call("DeleteMessage",json!({"QueueUrl":queue,"ReceiptHandle":messages["Messages"][0]["ReceiptHandle"]})).await;
        }
        {
            let db = fixture.store.lock().unwrap();
            // Advance sampling windows without sleeping a minute. Values come
            // exclusively from the publishers and real queue/process state.
            db.execute("UPDATE cloudwatch_samples SET timestamp=timestamp-300",[]).unwrap();
            db.execute("UPDATE ecs_metric_checkpoints SET slot=-1",[]).unwrap();
            db.execute("DELETE FROM sqs_metric_clock",[]).unwrap();
        }
        fixture.tasks.publish_metrics().await.unwrap();
        assert_eq!(sqs::publish_metrics(&fixture.store).unwrap(),1);
        aws_mock::service_metrics::deliver(&fixture.store, #[cfg(feature = "discovery")] None).await.unwrap();
        // Put fresh samples into a completed minute so the real alarm worker
        // evaluates them without a minute-long wall-clock wait.
        let timestamp = chrono::Utc::now().timestamp();
        fixture.store.lock().unwrap().execute("UPDATE cloudwatch_samples SET timestamp=?1 WHERE timestamp>=?2",rusqlite::params![timestamp/60*60-1,timestamp-2]).unwrap();
        cloudwatch::alarms::tick(&fixture.store).unwrap();
        for (name, expected) in ["no-workers","pressure"].into_iter().zip(expected) {
            let alarm = cloudwatch::handle(&fixture.store,&fixture.ctx,"DescribeAlarms",&json!({"AlarmNames":[name]})).unwrap();
            assert_eq!(alarm["MetricAlarms"][0]["StateValue"],expected,"stage {stage}: {alarm}");
        }
    }
    let tasks = fixture.tasks.handle(&fixture.ctx,"ListTasks",&json!({"cluster":"local"})).unwrap();
    fixture.tasks.handle(&fixture.ctx,"UpdateService",&json!({"cluster":"local","service":"workers","desiredCount":0})).unwrap();
    for arn in tasks["taskArns"].as_array().unwrap() {
        fixture.stopped(&json!({"taskArn":arn})).await;
    }
    assert_eq!(std::fs::read_dir(fixture.root.join("state.sqlite.ecs-local")).unwrap().count(),0);
}


fn init_chain(fixture: &Fixture, prepare: &str, configure: &str, runtime: &str) -> Value {
    ecs::handle(&fixture.store,&fixture.ctx,"RegisterTaskDefinition",&json!({"family":"fixture","networkMode":"host","containerDefinitions":[
        {"name":"main","image":"test:local","essential":true,"entryPoint":["sh","-ec"],"command":[runtime],"stopTimeout":1,"dependsOn":[{"containerName":"configure","condition":"SUCCESS"}]},
        {"name":"configure","image":"test:local","essential":false,"entryPoint":["sh","-ec"],"command":[configure],"stopTimeout":1,"dependsOn":[{"containerName":"prepare","condition":"SUCCESS"}]},
        {"name":"prepare","image":"test:local","essential":false,"entryPoint":["sh","-ec"],"command":[prepare],"stopTimeout":1,"environment":[{"name":"VALUE","value":"installed"}]}
    ]})).unwrap()["taskDefinition"]["taskDefinitionArn"].clone()
}

#[tokio::test]
async fn local_init_success_chain_uses_dependencies_instead_of_declaration_order() {
    let fixture = Fixture::new();
    let task = fixture.run(init_chain(&fixture,
        "printf '%s' \"$VALUE\" > prepared; echo prepare",
        "test \"$(cat prepared)\" = override; cp prepared config; echo configure",
        "test \"$(cat config)\" = override; echo runtime"),
        json!({"overrides":{"containerOverrides":[{"name":"prepare","environment":[{"name":"VALUE","value":"override"}]}]}}));
    let end = fixture.stopped(&task).await;
    assert_eq!(end["stopCode"],"EssentialContainerExited");
    for (name,message) in [("prepare","prepare"),("configure","configure"),("main","runtime")] {
        let container = end["containers"].as_array().unwrap().iter().find(|v|v["name"]==name).unwrap();
        assert_eq!(container["lastStatus"],"STOPPED");
        assert_eq!(container["exitCode"],0);
        assert_eq!(fixture.events_for(&task,name).iter().map(|v|v["message"].as_str().unwrap()).collect::<Vec<_>>(),vec![message]);
    }
    assert_eq!(std::fs::read_dir(fixture.root.join("state.sqlite.ecs-local")).unwrap().count(),0);
}

#[tokio::test]
async fn local_init_failed_or_missing_preconditions_never_start_runtime() {
    for stage in ["prepare", "configure", "missing-executable"] {
        let fixture = Fixture::new();
        let definition = init_chain(&fixture,
            if stage == "prepare" { "echo failed; exit 9" } else { "echo prepared" },
            if stage == "configure" { "echo failed; exit 9" } else { "touch configured" },
            "touch must-not-run");
        let definition = if stage == "missing-executable" {
            let mut input = ecs::handle(&fixture.store,&fixture.ctx,"DescribeTaskDefinition",&json!({"taskDefinition":definition})).unwrap()["taskDefinition"].clone();
            input["containerDefinitions"][2]["image"] = json!("missing:local");
            input["containerDefinitions"][2]["entryPoint"] = Value::Null;
            ecs::handle(&fixture.store,&fixture.ctx,"RegisterTaskDefinition",&input).unwrap()["taskDefinition"]["taskDefinitionArn"].clone()
        } else { definition };
        let task = fixture.run(definition,json!({}));
        let end = fixture.stopped(&task).await;
        assert_eq!(end["stopCode"],"TaskFailedToStart");
        assert!(!fixture.root.join("must-not-run").exists());
        assert!(end["containers"][0].get("exitCode").is_none());
        if stage != "configure" { assert!(!fixture.root.join("configured").exists()); }
        if stage != "missing-executable" {
            assert_eq!(end["containers"][if stage == "prepare" {2} else {1}]["exitCode"],9);
        }
    }
    let fixture = Fixture::new();
    let base = init_chain(&fixture,"touch unexpected","true","true");
    for kind in ["missing", "cycle", "parallel", "condition", "essential"] {
        let mut input = ecs::handle(&fixture.store,&fixture.ctx,"DescribeTaskDefinition",&json!({"taskDefinition":base})).unwrap()["taskDefinition"].clone();
        match kind {
            "missing" => input["containerDefinitions"][1]["dependsOn"][0]["containerName"] = json!("missing"),
            "cycle" => input["containerDefinitions"][2]["dependsOn"] = json!([{"containerName":"configure","condition":"SUCCESS"}]),
            "parallel" => input["containerDefinitions"][0]["dependsOn"] = json!([{"containerName":"prepare","condition":"SUCCESS"}]),
            "condition" => input["containerDefinitions"][0]["dependsOn"][0]["condition"] = json!("COMPLETE"),
            "essential" => input["containerDefinitions"][2]["essential"] = json!(true),
            _ => unreachable!(),
        }
        match ecs::handle(&fixture.store,&fixture.ctx,"RegisterTaskDefinition",&input) {
            Ok(registered) => {
                let definition = &registered["taskDefinition"]["taskDefinitionArn"];
                assert!(fixture.tasks.handle(&fixture.ctx,"RunTask",&json!({"cluster":"local","taskDefinition":definition})).is_err(),"{kind}");
            }
            Err(error) => assert_eq!(error.code,"InvalidParameterException","{kind}: {error}"),
        }
    }
    assert!(!fixture.root.join("unexpected").exists());
}

#[tokio::test]
async fn local_init_logs_retry_each_stage_without_replaying_predecessors() {
    let fixture = Fixture::new();
    let task = fixture.run(init_chain(&fixture,"echo once >> prepared; echo first","echo once >> configured; printf second","touch ran; echo final"),json!({}));
    let checkpoint = || {
        let raw: String = fixture.store.lock().unwrap().query_row("SELECT internal FROM ecs_tasks WHERE arn=?1",[task["taskArn"].as_str().unwrap()],|r|r.get(0)).unwrap();
        serde_json::from_str::<Value>(&raw).unwrap()
    };
    let deadline = Instant::now()+Duration::from_secs(5);
    while checkpoint()["localContainer"] != 1 {
        fixture.tasks.tick().await.unwrap();
        assert!(Instant::now()<deadline);
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    fixture.store.lock().unwrap().execute_batch("CREATE TRIGGER logs_unavailable BEFORE INSERT ON logs_events BEGIN SELECT RAISE(ABORT,'fixture unavailable'); END").unwrap();
    while checkpoint()["localExit"] != 0 {
        fixture.tasks.tick().await.unwrap();
        assert!(Instant::now()<deadline);
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    for _ in 0..3 { fixture.tasks.tick().await.unwrap(); }
    assert!(!fixture.root.join("ran").exists());
    assert_eq!(std::fs::read_to_string(fixture.root.join("prepared")).unwrap(),"once\n");
    assert_eq!(std::fs::read_to_string(fixture.root.join("configured")).unwrap(),"once\n");
    fixture.store.lock().unwrap().execute_batch("DROP TRIGGER logs_unavailable").unwrap();
    let end = fixture.stopped(&task).await;
    assert_eq!(end["containers"][0]["exitCode"],0);
    for (name,message) in [("prepare","first"),("configure","second"),("main","final")] {
        let events=fixture.events_for(&task,name);
        assert_eq!(events.len(),1);
        assert_eq!(events[0]["message"],message);
    }
}

#[tokio::test]
async fn local_init_cancellation_and_restart_do_not_run_later_stages() {
    for mode in ["cancel", "cancel-between", "restart-running", "restart-between", "restart-receipt"] {
        let mut fixture = Fixture::new();
        let script = if mode=="restart-between" || mode=="restart-receipt" || mode=="cancel-between" { "echo once >> count; echo logged" } else { "echo once >> count; sleep 60" };
        if mode=="restart-receipt" {
            fixture.store.lock().unwrap().execute_batch("CREATE TRIGGER logs_unavailable BEFORE INSERT ON logs_events BEGIN SELECT RAISE(ABORT,'fixture unavailable'); END").unwrap();
        }
        let task=fixture.run(init_chain(&fixture,script,"touch must-not-configure","touch must-not-run"),json!({}));
        let deadline=Instant::now()+Duration::from_secs(5);
        loop {
            fixture.tasks.tick().await.unwrap();
            let raw:String=fixture.store.lock().unwrap().query_row("SELECT internal FROM ecs_tasks WHERE arn=?1",[task["taskArn"].as_str().unwrap()],|r|r.get(0)).unwrap();
            let saved:Value=serde_json::from_str(&raw).unwrap();
            if fixture.root.join("count").exists() && match mode {
                "restart-between" | "cancel-between" => saved["localContainer"]==1,
                "restart-receipt" => saved["localExit"]==0,
                _ => true,
            } { break; }
            assert!(Instant::now()<deadline);
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        if mode.starts_with("cancel") {
            fixture.tasks.handle(&fixture.ctx,"StopTask",&json!({"cluster":"local","task":task["taskArn"],"reason":"cancel init"})).unwrap();
        } else {
            fixture.tasks=ecs::Tasks::new(fixture.store.clone(),"/nonexistent/docker".into(),&fixture.root.join("state.sqlite")).unwrap()
                .local(&fixture.root.join("state.sqlite"),&fixture.root.join("images.json")).unwrap();
        }
        if mode=="restart-receipt" {
            fixture.store.lock().unwrap().execute_batch("DROP TRIGGER logs_unavailable").unwrap();
        }
        let end=fixture.stopped(&task).await;
        assert_eq!(end["stopCode"],if mode.starts_with("cancel") {"UserInitiated"} else {"TaskFailedToStart"});
        assert_eq!(std::fs::read_to_string(fixture.root.join("count")).unwrap(),"once\n");
        assert!(!fixture.root.join("must-not-configure").exists());
        assert!(!fixture.root.join("must-not-run").exists());
        assert!(end["containers"][0].get("exitCode").is_none());
        if mode=="cancel-between" { assert!(end["containers"][1].get("exitCode").is_none()); }
        assert_eq!(std::fs::read_dir(fixture.root.join("state.sqlite.ecs-local")).unwrap().count(),0);
    }
}

#[tokio::test]
async fn local_service_remains_pending_until_init_success() {
    let fixture=Fixture::new();
    let definition=init_chain(&fixture,"while test ! -f ready; do sleep .02; done","true","sleep 60");
    fixture.tasks.handle(&fixture.ctx,"CreateService",&json!({"cluster":"local","serviceName":"workers","desiredCount":1,"taskDefinition":definition})).unwrap();
    fixture.tasks.tick().await.unwrap();
    let service=|| fixture.tasks.handle(&fixture.ctx,"DescribeServices",&json!({"cluster":"local","services":["workers"]})).unwrap()["services"][0].clone();
    assert_eq!(service()["runningCount"],0);
    assert_eq!(service()["pendingCount"],1);
    let task=fixture.tasks.handle(&fixture.ctx,"ListTasks",&json!({"cluster":"local"})).unwrap()["taskArns"][0].clone();
    assert_eq!(fixture.read(&json!({"taskArn":task}))["lastStatus"],"PENDING");
    std::fs::write(fixture.root.join("ready"),"").unwrap();
    let deadline=Instant::now()+Duration::from_secs(5);
    while service()["runningCount"]!=1 {
        fixture.tasks.tick().await.unwrap();
        assert!(Instant::now()<deadline);
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    fixture.tasks.handle(&fixture.ctx,"UpdateService",&json!({"cluster":"local","service":"workers","desiredCount":0})).unwrap();
    fixture.stopped(&json!({"taskArn":task})).await;
}

#[tokio::test]
async fn local_fixed_tcp_ports_serve_http_and_release_after_service_stop() {
    let fixture = Fixture::new();
    let reservation = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = reservation.local_addr().unwrap().port();
    drop(reservation);
    std::fs::write(fixture.root.join("index.html"),"installed local HTTP").unwrap();
    let definition = |mapping: Value, network| ecs::handle(&fixture.store,&fixture.ctx,"RegisterTaskDefinition",&json!({"family":"fixture","networkMode":network,"containerDefinitions":[{
        "name":"main","image":"test:local","command":["-ec",format!("exec /usr/bin/python3 -m http.server {port} --bind 127.0.0.1")],"portMappings":[mapping],"stopTimeout":1
    }]}));
    let task_definition = definition(json!({"containerPort":port}),"host").unwrap()["taskDefinition"]["taskDefinitionArn"].clone();
    fixture.tasks.handle(&fixture.ctx,"CreateService",&json!({"cluster":"local","serviceName":"http","desiredCount":1,"taskDefinition":task_definition})).unwrap();
    fixture.tasks.tick().await.unwrap();
    let task = json!({"taskArn":fixture.tasks.handle(&fixture.ctx,"ListTasks",&json!({"cluster":"local"})).unwrap()["taskArns"][0]});
    assert_eq!(fixture.read(&task)["containers"][0]["networkBindings"],json!([{"bindIP":"127.0.0.1","containerPort":port,"hostPort":port,"protocol":"tcp"}]));
    let client = reqwest::Client::builder().no_proxy().timeout(Duration::from_secs(1)).build().unwrap();
    let endpoint = format!("http://127.0.0.1:{port}/");
    let deadline = Instant::now()+Duration::from_secs(5);
    loop {
        if let Ok(response)=client.get(&endpoint).send().await {
            assert_eq!(response.text().await.unwrap(),"installed local HTTP"); break;
        }
        assert!(Instant::now()<deadline,"local HTTP did not start");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(fixture.tasks.handle(&fixture.ctx,"RunTask",&json!({"cluster":"local","taskDefinition":task_definition})).unwrap_err().message.contains("already assigned"));
    assert!(fixture.tasks.handle(&fixture.ctx,"UpdateService",&json!({"cluster":"local","service":"http","desiredCount":2})).is_err());
    assert!(fixture.tasks.handle(&fixture.ctx,"UpdateService",&json!({"cluster":"local","service":"http","forceNewDeployment":true})).unwrap_err().message.contains("stop-before-start"));
    fixture.tasks.handle(&fixture.ctx,"UpdateService",&json!({"cluster":"local","service":"http","forceNewDeployment":true,"deploymentConfiguration":{"minimumHealthyPercent":0,"maximumPercent":100}})).unwrap();
    let replacement_deadline=Instant::now()+Duration::from_secs(5);
    loop {
        fixture.tasks.tick().await.unwrap();
        let active=fixture.tasks.handle(&fixture.ctx,"ListTasks",&json!({"cluster":"local"})).unwrap();
        if fixture.read(&task)["lastStatus"]=="STOPPED"
            && active["taskArns"].as_array().unwrap().iter().any(|arn| arn != &task["taskArn"])
            && let Ok(response)=client.get(&endpoint).send().await {
            assert_eq!(response.text().await.unwrap(),"installed local HTTP");
            break;
        }
        assert!(Instant::now()<replacement_deadline,"stop-before-start replacement did not start");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // A rejected fixed-port update does not prevent another service from starting.
    fixture.tasks.handle(&fixture.ctx,"CreateService",&json!({"cluster":"local","serviceName":"other","desiredCount":1,"taskDefinition":fixture.definition("test:local","touch unrelated-ready; sleep 60")})).unwrap();
    fixture.tasks.tick().await.unwrap();
    while !fixture.root.join("unrelated-ready").exists() {
        assert!(Instant::now()<deadline); tokio::time::sleep(Duration::from_millis(20)).await;
    }
    for name in ["http","other"] {
        fixture.tasks.handle(&fixture.ctx,"UpdateService",&json!({"cluster":"local","service":name,"desiredCount":0})).unwrap();
    }
    let tasks=fixture.tasks.handle(&fixture.ctx,"ListTasks",&json!({"cluster":"local"})).unwrap();
    for arn in tasks["taskArns"].as_array().unwrap() { fixture.stopped(&json!({"taskArn":arn})).await; }
    assert!(client.get(&endpoint).send().await.is_err());
    for mapping in [json!({"containerPort":port,"hostPort":0}),json!({"containerPort":port,"hostPort":port+1}),json!({"containerPort":port,"hostPort":port,"protocol":"udp"}),json!({"containerPort":port,"hostPort":port,"containerPortRange":"2000-2001"})] {
        if let Ok(result)=definition(mapping,"bridge") {
            assert!(fixture.tasks.handle(&fixture.ctx,"RunTask",&json!({"cluster":"local","taskDefinition":result["taskDefinition"]["taskDefinitionArn"]})).is_err());
        }
    }
    let occupied=std::net::TcpListener::bind(("127.0.0.1",port)).unwrap();
    let blocked=fixture.run(task_definition,json!({}));
    assert_eq!(fixture.stopped(&blocked).await["stopCode"],"TaskFailedToStart");
    drop(occupied);
}

fn volume_chain(fixture: &Fixture, init: &str, runtime: &str) -> Value {
    ecs::handle(&fixture.store,&fixture.ctx,"RegisterTaskDefinition",&json!({"family":"fixture","networkMode":"host","volumes":[{"name":"configuration"}],"containerDefinitions":[
        {"name":"runtime","image":"test:local","essential":true,"entryPoint":["sh","-ec"],"command":[runtime],"stopTimeout":1,"dependsOn":[{"containerName":"configure","condition":"SUCCESS"}],
         "mountPoints":[{"sourceVolume":"configuration","containerPath":"/run/runtime"}],"environment":[{"name":"AGENT_DURABLE_CONFIG","value":"/run/runtime/config"}]},
        {"name":"configure","image":"test:local","essential":false,"entryPoint":["sh","-ec"],"command":[init],"stopTimeout":1,
         "mountPoints":[{"sourceVolume":"configuration","containerPath":"/run/agent"}],"environment":[{"name":"AGENT_DURABLE_CONFIG","value":"/run/agent/config"}]}
    ]})).unwrap()["taskDefinition"]["taskDefinitionArn"].clone()
}

#[tokio::test]
async fn local_anonymous_volumes_share_files_preserve_modes_and_isolate_tasks() {
    let fixture=Fixture::new();
    let definition=volume_chain(&fixture,
        "printf '%s' \"$TOKEN\" > \"$AGENT_DURABLE_CONFIG\"; chmod 400 \"$AGENT_DURABLE_CONFIG\"; touch \"$TOKEN.ready\"; while test ! -f release; do sleep .02; done; echo configured",
        "test \"$(cat \"$AGENT_DURABLE_CONFIG\")\" = \"$TOKEN\"; test \"$(stat -c %a \"$AGENT_DURABLE_CONFIG\")\" = 400; printf '%s\\n' \"$TOKEN\"");
    let tasks=["first","second","third"].map(|token| (token,fixture.run(definition.clone(),json!({"overrides":{"containerOverrides":[
        {"name":"configure","environment":[{"name":"TOKEN","value":token}]},
        {"name":"runtime","environment":[{"name":"TOKEN","value":token}]}
    ]}}))));
    let deadline=Instant::now()+Duration::from_secs(5);
    while tasks.iter().any(|(token,_)| !fixture.root.join(format!("{token}.ready")).exists()) {
        fixture.tasks.tick().await.unwrap();
        assert!(Instant::now()<deadline);
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    for (token,task) in &tasks {
        let id=task["taskArn"].as_str().unwrap().rsplit('/').next().unwrap();
        assert_eq!(std::fs::read_to_string(fixture.root.join("state.sqlite.ecs-local").join(id).join("volumes/configuration/config")).unwrap(),*token);
    }
    std::fs::write(fixture.root.join("release"),"").unwrap();
    for (token,task) in tasks {
        let end=fixture.stopped(&task).await;
        assert_eq!(end["containers"][0]["exitCode"],0,"{end}");
        assert_eq!(end["containers"][1]["exitCode"],0);
        assert_eq!(fixture.events_for(&task,"runtime")[0]["message"],token);
    }
    assert_eq!(std::fs::read_dir(fixture.root.join("state.sqlite.ecs-local")).unwrap().count(),0);
}

#[tokio::test]
async fn local_volumes_cleanup_after_failure_cancellation_and_restart() {
    for mode in ["failure","cancel","restart"] {
        let mut fixture=Fixture::new();
        let definition=volume_chain(&fixture,"printf ready > \"$AGENT_DURABLE_CONFIG\"; touch initialized; while test ! -f finish; do sleep .02; done; exit 7","touch must-not-run");
        let task=fixture.run(definition,json!({}));
        let deadline=Instant::now()+Duration::from_secs(5);
        while !fixture.root.join("initialized").exists() {
            fixture.tasks.tick().await.unwrap();
            assert!(Instant::now()<deadline);
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let id=task["taskArn"].as_str().unwrap().rsplit('/').next().unwrap();
        let volume=fixture.root.join("state.sqlite.ecs-local").join(id).join("volumes/configuration/config");
        assert_eq!(std::fs::read_to_string(&volume).unwrap(),"ready");
        match mode {
            "failure" => std::fs::write(fixture.root.join("finish"),"").unwrap(),
            "cancel" => {fixture.tasks.handle(&fixture.ctx,"StopTask",&json!({"cluster":"local","task":task["taskArn"]})).unwrap();},
            _ => {fixture.tasks=ecs::Tasks::new(fixture.store.clone(),"/nonexistent/docker".into(),&fixture.root.join("state.sqlite")).unwrap()
                .local(&fixture.root.join("state.sqlite"),&fixture.root.join("images.json")).unwrap();}
        }
        let end=fixture.stopped(&task).await;
        assert_eq!(end["lastStatus"],"STOPPED");
        assert!(!volume.exists());
        assert!(!fixture.root.join("must-not-run").exists());
        assert_eq!(std::fs::read_dir(fixture.root.join("state.sqlite.ecs-local")).unwrap().count(),0);
    }
}

#[tokio::test]
async fn local_volume_path_arguments_workdir_and_unsupported_semantics() {
    let fixture=Fixture::new();
    let definition=|volume:Value,mounts:Value,command:Value| ecs::handle(&fixture.store,&fixture.ctx,"RegisterTaskDefinition",&json!({
        "family":"fixture","networkMode":"host","volumes":[volume],"containerDefinitions":[{"name":"main","image":"test:local","entryPoint":["sh","-ec"],"command":command,"workingDirectory":"/run/config/jobs/current","mountPoints":mounts,"environment":[{"name":"EMPTY","value":""}],"stopTimeout":1}]
    })).unwrap()["taskDefinition"]["taskDefinitionArn"].clone();
    let mounts=json!([{"sourceVolume":"configuration","containerPath":"/run/config"}]);
    let def=definition(json!({"name":"configuration"}),json!([{"sourceVolume":"configuration","containerPath":"/run/config"},{"sourceVolume":"configuration","containerPath":"/run/config2"}]),json!(["test -z \"$EMPTY\"; test \"$PWD\" = \"$0\"; test \"$1\" = \"$2\"; test ! -e file; printf value > file; test \"$(cat \"$1\")\" = value; echo shared", "/run/config/jobs/current", "/run/config/jobs/current/file", "/run/config2/jobs/current/file"]));
    // Nested working directories are created within each fresh task volume.
    for _ in 0..2 {
        let task=fixture.run(def.clone(),json!({}));
        assert_eq!(fixture.stopped(&task).await["containers"][0]["exitCode"],0);
        assert_eq!(fixture.events(&task)[0]["message"],"shared");
    }
    for (volume,mounts,args) in [
        (json!({"name":"configuration","host":{"sourcePath":"/var/data"}}),mounts.clone(),json!(["true"])),
        (json!({"name":"configuration","dockerVolumeConfiguration":{"scope":"task"}}),mounts.clone(),json!(["true"])),
        (json!({"name":"configuration"}),json!([{"sourceVolume":"configuration","containerPath":"/run/config"},{"sourceVolume":"configuration","containerPath":"/run/config/nested"}]),json!(["true"])),
        (json!({"name":"configuration"}),mounts.clone(),json!(["cat /run/config/file"])),
        (json!({"name":"configuration"}),mounts.clone(),json!(["true","/run/config/../elsewhere"]))
    ] {
        let def=definition(volume,mounts,args);
        assert!(fixture.tasks.handle(&fixture.ctx,"RunTask",&json!({"cluster":"local","taskDefinition":def})).is_err());
    }
    assert_eq!(std::fs::read_dir(fixture.root.join("state.sqlite.ecs-local")).unwrap().count(),0);
}

#[tokio::test]
async fn local_health_shell_start_period_retries_and_recovery() {
    let fixture=Fixture::new();
    let definition=ecs::handle(&fixture.store,&fixture.ctx,"RegisterTaskDefinition",&json!({"family":"fixture","networkMode":"host","containerDefinitions":[{
        "name":"main","image":"test:local","command":["-ec","sleep 60"],"stopTimeout":1,
        "environment":[{"name":"VALUE","value":"original"}],
        "healthCheck":{"command":["CMD-SHELL","printf x >> checked; test \"$VALUE\" = override && test -f ready"],"interval":5,"timeout":2,"retries":2,"startPeriod":30}
    }]})).unwrap()["taskDefinition"]["taskDefinitionArn"].clone();
    let task=fixture.run(definition,json!({"overrides":{"containerOverrides":[{"name":"main","environment":[{"name":"VALUE","value":"override"}]}]}}));
    let started=Instant::now();
    let deadline=started+Duration::from_secs(35);
    while started.elapsed()<Duration::from_secs(6) {
        fixture.tasks.tick().await.unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(std::fs::read_to_string(fixture.root.join("checked")).unwrap(),"x");
    assert_eq!(fixture.read(&task)["healthStatus"],"UNKNOWN","failure during start period is ignored");
    for (ready,status) in [(true,"HEALTHY"),(false,"UNHEALTHY"),(true,"HEALTHY")] {
        if ready { std::fs::write(fixture.root.join("ready"),"").unwrap(); } else {std::fs::remove_file(fixture.root.join("ready")).unwrap();}
        loop {
            fixture.tasks.tick().await.unwrap();
            let current=fixture.read(&task);
            if current["healthStatus"]==status {
                assert_eq!(current["containers"][0]["healthStatus"],status);
                break;
            }
            assert!(Instant::now()<deadline,"health never became {status}: {current}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        if status=="UNHEALTHY" {
            assert!(started.elapsed()<Duration::from_secs(30),"first success must end start-period grace");
            assert!(std::fs::read_to_string(fixture.root.join("checked")).unwrap().len()>=4,"retries must count two failures");
        }
    }
    fixture.tasks.handle(&fixture.ctx,"StopTask",&json!({"cluster":"local","task":task["taskArn"]})).unwrap();
    fixture.stopped(&task).await;
}

#[tokio::test]
async fn local_health_cmd_timeout_stop_and_restart_clean_probe_children() {
    for mode in ["timeout","stop","restart"] {
        let mut fixture=Fixture::new();
        let definition=ecs::handle(&fixture.store,&fixture.ctx,"RegisterTaskDefinition",&json!({"family":"fixture","networkMode":"host","containerDefinitions":[{
            "name":"main","image":"test:local","command":["-ec","sleep 60"],"stopTimeout":1,
            "healthCheck":{"command":["CMD","/bin/sh","-ec","sleep 60 & echo $! > probe-child; wait"],"interval":5,"timeout":2,"retries":1}
        }]})).unwrap()["taskDefinition"]["taskDefinitionArn"].clone();
        let task=fixture.run(definition,json!({}));
        let deadline=Instant::now()+Duration::from_secs(10);
        while !fixture.root.join("probe-child").exists() {
            fixture.tasks.tick().await.unwrap();
            assert!(Instant::now()<deadline);
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let pid=std::fs::read_to_string(fixture.root.join("probe-child")).unwrap().trim().parse::<i32>().unwrap();
        let other=fixture.run(fixture.definition("test:local","echo independent"),json!({}));
        assert_eq!(fixture.stopped(&other).await["containers"][0]["exitCode"],0);
        let mut previous=None;
        if mode=="timeout" {
            while fixture.read(&task)["healthStatus"]!="UNHEALTHY" {
                fixture.tasks.tick().await.unwrap();
                assert!(Instant::now()<deadline);
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            assert_eq!(fixture.read(&task)["lastStatus"],"RUNNING","failed standalone health does not stop runtime");
        } else if mode=="restart" {
            let replacement=ecs::Tasks::new(fixture.store.clone(),"/nonexistent/docker".into(),&fixture.root.join("state.sqlite")).unwrap()
                .local(&fixture.root.join("state.sqlite"),&fixture.root.join("images.json")).unwrap();
            previous=Some(std::mem::replace(&mut fixture.tasks,replacement));
        }
        if mode!="restart" { fixture.tasks.handle(&fixture.ctx,"StopTask",&json!({"cluster":"local","task":task["taskArn"]})).unwrap(); }
        fixture.stopped(&task).await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        let state=std::fs::read_to_string(format!("/proc/{pid}/stat")).ok().and_then(|value|value.rsplit_once(") ").map(|(_,rest)|rest.split_whitespace().next().unwrap().to_owned()));
        let _=nix::sys::signal::kill(nix::unistd::Pid::from_raw(pid),nix::sys::signal::Signal::SIGKILL);
        assert!(state.is_none_or(|value|value=="Z"),"probe child survived {mode}");
        drop(previous);
        assert_eq!(std::fs::read_dir(fixture.root.join("state.sqlite.ecs-local")).unwrap().count(),0);
    }
}

#[tokio::test]
async fn local_completed_health_probe_stays_successful_when_task_tick_is_delayed() {
    let fixture=Fixture::new();
    let definition=ecs::handle(&fixture.store,&fixture.ctx,"RegisterTaskDefinition",&json!({"family":"fixture","networkMode":"host","containerDefinitions":[{
        "name":"main","image":"test:local","command":["-ec","sleep 60"],"stopTimeout":1,
        "healthCheck":{"command":["CMD","/bin/true"],"interval":5,"timeout":2,"retries":1}
    }]})).unwrap()["taskDefinition"]["taskDefinitionArn"].clone();
    let task=fixture.run(definition,json!({}));
    fixture.tasks.tick().await.unwrap();
    tokio::time::sleep(Duration::from_millis(5100)).await;
    fixture.tasks.tick().await.unwrap();
    tokio::time::sleep(Duration::from_secs(3)).await;
    fixture.tasks.tick().await.unwrap();
    assert_eq!(fixture.read(&task)["healthStatus"],"HEALTHY");
    fixture.tasks.handle(&fixture.ctx,"StopTask",&json!({"cluster":"local","task":task["taskArn"]})).unwrap();
    fixture.stopped(&task).await;
}

#[cfg(all(feature = "scheduler", feature = "stepfunctions", feature = "iam", feature = "sts"))]
#[tokio::test]
async fn scheduled_native_cleanup_retries_committed_batches_across_executions() {
    use aws_mock::{scheduler, stepfunctions};
    let mut fixture = Fixture::new();
    scheduled_workflow_roles(&fixture);
    let data = fixture.root.join("cleanup.sqlite");
    rusqlite::Connection::open(&data).unwrap().execute_batch(
        "CREATE TABLE records(id INTEGER PRIMARY KEY,expires INTEGER);
         INSERT INTO records VALUES(1,99),(2,99),(3,99),(4,99),(5,100),(6,101),(7,NULL);
         CREATE TABLE effects(id INTEGER PRIMARY KEY);
         CREATE TABLE batches(attempt INTEGER PRIMARY KEY,removed INTEGER NOT NULL);"
    ).unwrap();
    std::fs::write(fixture.root.join("cleanup.py"), r#"import json, os, sqlite3, sys
with sqlite3.connect('cleanup.sqlite') as db:
    db.execute('BEGIN IMMEDIATE')
    rows = db.execute('SELECT id FROM records WHERE expires<=? ORDER BY expires,id LIMIT 2', (int(os.environ['CUTOFF']),)).fetchall()
    db.executemany('INSERT INTO effects(id) VALUES(?)', rows)
    db.executemany('DELETE FROM records WHERE id=?', rows)
    attempt = db.execute('SELECT coalesce(max(attempt),0)+1 FROM batches').fetchone()[0]
    db.execute('INSERT INTO batches VALUES(?,?)', (attempt,len(rows)))
print(json.dumps({'attempt':attempt,'removed':len(rows)}))
# Fail after committing: the next execution must resume, never repeat the effects.
sys.exit(75 if attempt == 1 else 0)
"#).unwrap();
    let definition = fixture.definition("test:local", "exec python3 cleanup.py");
    let machine = stepfunctions::handle(&fixture.store, &fixture.ctx, "CreateStateMachine", &json!({
        "name":"bounded-cleanup", "roleArn":"arn:aws:iam::123456789012:role/workflows",
        "definition":json!({"StartAt":"Cleanup", "States":{"Cleanup":{
            "Type":"Task", "Resource":"arn:aws:states:::ecs:runTask.sync", "End":true,
            "Parameters":{"Cluster":"local", "TaskDefinition":definition,
                "Overrides":{"ContainerOverrides":[{"Name":"main", "Environment":[{"Name":"CUTOFF", "Value.$":"$.cutoff"}]}]}}
        }}}).to_string()
    })).unwrap()["stateMachineArn"].clone();
    let response = scheduler::handle(&fixture.store, &fixture.ctx, &axum::http::Method::POST,
        &"/schedules/bounded-cleanup".parse().unwrap(), &axum::http::HeaderMap::new(),
        json!({"ScheduleExpression":"rate(1 hour)", "FlexibleTimeWindow":{"Mode":"OFF"},
            "Target":{"Arn":machine, "RoleArn":"arn:aws:iam::123456789012:role/scheduler", "Input":json!({"cutoff":"100"}).to_string()}
        }).to_string().into());
    assert!(response.status().is_success());
    let mut executions = std::collections::BTreeSet::new();
    for (occurrence, removed) in [2, 2, 1, 0].into_iter().enumerate() {
        if occurrence > 0 {
            // Advance only this recurrence's checkpoint instead of waiting an hour.
            fixture.store.lock().unwrap().execute("UPDATE scheduler_schedules SET due=?1 WHERE name='bounded-cleanup'", [chrono::Utc::now().timestamp_millis() as f64 / 1000.0]).unwrap();
        }
        assert_eq!(scheduler::tick(&fixture.store, &fixture.ctx.endpoint, &fixture.tasks).unwrap(), 1);
        let listed = stepfunctions::handle(&fixture.store, &fixture.ctx, "ListExecutions", &json!({"stateMachineArn":machine})).unwrap();
        let execution = listed["executions"].as_array().unwrap().iter()
            .map(|e|e["executionArn"].as_str().unwrap().to_owned())
            .find(|arn|!executions.contains(arn)).expect("new scheduled execution");
        executions.insert(execution.clone());
        assert_eq!(listed["executions"].as_array().unwrap().len(), occurrence+1);
        let deadline = Instant::now()+Duration::from_secs(8);
        let result = loop {
            fixture.tasks.tick().await.unwrap();
            stepfunctions::tick(&fixture.store).unwrap();
            if let Some(delivery) = stepfunctions::claim_ecs_task(&fixture.store, &fixture.ctx.endpoint).unwrap() {
                delivery.deliver(&fixture.store, &fixture.tasks, #[cfg(feature = "discovery")] None).await.unwrap();
            }
            let result = stepfunctions::handle(&fixture.store, &fixture.ctx, "DescribeExecution", &json!({"executionArn":execution})).unwrap();
            if result["status"] != "RUNNING" {break result;}
            assert!(Instant::now()<deadline,"cleanup did not settle: {result}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        assert_eq!(result["status"], if occurrence==0 {"FAILED"} else {"SUCCEEDED"}, "{result}");
        if occurrence==0 {
            assert_eq!(result["error"],"States.TaskFailed");
            let cause:Value=serde_json::from_str(result["cause"].as_str().unwrap()).unwrap();
            assert_eq!(cause["Containers"][0]["ExitCode"],75);
        }
        let history = stepfunctions::handle(&fixture.store, &fixture.ctx, "GetExecutionHistory", &json!({"executionArn":execution})).unwrap();
        assert_eq!(history["events"].as_array().unwrap().iter().filter(|e|e["type"]=="TaskSubmitted").count(),1);
        let db = rusqlite::Connection::open(&data).unwrap();
        assert_eq!(db.query_row("SELECT removed FROM batches WHERE attempt=?1", [occurrence as i64+1], |r|r.get::<_,i64>(0)).unwrap(),removed);
        assert_eq!(scheduler::tick(&fixture.store, &fixture.ctx.endpoint, &fixture.tasks).unwrap(),0);
        if occurrence==0 {
            // Recreate the native task runtime between scheduled executions.
            fixture.tasks=ecs::Tasks::new(fixture.store.clone(), "/nonexistent/docker".into(), &fixture.root.join("state.sqlite")).unwrap()
                .local(&fixture.root.join("state.sqlite"), &fixture.root.join("images.json")).unwrap();
        }
    }
    let db=rusqlite::Connection::open(&data).unwrap();
    let remaining:Vec<i64>=db.prepare("SELECT id FROM records ORDER BY id").unwrap().query_map([],|r|r.get(0)).unwrap().collect::<Result<_,_>>().unwrap();
    assert_eq!(remaining,vec![6,7],"unexpired and no-expiry records must survive");
    let effects:Vec<i64>=db.prepare("SELECT id FROM effects ORDER BY id").unwrap().query_map([],|r|r.get(0)).unwrap().collect::<Result<_,_>>().unwrap();
    assert_eq!(effects,vec![1,2,3,4,5]);
    assert_eq!(db.query_row("SELECT count(*) FROM batches",[],|r|r.get::<_,i64>(0)).unwrap(),4);
    assert_eq!(std::fs::read_dir(fixture.root.join("state.sqlite.ecs-local")).unwrap().count(),0);
}

#[tokio::test]
async fn local_readonly_and_numeric_user_are_host_metadata() {
    let fixture=Fixture::new();
    let definition=ecs::handle(&fixture.store,&fixture.ctx,"RegisterTaskDefinition",&json!({
        "family":"fixture","networkMode":"host","volumes":[{"name":"configuration"}],
        "containerDefinitions":[{"name":"main","image":"test:local","user":"1000:1000","readonlyRootFilesystem":true,
            "mountPoints":[{"sourceVolume":"configuration","containerPath":"/run/config","readOnly":true}],
            "environment":[{"name":"CONFIG","value":"/run/config/file"}],
            "command":["-ec","id -u > actual-uid; printf best-effort > \"$CONFIG\"; cat \"$CONFIG\""],"stopTimeout":1}]
    })).unwrap()["taskDefinition"]["taskDefinitionArn"].clone();
    let task=fixture.run(definition,json!({}));
    assert_eq!(fixture.stopped(&task).await["containers"][0]["exitCode"],0);
    assert_eq!(fixture.events(&task)[0]["message"],"best-effort");
    assert_eq!(std::fs::read(fixture.root.join("actual-uid")).unwrap(),std::process::Command::new("id").arg("-u").output().unwrap().stdout);
    let unsupported=ecs::handle(&fixture.store,&fixture.ctx,"RegisterTaskDefinition",&json!({"family":"named-user","networkMode":"host","containerDefinitions":[{"name":"main","image":"test:local","user":"app","command":["true"]}]})).unwrap()["taskDefinition"]["taskDefinitionArn"].clone();
    assert!(fixture.tasks.handle(&fixture.ctx,"RunTask",&json!({"cluster":"local","taskDefinition":unsupported})).unwrap_err().message.contains("numeric UID"));
}

#[cfg(feature="ssm")]
#[tokio::test]
async fn local_missing_secret_module_does_not_block_other_tasks() {
    let fixture=Fixture::new();
    let blocked=ecs::handle(&fixture.store,&fixture.ctx,"RegisterTaskDefinition",&json!({
        "family":"waiting-secret","networkMode":"host","containerDefinitions":[{"name":"main","image":"test:local",
            "secrets":[{"name":"DUMMY","valueFrom":"/local/unavailable"}],"command":["-ec","touch must-not-start"]}]
    })).unwrap()["taskDefinition"]["taskDefinitionArn"].clone();
    let waiting=fixture.run(blocked.clone(),json!({}));
    // The module becomes unavailable after admission; no external endpoint exists.
    fixture.store.lock().unwrap().execute("UPDATE ecs_task_definitions SET secret_sources=?1 WHERE arn=?2",
        rusqlite::params!["{\"ssm\":true}",blocked.as_str().unwrap()]).unwrap();
    let runnable=fixture.run(fixture.definition("test:local","echo unrelated-completed"),json!({}));
    let result=fixture.stopped(&runnable).await;
    assert_eq!(result["containers"][0]["exitCode"],0);
    assert_eq!(fixture.events(&runnable)[0]["message"],"unrelated-completed");
    assert_ne!(fixture.read(&waiting)["lastStatus"],"STOPPED");
    assert!(!fixture.root.join("must-not-start").exists());
    fixture.tasks.handle(&fixture.ctx,"StopTask",&json!({"cluster":"local","task":waiting["taskArn"]})).unwrap();
    assert_eq!(fixture.stopped(&waiting).await["lastStatus"],"STOPPED");
}

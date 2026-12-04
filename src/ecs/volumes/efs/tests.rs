use super::*;
use std::{path::PathBuf, sync::Arc};
struct Fixture {
    tasks: Tasks,
    path: PathBuf,
    ctx: Context,
}
impl Fixture {
    fn new() -> Self {
        let path = std::env::current_dir()
            .unwrap()
            .join(".work")
            .join(format!("efs-vol-{}", uuid::Uuid::new_v4().simple()));
        let database = path.join("state.sqlite");
        let store = Arc::new(Store::open(&database).unwrap());
        let tasks = Tasks::new(store, "/nonexistent/docker".into(), &database).unwrap();
        Self {
            tasks,
            path,
            ctx: Context {
                account: "111111111111".into(),
                region: "us-east-1".into(),
                endpoint: String::new(),
                identity: None,
                access_key: String::new(),
            },
        }
    }
    fn definition(&self, config: Value) -> Value {
        crate::ecs::handle(&self.tasks.store,&self.ctx,"RegisterTaskDefinition",&json!({"family":"volume","networkMode":"bridge","volumes":[{"name":"data","efsVolumeConfiguration":config}],"containerDefinitions":[{"name":"app","image":"alpine:3.21","memory":64,"mountPoints":[{"sourceVolume":"data","containerPath":"/data","readOnly":true}]}]})).unwrap()["taskDefinition"].clone()
    }
    fn run(&self) -> (Value, Value) {
        crate::ecs::handle(
            &self.tasks.store,
            &self.ctx,
            "CreateCluster",
            &json!({"clusterName":"app"}),
        )
        .unwrap();
        let task = self
            .tasks
            .handle(
                &self.ctx,
                "RunTask",
                &json!({"cluster":"app","taskDefinition":"volume"}),
            )
            .unwrap()["tasks"][0]
            .clone();
        let internal: String = self
            .tasks
            .store
            .lock()
            .unwrap()
            .query_row(
                "SELECT internal FROM ecs_tasks WHERE arn=?1",
                [task["taskArn"].as_str().unwrap()],
                |r| r.get(0),
            )
            .unwrap();
        (task, serde_json::from_str(&internal).unwrap())
    }
    fn catalog(&self) {
        self.tasks.store.lock().unwrap().execute_batch("CREATE TABLE IF NOT EXISTS efs_resources(account TEXT,region TEXT,id TEXT,kind TEXT,parent TEXT,token TEXT,document TEXT,settings TEXT,PRIMARY KEY(account,region,id));").unwrap();
    }
    fn fs(&self) -> Value {
        json!({"FileSystemId":"fs-one","OwnerId":self.ctx.account,"LifeCycleState":"available"})
    }
    fn insert(&self, id: &str, doc: Value) {
        self.tasks.store.lock().unwrap().execute("INSERT INTO efs_resources(account,region,id,kind,token,document,settings) VALUES(?1,?2,?3,'fs',?3,?4,'{}')",params![self.ctx.account,self.ctx.region,id,doc.to_string()]).unwrap();
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}
#[test]
fn validation_and_access_point_posix_scope() {
    let f = Fixture::new();
    for config in [
        json!({}),
        json!({"fileSystemId":"fs-../escape"}),
        json!({"fileSystemId":"fs-one","rootDirectory":12}),
        json!({"fileSystemId":"fs-one","transitEncryptionPort":0}),
        json!({"fileSystemId":"fs-one","authorizationConfig":{"accessPointId":"fsap-one"}}),
    ] {
        assert!(validate(&config).is_err(), "{config}");
    }
    let base = json!({"fileSystemId":"fs-one"});
    let a = settings("owner", &f.ctx, "efs", &base, &f.fs(), None).unwrap();
    for root in ["", "/", "//", " / "] {
        let config = json!({"fileSystemId":"fs-one","rootDirectory":root});
        assert_eq!(
            settings("owner", &f.ctx, "efs", &config, &f.fs(), None).unwrap(),
            a
        );
    }
    let config = json!({"fileSystemId":"fs-one","rootDirectory":"/team"});
    let root = settings("owner", &f.ctx, "efs", &config, &f.fs(), None).unwrap();
    assert_ne!(root["name"], a["name"]);
    for spelling in ["team", "/team/", "//team///", " /team "] {
        let equivalent = json!({"fileSystemId":"fs-one","rootDirectory":spelling});
        assert_eq!(
            settings("owner", &f.ctx, "efs", &equivalent, &f.fs(), None).unwrap()["name"],
            root["name"]
        );
    }
    let mut elsewhere = f.ctx.clone();
    elsewhere.region = "us-west-2".into();
    assert_ne!(
        settings("owner", &elsewhere, "efs", &config, &f.fs(), None).unwrap()["name"],
        root["name"]
    );
    elsewhere.account = "222222222222".into();
    elsewhere.region = f.ctx.region.clone();
    let mut other_fs = f.fs();
    other_fs["OwnerId"] = json!(elsewhere.account);
    assert_ne!(
        settings("owner", &elsewhere, "efs", &config, &other_fs, None).unwrap()["name"],
        root["name"]
    );
    assert_ne!(
        root["name"],
        settings("owner", &f.ctx, "local", &config, &f.fs(), None).unwrap()["name"]
    );
    let config = json!({"fileSystemId":"fs-one","authorizationConfig":{"accessPointId":"fsap-one"},"transitEncryption":"ENABLED"});
    let mut ap = json!({"AccessPointId":"fsap-one","FileSystemId":"fs-one","OwnerId":f.ctx.account,"LifeCycleState":"available","RootDirectory":{"Path":"/team","CreationInfo":{"OwnerUid":4294967294u64,"OwnerGid":2000,"Permissions":"2770"}},"PosixUser":{"Uid":1000,"Gid":2000,"SecondaryGids":[3000,2000]}});
    let scoped = settings("owner", &f.ctx, "efs", &config, &f.fs(), Some(&ap)).unwrap();
    assert_ne!(scoped["name"], root["name"]);
    let mut ignored_root = config.clone();
    ignored_root["rootDirectory"] = json!("/ignored");
    assert_eq!(
        settings("owner", &f.ctx, "efs", &ignored_root, &f.fs(), Some(&ap)).unwrap()["name"],
        scoped["name"]
    );
    assert_eq!(scoped["creation"]["uid"], 4294967294u64);
    assert_eq!(scoped["groups"], json!(["2000", "3000"]));
    ap["FileSystemId"] = json!("fs-other");
    assert_eq!(
        settings("owner", &f.ctx, "efs", &config, &f.fs(), Some(&ap))
            .unwrap_err()
            .code,
        "TaskVolumeSetupFailed"
    );
    ap["FileSystemId"] = json!("fs-one");
    ap["RootDirectory"]["CreationInfo"]["Permissions"] = json!("777;echo bad");
    assert!(settings("owner", &f.ctx, "efs", &config, &f.fs(), Some(&ap)).is_err());
}
#[tokio::test]
async fn local_resolution_is_atomic_persistent_and_does_not_replace_other_task_state() {
    let f = Fixture::new();
    f.catalog();
    f.insert("fs-one", f.fs());
    f.definition(json!({"fileSystemId":"fs-one"}));
    let (task, mut internal) = f.run();
    assert_eq!(internal["efsSource"], "local");
    f.tasks.store.lock().unwrap().execute_batch("CREATE TRIGGER fail_snapshot BEFORE UPDATE OF internal ON ecs_tasks BEGIN SELECT RAISE(FAIL,'snapshot failure'); END;").unwrap();
    assert!(resolve(&f.tasks, &task, &mut internal).await.is_err());
    assert!(internal["efsVolumes"].is_null());
    f.tasks.store.lock().unwrap().execute_batch("DROP TRIGGER fail_snapshot; UPDATE ecs_tasks SET internal=json_set(internal,'$.unrelated','retained');").unwrap();
    resolve(&f.tasks, &task, &mut internal).await.unwrap();
    let value: String = f
        .tasks
        .store
        .lock()
        .unwrap()
        .query_row("SELECT internal FROM ecs_tasks", [], |r| r.get(0))
        .unwrap();
    let saved: Value = serde_json::from_str(&value).unwrap();
    assert_eq!(saved["unrelated"], "retained");
    assert_eq!(saved["efsVolumes"], internal["efsVolumes"]);
    // Saved snapshots remain usable after the catalog disappears. New tasks
    // still need their original catalog; they cannot bind to a different owner.
    f.tasks
        .store
        .lock()
        .unwrap()
        .execute("DELETE FROM efs_resources", [])
        .unwrap();
    resolve(&f.tasks, &task, &mut internal).await.unwrap();
    let (next, mut state) = f.run();
    assert_eq!(
        resolve(&f.tasks, &next, &mut state).await.unwrap_err().code,
        "TaskVolumeSetupFailed"
    );
    let container = &internal["definition"]["containerDefinitions"][0];
    let mut native = json!({"HostConfig":{}});
    super::super::mounts(container, &internal, &mut native);
    assert_eq!(native["HostConfig"]["Mounts"][0]["ReadOnly"], true);
    assert_eq!(
        native["HostConfig"]["Mounts"][0]["VolumeOptions"]["NoCopy"],
        true
    );
}
#[cfg(feature = "discovery")]
#[tokio::test]
async fn discovered_owner_survives_local_catalog_addition_and_cancellation_during_lookup() {
    use axum::{Json, Router, http::HeaderMap, routing::get};
    let mut f = Fixture::new();
    // Exercise independent ownership even when this test executable contains EFS.
    f.tasks
        .store
        .lock()
        .unwrap()
        .execute_batch("DROP TABLE IF EXISTS efs_resources;")
        .unwrap();
    let definition = f.definition(json!({"fileSystemId":"fs-one"}));
    assert_eq!(
        source(&*f.tasks.store.lock().unwrap(), &definition).unwrap(),
        "efs"
    );
    f.catalog(); // A later build adds the local module; it must not take over.
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let (signal, gate) = (entered.clone(), release.clone());
    let fs = f.fs();
    let app = Router::new().route(
        "/2015-02-01/file-systems",
        get(move |headers: HeaderMap| {
            let (signal, gate, fs) = (signal.clone(), gate.clone(), fs.clone());
            async move {
                assert!(
                    headers["authorization"]
                        .to_str()
                        .unwrap()
                        .contains("111111111111/19700101/us-east-1/elasticfilesystem/")
                );
                signal.notify_one();
                gate.notified().await;
                Json(json!({"FileSystems":[fs]}))
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let discovery = f.path.join("endpoints.json");
    std::fs::write(&discovery, json!({"services":{"efs":endpoint}}).to_string()).unwrap();
    f.tasks.discovered = Some(crate::discovery::Discovery::new(discovery).unwrap());
    let (task, mut internal) = f.run();
    let lookup = resolve(&f.tasks, &task, &mut internal);
    let cancel = async {
        entered.notified().await;
        // If the async lookup held the DB lock, this would deadlock.
        f.tasks
            .handle(
                &f.ctx,
                "StopTask",
                &json!({"cluster":"app","task":task["taskArn"]}),
            )
            .unwrap();
        release.notify_one();
    };
    let (result, ()) = tokio::join!(lookup, cancel);
    assert!(result.is_err());
    assert!(internal["efsVolumes"].is_null());
    let (task, mut internal) = f.run();
    let lookup = resolve(&f.tasks, &task, &mut internal);
    let resume = async {
        entered.notified().await;
        release.notify_one();
    };
    let (result, ()) = tokio::join!(lookup, resume);
    result.unwrap();
    assert_eq!(internal["efsSource"], "efs");
    assert!(internal["efsVolumes"]["data"]["name"].is_string());
    server.abort();
}

#![cfg(all(
    feature = "cli",
    feature = "eks",
    feature = "ec2",
    feature = "iam",
    feature = "sts",
    feature = "autoscaling",
    feature = "logs",
    target_os = "linux",
    target_arch = "x86_64"
))]
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value, json};
use std::{
    fs,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};
use tokio::process::{Child, Command};

struct Workspace(PathBuf);
impl Drop for Workspace {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!("Native EKS failure workspace: {}", self.0.display());
        } else {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
}
struct Server {
    child: Child,
    endpoint: String,
}
impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.start_kill();
    }
}
impl Server {
    async fn start(root: &Path) -> Self {
        let repo = Path::new(env!("CARGO_MANIFEST_DIR"));
        let log = fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(root.join("server.log"))
            .unwrap();
        let mut child = Command::new(env!("CARGO_BIN_EXE_aws-mock"))
            .args(["--bind", "127.0.0.1:0", "--data"])
            .arg(root.join("state.sqlite"))
            .arg("--endpoint-file")
            .arg(root.join("endpoint.json"))
            .arg("--eks-native")
            .env("AWS_MOCK_QEMU", repo.join(".tools/qemu/run"))
            .env("AWS_MOCK_QEMU_IMG", repo.join(".tools/qemu/img"))
            .env(
                "AWS_MOCK_EKS_IMAGE",
                repo.join(".tools/images/debian-12-genericcloud-amd64.qcow2"),
            )
            .env("AWS_MOCK_EKS_RUNTIME", repo.join(".tools/eks"))
            .env("AWS_MOCK_DOCKER", root.join("docker-must-not-be-used"))
            .env_remove("AWS_MOCK_SERVICE_ENDPOINTS")
            .env_remove("AWS_MOCK_ENDPOINT")
            .env_remove("AWS_MOCK_EKS_RUNTIME_HOST")
            .stdout(log.try_clone().unwrap())
            .stderr(log)
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            assert!(
                child.try_wait().unwrap().is_none(),
                "{}",
                fs::read_to_string(root.join("server.log")).unwrap()
            );
            if let Ok(bytes) = fs::read(root.join("endpoint.json")) {
                if let Ok(v) = serde_json::from_slice::<Value>(&bytes) {
                    if v["pid"].as_u64() == child.id().map(u64::from) {
                        return Self {
                            child,
                            endpoint: v["services"]["eks"].as_str().unwrap().into(),
                        };
                    }
                }
            }
            assert!(Instant::now() < deadline);
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
}
fn http() -> reqwest::Client {
    reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(20))
        .build()
        .unwrap()
}
fn auth(service: &str) -> String {
    format!(
        "AWS4-HMAC-SHA256 Credential=test/20261204/us-east-1/{service}/aws4_request, SignedHeaders=host, Signature=local"
    )
}
async fn request(client: &reqwest::Client, method: &str, url: &str, body: Value) -> Value {
    let response = client
        .request(method.parse().unwrap(), url)
        .header("authorization", auth("eks"))
        .json(&body)
        .send()
        .await
        .unwrap();
    let status = response.status();
    let text = response.text().await.unwrap();
    assert!(status.is_success(), "{method} {url}: {status} {text}");
    serde_json::from_str(&text).unwrap()
}
async fn query(
    client: &reqwest::Client,
    endpoint: &str,
    service: &str,
    action: &str,
    values: &[(&str, &str)],
    field: &str,
) -> String {
    let mut form = vec![
        ("Action", action),
        (
            "Version",
            if service == "ec2" {
                "2016-11-15"
            } else {
                "2010-05-08"
            },
        ),
    ];
    form.extend_from_slice(values);
    let response = client
        .post(endpoint)
        .header("authorization", auth(service))
        .form(&form)
        .send()
        .await
        .unwrap();
    let status = response.status();
    let text = response.text().await.unwrap();
    assert!(status.is_success(), "{action}: {status} {text}");
    roxmltree::Document::parse(&text)
        .unwrap()
        .descendants()
        .find(|n| n.has_tag_name(field))
        .and_then(|n| n.text())
        .unwrap()
        .to_owned()
}
async fn active(client: &reqwest::Client, endpoint: &str, path: &str, key: &str) -> Value {
    let deadline = Instant::now() + Duration::from_secs(600);
    loop {
        let v = request(client, "GET", &format!("{endpoint}{path}"), json!({})).await;
        let item = &v[key];
        if item["status"] == "ACTIVE" {
            return item.clone();
        }
        assert!(
            !matches!(item["status"].as_str(), Some("FAILED" | "CREATE_FAILED")),
            "{v}"
        );
        assert!(Instant::now() < deadline, "{v}");
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
}
async fn admin(client: &reqwest::Client, endpoint: &str) -> (reqwest::Client, String) {
    let v = request(
        client,
        "GET",
        &format!("{endpoint}/_aws/eks/clusters/app/kubeconfig"),
        json!({}),
    )
    .await;
    let cluster = &v["clusters"][0]["cluster"];
    let user = &v["users"][0]["user"];
    let mut identity = STANDARD
        .decode(user["client-certificate-data"].as_str().unwrap())
        .unwrap();
    identity.extend(
        STANDARD
            .decode(user["client-key-data"].as_str().unwrap())
            .unwrap(),
    );
    let ca = STANDARD
        .decode(cluster["certificate-authority-data"].as_str().unwrap())
        .unwrap();
    (
        reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(30))
            .add_root_certificate(reqwest::Certificate::from_pem(&ca).unwrap())
            .identity(reqwest::Identity::from_pem(&identity).unwrap())
            .build()
            .unwrap(),
        cluster["server"].as_str().unwrap().into(),
    )
}
async fn logs(client: &reqwest::Client, endpoint: &str, group: &str, needle: &str) {
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        let response = client
            .post(endpoint)
            .header("x-amz-target", "Logs_20140328.FilterLogEvents")
            .json(&json!({"logGroupName":group,"filterPattern":format!("\"{needle}\"")}))
            .send()
            .await
            .unwrap();
        let v: Value = response.json().await.unwrap();
        if v["events"].as_array().is_some_and(|events| {
            events
                .iter()
                .any(|e| e["message"].as_str().is_some_and(|m| m.contains(needle)))
        }) {
            return;
        }
        assert!(Instant::now() < deadline, "Missing {needle}: {v}");
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
}
fn qemu_pids(root: &Path) -> Vec<u32> {
    let mut pids: Vec<u32> = fs::read_dir("/proc")
        .unwrap()
        .filter_map(Result::ok)
        .filter_map(|e| {
            let pid = e.file_name().to_str()?.parse().ok()?;
            let bytes = fs::read(e.path().join("cmdline")).ok()?;
            let cmd = String::from_utf8_lossy(&bytes);
            (cmd.contains("qemu-system-x86_64")
                && cmd.contains(root.to_str().unwrap())
                && cmd.contains("disk.qcow2"))
            .then_some(pid)
        })
        .collect();
    pids.sort_unstable();
    pids
}
#[tokio::test]
#[ignore = "boots real k3s control-plane and worker VMs; run scripts/install-eks-runtime.sh first"]
async fn native_cluster_workers_network_logs_and_restart() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join(".work")
        .join(format!("eks-native-test-{}", uuid::Uuid::new_v4().simple()));
    fs::create_dir_all(&root).unwrap();
    let _workspace = Workspace(root.clone());
    let mut server = Server::start(&root).await;
    let client = http();
    let endpoint = server.endpoint.clone();
    let vpc = query(
        &client,
        &endpoint,
        "ec2",
        "CreateVpc",
        &[("CidrBlock", "10.80.0.0/16")],
        "vpcId",
    )
    .await;
    let mut subnets = Vec::new();
    for (cidr, zone) in [
        ("10.80.0.0/24", "us-east-1a"),
        ("10.80.1.0/24", "us-east-1b"),
    ] {
        subnets.push(
            query(
                &client,
                &endpoint,
                "ec2",
                "CreateSubnet",
                &[
                    ("VpcId", &vpc),
                    ("CidrBlock", cidr),
                    ("AvailabilityZone", zone),
                ],
                "subnetId",
            )
            .await,
        );
    }
    request(&client,"POST",&format!("{endpoint}/clusters"),json!({"name":"app","roleArn":"arn:aws:iam::000000000000:role/cluster","version":"1.35","resourcesVpcConfig":{"subnetIds":subnets}})).await;
    active(&client, &endpoint, "/clusters/app", "cluster").await;
    let (kube, api) = admin(&client, &endpoint).await;
    // An in-guest reboot must return control to the owner so it can configure
    // and start k3s again. The guest keeps k3s disabled for final-log recovery.
    let before = request(&kube, "GET", &format!("{api}/api/v1/nodes"), json!({})).await;
    let control = &before["items"][0];
    let marker = request(&kube, "POST", &format!("{api}/api/v1/namespaces/default/configmaps"),
        json!({"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"guest-reboot"},"data":{"value":"retained"}})).await;
    let pids = qemu_pids(&root);
    assert_eq!(pids.len(), 1);
    let command = fs::read(format!("/proc/{}/cmdline", pids[0])).unwrap();
    let command = String::from_utf8_lossy(&command);
    let ssh_port = command
        .split("hostfwd=tcp:127.0.0.1:")
        .nth(1)
        .unwrap()
        .split("-:22")
        .next()
        .unwrap();
    let machine = fs::read_dir(root.join("state.sqlite.eks"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let output = tokio::time::timeout(
        Duration::from_secs(30),
        Command::new("ssh")
            .args([
                "-o",
                "BatchMode=yes",
                "-o",
                "IdentitiesOnly=yes",
                "-o",
                "StrictHostKeyChecking=yes",
                "-o",
            ])
            .arg(format!(
                "UserKnownHostsFile={}",
                machine.join("known_hosts").display()
            ))
            .arg("-i")
            .arg(machine.join("key"))
            .args([
                "-p",
                ssh_port,
                "root@127.0.0.1",
                "systemd-run --quiet --on-active=1s /sbin/reboot",
            ])
            .kill_on_drop(true)
            .output(),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let deadline = Instant::now() + Duration::from_secs(240);
    loop {
        if let Ok(response) = kube.get(format!("{api}/api/v1/nodes")).send().await {
            if response.status().is_success() {
                let nodes: Value = response.json().await.unwrap();
                if let Some(node) = nodes["items"].as_array().unwrap().first() {
                    assert_eq!(node["metadata"]["uid"], control["metadata"]["uid"]);
                    if node["status"]["nodeInfo"]["bootID"]
                        != control["status"]["nodeInfo"]["bootID"]
                        && node["status"]["conditions"]
                            .as_array()
                            .unwrap()
                            .iter()
                            .any(|c| c["type"] == "Ready" && c["status"] == "True")
                    {
                        break;
                    }
                }
            }
        }
        assert!(
            Instant::now() < deadline,
            "Kubernetes did not recover after an in-guest reboot"
        );
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
    let retained = request(
        &kube,
        "GET",
        &format!("{api}/api/v1/namespaces/default/configmaps/guest-reboot"),
        json!({}),
    )
    .await;
    assert_eq!(retained["metadata"]["uid"], marker["metadata"]["uid"]);
    assert_eq!(retained["data"]["value"], "retained");
    eprintln!("native EKS: in-guest reboot preserves Kubernetes data and node identity");
    let trust=json!({"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"ec2.amazonaws.com"},"Action":"sts:AssumeRole"}]}).to_string();
    let role = query(
        &client,
        &endpoint,
        "iam",
        "CreateRole",
        &[
            ("RoleName", "workers"),
            ("AssumeRolePolicyDocument", &trust),
        ],
        "Arn",
    )
    .await;
    request(&client,"POST",&format!("{endpoint}/clusters/app/node-groups"),json!({"nodegroupName":"workers","nodeRole":role,"subnets":subnets,"scalingConfig":{"minSize":0,"maxSize":2,"desiredSize":1},"labels":{"pool":"native"}})).await;
    active(
        &client,
        &endpoint,
        "/clusters/app/node-groups/workers",
        "nodegroup",
    )
    .await;
    eprintln!("native EKS: control plane and managed worker active");
    let nodes = request(&kube, "GET", &format!("{api}/api/v1/nodes"), json!({})).await;
    let nodes = nodes["items"].as_array().unwrap();
    assert_eq!(nodes.len(), 2);
    let control = nodes
        .iter()
        .find(|n| n["metadata"]["labels"]["eks.amazonaws.com/nodegroup"].is_null())
        .unwrap();
    let worker = nodes
        .iter()
        .find(|n| n["metadata"]["labels"]["pool"] == "native")
        .unwrap();
    let worker_uid = worker["metadata"]["uid"].clone();
    let mut worker_boot = worker["status"]["nodeInfo"]["bootID"].clone();
    let worker_name = worker["metadata"]["name"].as_str().unwrap().to_owned();
    let image = "docker.io/rancher/mirrored-library-busybox:1.37.0";
    for (name, node, command) in [
        (
            "web",
            control["metadata"]["name"].as_str().unwrap(),
            "mkdir -p /www; echo native-eks-http > /www/index.html; httpd -f -p 8080 -h /www",
        ),
        (
            "client",
            &worker_name,
            "until wget -qO- http://web.default.svc.cluster.local:8080; do sleep 1; done; echo native-eks-worker; sleep 3600",
        ),
    ] {
        request(&kube,"POST",&format!("{api}/api/v1/namespaces/default/pods"),json!({"apiVersion":"v1","kind":"Pod","metadata":{"name":name,"labels":{"app":name}},"spec":{"nodeName":node,"terminationGracePeriodSeconds":1,"containers":[{"name":name,"image":image,"imagePullPolicy":"Never","command":["sh","-c",command]}]}})).await;
    }
    request(&kube,"POST",&format!("{api}/api/v1/namespaces/default/services"),json!({"apiVersion":"v1","kind":"Service","metadata":{"name":"web"},"spec":{"selector":{"app":"web"},"ports":[{"port":8080}]}})).await;
    logs(
        &client,
        &endpoint,
        "/aws/containerinsights/app/application",
        "native-eks-http",
    )
    .await;
    logs(
        &client,
        &endpoint,
        "/aws/containerinsights/app/application",
        "native-eks-worker",
    )
    .await;
    logs(&client, &endpoint, "/aws/eks/app/cluster", "Starting k3s").await;
    let workload_url = format!("{api}/api/v1/namespaces/default/pods/client");
    let before = request(&kube, "GET", &workload_url, json!({})).await;
    let original_container = before["status"]["containerStatuses"][0]["containerID"].clone();
    assert!(original_container.as_str().is_some_and(|v| !v.is_empty()));
    request(&client,"POST",&format!("{endpoint}/clusters/app/node-groups/workers/update-config"),json!({"labels":{"addOrUpdateLabels":{"pool":"updated"}},"taints":{"addOrUpdateTaints":[{"key":"dedicated","value":"native","effect":"NO_SCHEDULE"}]}})).await;
    active(
        &client,
        &endpoint,
        "/clusters/app/node-groups/workers",
        "nodegroup",
    )
    .await;
    let updated = request(
        &kube,
        "GET",
        &format!("{api}/api/v1/nodes/{worker_name}"),
        json!({}),
    )
    .await;
    assert_eq!(updated["metadata"]["labels"]["pool"], "updated");
    assert!(
        updated["spec"]["taints"]
            .as_array()
            .unwrap()
            .iter()
            .any(|t| t["key"] == "dedicated" && t["effect"] == "NoSchedule")
    );
    // Observe beyond systemd's stop allowance: an asynchronous restart can
    // initially leave the old container status visible in the Kubernetes API.
    let stable_until = Instant::now() + Duration::from_secs(60);
    loop {
        let current = request(&kube, "GET", &workload_url, json!({})).await;
        assert_eq!(
            current["status"]["containerStatuses"][0]["containerID"],
            original_container
        );
        assert_eq!(
            current["status"]["containerStatuses"][0]["restartCount"],
            before["status"]["containerStatuses"][0]["restartCount"]
        );
        if Instant::now() >= stable_until {
            break;
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
    eprintln!("native EKS: label and taint updates preserve running containers");
    let instance = worker["spec"]["providerID"]
        .as_str()
        .unwrap()
        .rsplit('/')
        .next()
        .unwrap();
    let db = rusqlite::Connection::open(root.join("state.sqlite")).unwrap();
    db.busy_timeout(Duration::from_secs(10)).unwrap();
    db.execute_batch("CREATE TRIGGER fail_worker_reboot BEFORE UPDATE OF attributes ON ec2_resources WHEN json_extract(OLD.attributes,'$.restartRequested') IS NOT NULL AND json_extract(NEW.attributes,'$.restartRequested') IS NULL BEGIN SELECT RAISE(FAIL,'injected reboot completion failure'); END").unwrap();
    assert_eq!(
        query(
            &client,
            &endpoint,
            "ec2",
            "RebootInstances",
            &[("InstanceId.1", instance)],
            "return",
        )
        .await,
        "true"
    );
    let deadline = Instant::now() + Duration::from_secs(600);
    loop {
        let node = request(
            &kube,
            "GET",
            &format!("{api}/api/v1/nodes/{worker_name}"),
            json!({}),
        )
        .await;
        assert_eq!(node["metadata"]["uid"], worker_uid);
        if node["status"]["nodeInfo"]["bootID"] != worker_boot
            && node["status"]["conditions"]
                .as_array()
                .unwrap()
                .iter()
                .any(|c| c["type"] == "Ready" && c["status"] == "True")
        {
            worker_boot = node["status"]["nodeInfo"]["bootID"].clone();
            break;
        }
        assert!(
            Instant::now() < deadline,
            "Worker did not recover during checkpoint failure"
        );
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
    let pids = qemu_pids(&root);
    assert_eq!(pids.len(), 2);
    let stable_until = Instant::now() + Duration::from_secs(30);
    loop {
        let pending: bool = db.query_row("SELECT json_extract(attributes,'$.restartRequested') IS NOT NULL FROM ec2_resources WHERE kind='instance' AND id=?1", [instance], |r| r.get(0)).unwrap();
        assert!(pending, "Injected checkpoint failure was not exercised");
        assert_eq!(qemu_pids(&root), pids, "Reboot retry replaced a running VM");
        let node = request(
            &kube,
            "GET",
            &format!("{api}/api/v1/nodes/{worker_name}"),
            json!({}),
        )
        .await;
        assert_eq!(node["metadata"]["uid"], worker_uid);
        assert_eq!(node["status"]["nodeInfo"]["bootID"], worker_boot);
        if Instant::now() >= stable_until {
            break;
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
    db.execute_batch("DROP TRIGGER fail_worker_reboot").unwrap();
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let pending: bool = db.query_row("SELECT json_extract(attributes,'$.restartRequested') IS NOT NULL FROM ec2_resources WHERE kind='instance' AND id=?1", [instance], |r| r.get(0)).unwrap();
        if !pending {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "Reboot completion did not recover"
        );
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
    assert_eq!(qemu_pids(&root), pids);
    drop(db);
    eprintln!("native EKS: reboot survives failed completion writes without repeated restarts");
    let marker=request(&kube,"POST",&format!("{api}/api/v1/namespaces/default/configmaps"),json!({"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"persistent"},"data":{"value":"retained"}})).await;
    eprintln!("native EKS: workloads and CloudWatch logs verified; testing owner crash");
    let pids = qemu_pids(&root);
    assert_eq!(pids.len(), 2);
    server.child.kill().await.unwrap();
    let deadline = Instant::now() + Duration::from_secs(15);
    while !qemu_pids(&root).is_empty() {
        assert!(Instant::now() < deadline, "VMs survived owner crash");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    server = Server::start(&root).await;
    assert_eq!(server.endpoint, endpoint);
    let deadline = Instant::now() + Duration::from_secs(600);
    let mut reported = Instant::now() - Duration::from_secs(30);
    loop {
        let result = kube
            .get(format!(
                "{api}/api/v1/namespaces/default/configmaps/persistent"
            ))
            .send()
            .await;
        match result {
            Ok(response) if response.status().is_success() => {
                let v: Value = response.json().await.unwrap();
                assert_eq!(v["metadata"]["uid"], marker["metadata"]["uid"]);
                assert_eq!(v["data"]["value"], "retained");
                eprintln!("native EKS: Kubernetes data recovered");
                break;
            }
            result => {
                if reported.elapsed() > Duration::from_secs(30) {
                    eprintln!("waiting for recovered Kubernetes: {result:?}");
                    reported = Instant::now();
                }
            }
        }
        assert!(Instant::now() < deadline);
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
    // A saved ACTIVE node alone is insufficient: require a current, Ready worker.
    loop {
        let v = request(
            &kube,
            "GET",
            &format!("{api}/api/v1/nodes/{worker_name}"),
            json!({}),
        )
        .await;
        assert_eq!(v["metadata"]["uid"], worker_uid);
        assert_eq!(v["metadata"]["labels"]["pool"], "updated");
        assert!(
            v["spec"]["taints"]
                .as_array()
                .unwrap()
                .iter()
                .any(|t| t["key"] == "dedicated" && t["effect"] == "NoSchedule")
        );
        if v["status"]["conditions"]
            .as_array()
            .unwrap()
            .iter()
            .any(|c| c["type"] == "Ready" && c["status"] == "True")
            && qemu_pids(&root).len() == 2
            && v["status"]["nodeInfo"]["bootID"] != worker_boot
        {
            break;
        }
        assert!(Instant::now() < deadline);
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
    request(&kube,"POST",&format!("{api}/api/v1/namespaces/default/pods"),json!({"apiVersion":"v1","kind":"Pod","metadata":{"name":"after-restart"},"spec":{"nodeName":worker_name,"restartPolicy":"Never","containers":[{"name":"check","image":image,"imagePullPolicy":"Never","command":["sh","-c","wget -qO- http://web.default.svc.cluster.local:8080 && echo native-eks-restarted"]}]}})).await;
    logs(
        &client,
        &endpoint,
        "/aws/containerinsights/app/application",
        "native-eks-restarted",
    )
    .await;
    request(
        &client,
        "DELETE",
        &format!("{endpoint}/clusters/app/node-groups/workers"),
        json!({}),
    )
    .await;
    let deadline = Instant::now() + Duration::from_secs(180);
    loop {
        let r = client
            .get(format!("{endpoint}/clusters/app/node-groups/workers"))
            .header("authorization", auth("eks"))
            .send()
            .await
            .unwrap();
        if r.status() == 404 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "Worker deletion stalled: {}",
            r.text().await.unwrap()
        );
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
    request(
        &client,
        "DELETE",
        &format!("{endpoint}/clusters/app"),
        json!({}),
    )
    .await;
    loop {
        let r = client
            .get(format!("{endpoint}/clusters/app"))
            .header("authorization", auth("eks"))
            .send()
            .await
            .unwrap();
        if r.status() == 404 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "Cluster deletion stalled: {}",
            r.text().await.unwrap()
        );
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
    eprintln!("native EKS: recovered workloads and deleted cluster");
    assert!(qemu_pids(&root).is_empty());
    assert_eq!(
        fs::read_dir(root.join("state.sqlite.eks")).unwrap().count(),
        0
    );
    logs(
        &client,
        &endpoint,
        "/aws/containerinsights/app/application",
        "native-eks-worker",
    )
    .await;
    server.child.kill().await.unwrap();
}

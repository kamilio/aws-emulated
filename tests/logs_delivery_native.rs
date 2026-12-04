#![cfg(all(feature = "logs", feature = "discovery"))]
use serde_json::{Value, json};
use std::{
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
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
async fn start(root: &Path, service: &str) -> (Process, String) {
    let directory = root.join(service);
    std::fs::create_dir_all(&directory).unwrap();
    let output = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(directory.join("server.log"))
        .unwrap();
    let binary = std::env::var(format!("AWS_MOCK_{}_BINARY", service.to_uppercase())).unwrap();
    let mut process = Process(
        Command::new(binary)
            .args(["--bind", "127.0.0.1:0", "--data"])
            .arg(directory.join("state.sqlite"))
            .arg("--endpoint-file")
            .arg(directory.join("endpoint.json"))
            .arg("--service-endpoints")
            .arg(root.join("endpoints.json"))
            .env("AWS_MOCK_DOCKER", "/nonexistent/logs-delivery-docker")
            .stdout(output.try_clone().unwrap())
            .stderr(output)
            .spawn()
            .unwrap(),
    );
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        assert!(
            process.0.try_wait().unwrap().is_none(),
            "{}",
            std::fs::read_to_string(directory.join("server.log")).unwrap()
        );
        if let Ok(bytes) = std::fs::read(directory.join("endpoint.json")) {
            if let Ok(doc) = serde_json::from_slice::<Value>(&bytes) {
                if doc["pid"] == process.0.id() {
                    return (process, doc["services"][service].as_str().unwrap().into());
                }
            }
        }
        assert!(Instant::now() < deadline, "Service startup timed out");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}
async fn request(
    endpoint: &str,
    service: &str,
    action: &str,
    input: Value,
    key: &str,
) -> (u16, Value) {
    let target = if service == "logs" {
        "Logs_20140328"
    } else {
        "AmazonIdentityManagementService"
    };
    let response=reqwest::Client::new().post(endpoint).header("Content-Type","application/x-amz-json-1.1")
        .header("X-Amz-Target",format!("{target}.{action}"))
        .header("Authorization",format!("AWS4-HMAC-SHA256 Credential={key}/20261204/us-east-1/{service}/aws4_request, SignedHeaders=host, Signature=local"))
        .json(&input).send().await.unwrap();
    let status = response.status().as_u16();
    let body = response.text().await.unwrap();
    (
        status,
        serde_json::from_str(&body).unwrap_or_else(|_| panic!("{body}")),
    )
}
fn aws(endpoint: &str, service: &str, operation: &str, input: Value) -> Value {
    let output = Command::new("aws")
        .args([
            "--endpoint-url",
            endpoint,
            service,
            operation,
            "--cli-input-json",
            &input.to_string(),
            "--output",
            "json",
        ])
        .env("AWS_ACCESS_KEY_ID", "test")
        .env("AWS_SECRET_ACCESS_KEY", "test")
        .env_remove("AWS_SESSION_TOKEN")
        .env("AWS_DEFAULT_REGION", "us-east-1")
        .env("AWS_PAGER", "")
        .env("AWS_EC2_METADATA_DISABLED", "true")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "AWS {operation}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    if output.stdout.is_empty() {
        json!({})
    } else {
        serde_json::from_slice(&output.stdout).unwrap()
    }
}
fn terraform(work: &Path, args: &[&str], variables: &[String]) -> String {
    let mut cmd = Command::new(std::env::current_dir().unwrap().join(".tools/terraform"));
    cmd.current_dir(work)
        .arg(args[0])
        .env("TMPDIR", work.parent().unwrap().join("s"));
    if matches!(args[0], "init" | "apply" | "plan" | "import" | "destroy") {
        cmd.args(["-input=false", "-no-color"]);
        if args[0] != "init" {
            cmd.args(variables);
        }
    }
    let output = cmd.args(&args[1..]).output().unwrap();
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(output.status.success(), "Terraform {args:?}: {text}");
    text
}

#[tokio::test]
#[ignore = "Requires standalone Logs/IAM/STS binaries, AWS CLI and .tools/terraform; no Docker"]
async fn standalone_delivery_cli_terraform_and_independent_iam() {
    let root = Directory(std::env::current_dir().unwrap().join(".work").join(format!(
        "ld-{}",
        &uuid::Uuid::new_v4().simple().to_string()[..12]
    )));
    std::fs::create_dir_all(root.0.join("s")).unwrap();
    let (mut logs_process, endpoint) = start(&root.0, "logs").await;
    let (iam_process, iam) = start(&root.0, "iam").await;
    let (_sts_process, sts) = start(&root.0, "sts").await;
    std::fs::write(
        root.0.join("endpoints.json"),
        json!({"services":{"logs":endpoint,"iam":iam,"sts":sts}}).to_string(),
    )
    .unwrap();
    // Use real AWS CLI request encoding and response decoding for all 13 operations and tags.
    let source=aws(&endpoint,"logs","put-delivery-source",json!({"name":"cli","resourceArn":"arn:aws:events:us-east-1:000000000000:event-bus/cli","logType":"ERROR_LOGS"}))["deliverySource"].clone();
    let destination=aws(&endpoint,"logs","put-delivery-destination",json!({"name":"cli","deliveryDestinationConfiguration":{"destinationResourceArn":"arn:aws:s3:::cli-logs"},"outputFormat":"json"}))["deliveryDestination"].clone();
    let delivery = aws(
        &endpoint,
        "logs",
        "create-delivery",
        json!({"deliverySourceName":"cli","deliveryDestinationArn":destination["arn"]}),
    )["delivery"]
        .clone();
    assert_eq!(
        aws(
            &endpoint,
            "logs",
            "get-delivery-source",
            json!({"name":"cli"})
        )["deliverySource"],
        source
    );
    assert_eq!(
        aws(
            &endpoint,
            "logs",
            "get-delivery-destination",
            json!({"name":"cli"})
        )["deliveryDestination"],
        destination
    );
    for arn in [&source["arn"], &destination["arn"], &delivery["arn"]] {
        aws(
            &endpoint,
            "logs",
            "tag-resource",
            json!({"resourceArn":arn,"tags":{"owner":"cli","remove":"yes"}}),
        );
        aws(
            &endpoint,
            "logs",
            "untag-resource",
            json!({"resourceArn":arn,"tagKeys":["remove"]}),
        );
        assert_eq!(
            aws(
                &endpoint,
                "logs",
                "list-tags-for-resource",
                json!({"resourceArn":arn})
            )["tags"],
            json!({"owner":"cli"})
        );
    }
    aws(
        &endpoint,
        "logs",
        "update-delivery-configuration",
        json!({"id":delivery["id"],"fieldDelimiter":"|"}),
    );
    assert_eq!(
        aws(
            &endpoint,
            "logs",
            "get-delivery",
            json!({"id":delivery["id"]})
        )["delivery"]["fieldDelimiter"],
        "|"
    );
    for (operation, field) in [
        ("describe-delivery-sources", "deliverySources"),
        ("describe-delivery-destinations", "deliveryDestinations"),
        ("describe-deliveries", "deliveries"),
    ] {
        assert_eq!(
            aws(&endpoint, "logs", operation, json!({}))[field]
                .as_array()
                .unwrap()
                .len(),
            1
        );
    }
    // Independently issued IAM credentials must obey current source/destination conditions and policies.
    aws(
        &iam,
        "iam",
        "create-user",
        json!({"UserName":"delivery-reader"}),
    );
    let key = aws(
        &iam,
        "iam",
        "create-access-key",
        json!({"UserName":"delivery-reader"}),
    )["AccessKey"]["AccessKeyId"]
        .as_str()
        .unwrap()
        .to_owned();
    let get = json!({"name":"cli"});
    let denied = request(&endpoint, "logs", "GetDeliverySource", get.clone(), &key).await;
    assert_eq!(denied.1["__type"], "AccessDeniedException", "{denied:?}");
    aws(
        &iam,
        "iam",
        "put-user-policy",
        json!({"UserName":"delivery-reader","PolicyName":"delivery","PolicyDocument":json!({"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"logs:GetDeliverySource","Resource":source["arn"],"Condition":{"StringEquals":{"aws:ResourceTag/owner":"cli"}}}]}).to_string()}),
    );
    assert_eq!(
        request(&endpoint, "logs", "GetDeliverySource", get.clone(), &key).await,
        (200, json!({"deliverySource":source}))
    );
    drop(iam_process);
    let unavailable = request(&endpoint, "logs", "GetDeliverySource", get.clone(), &key).await;
    assert_ne!(unavailable.0, 200);
    let (_iam_process, restarted_iam) = start(&root.0, "iam").await;
    assert_eq!(restarted_iam, iam);
    assert_eq!(
        request(&endpoint, "logs", "GetDeliverySource", get.clone(), &key)
            .await
            .0,
        200
    );
    aws(
        &iam,
        "iam",
        "delete-user-policy",
        json!({"UserName":"delivery-reader","PolicyName":"delivery"}),
    );
    assert_eq!(
        request(&endpoint, "logs", "GetDeliverySource", get, &key)
            .await
            .1["__type"],
        "AccessDeniedException"
    );
    aws(
        &iam,
        "iam",
        "delete-access-key",
        json!({"UserName":"delivery-reader","AccessKeyId":key}),
    );
    aws(
        &iam,
        "iam",
        "delete-user",
        json!({"UserName":"delivery-reader"}),
    );
    aws(
        &endpoint,
        "logs",
        "delete-delivery",
        json!({"id":delivery["id"]}),
    );
    aws(
        &endpoint,
        "logs",
        "delete-delivery-source",
        json!({"name":"cli"}),
    );
    aws(
        &endpoint,
        "logs",
        "delete-delivery-destination",
        json!({"name":"cli"}),
    );
    for version in ["5.100.0", "6.74.0"] {
        let work = root.0.join(format!("terraform-{version}"));
        std::fs::create_dir_all(&work).unwrap();
        let template = std::fs::read_to_string("tests/terraform/logs-delivery/main.tf")
            .unwrap()
            .replace("= 6.74.0", &format!("= {version}"));
        std::fs::write(work.join("main.tf"), template).unwrap();
        std::fs::copy(
            format!("tests/terraform/provider-compatibility/{version}.lock.hcl"),
            work.join(".terraform.lock.hcl"),
        )
        .unwrap();
        let mut variables = vec![
            format!("-var=logs_endpoint={endpoint}"),
            format!("-var=sts_endpoint={sts}"),
        ];
        eprintln!("Terraform AWS provider {version}: starting lifecycle");
        terraform(&work, &["init", "-lockfile=readonly"], &variables);
        terraform(&work, &["apply", "-auto-approve"], &variables);
        let outputs: Value =
            serde_json::from_str(&terraform(&work, &["output", "-json"], &variables)).unwrap();
        let delivery_id = outputs["delivery"]["value"]["id"].as_str().unwrap();
        assert_eq!(outputs["source"]["value"]["service"], "events");
        assert_eq!(
            outputs["destination"]["value"]["delivery_destination_type"],
            "CWL"
        );
        assert_eq!(
            outputs["delivery"]["value"]["tags_all"]["ManagedBy"],
            "Terraform"
        );
        assert!(
            terraform(&work, &["plan", "-detailed-exitcode"], &variables).contains("No changes")
        );
        for (resource, id) in [
            (
                "aws_cloudwatch_log_group.target",
                "/aws/events/delivery-fixture",
            ),
            (
                "aws_cloudwatch_log_delivery_source.source",
                "delivery-fixture",
            ),
            (
                "aws_cloudwatch_log_delivery_destination.target",
                "delivery-fixture",
            ),
            ("aws_cloudwatch_log_delivery.connection", delivery_id),
        ] {
            terraform(&work, &["state", "rm", resource], &variables);
            terraform(&work, &["import", resource, id], &variables);
        }
        assert!(
            terraform(&work, &["plan", "-detailed-exitcode"], &variables).contains("No changes")
        );
        variables.push("-var=updated=true".into());
        terraform(&work, &["apply", "-auto-approve"], &variables);
        let updated =
            aws(&endpoint, "logs", "get-delivery", json!({"id":delivery_id}))["delivery"].clone();
        assert_eq!(updated["fieldDelimiter"], "|");
        assert_eq!(
            updated["recordFields"],
            json!(["resource_arn", "message_timestamp_ms", "details"])
        );
        assert_eq!(
            updated["s3DeliveryConfiguration"],
            json!({"enableHiveCompatiblePath":true,"suffixPath":"updated/{yyyy}/"})
        );
        aws(
            &endpoint,
            "logs",
            "update-delivery-configuration",
            json!({"id":delivery_id,"fieldDelimiter":"!"}),
        );
        terraform(&work, &["apply", "-auto-approve"], &variables);
        assert_eq!(
            aws(&endpoint, "logs", "get-delivery", json!({"id":delivery_id}))["delivery"],
            updated
        );
        // The provider replaces a source for log_type and a destination for output_format.
        // Test that lifecycle separately from the delivery's in-place configuration update.
        variables.push("-var=replace_resources=true".into());
        terraform(&work, &["apply", "-auto-approve"], &variables);
        let replaced: Value =
            serde_json::from_str(&terraform(&work, &["output", "-json"], &variables)).unwrap();
        let new_id = replaced["delivery"]["value"]["id"].as_str().unwrap();
        assert_ne!(new_id, delivery_id);
        assert_eq!(
            request(
                &endpoint,
                "logs",
                "GetDelivery",
                json!({"id":delivery_id}),
                "test"
            )
            .await
            .1["__type"],
            "ResourceNotFoundException"
        );
        let delivery_id = new_id;
        let updated =
            aws(&endpoint, "logs", "get-delivery", json!({"id":delivery_id}))["delivery"].clone();
        assert_eq!(updated["fieldDelimiter"], "|");
        assert_eq!(replaced["source"]["value"]["log_type"], "TRACE_LOGS");
        assert_eq!(replaced["destination"]["value"]["output_format"], "plain");
        drop(logs_process);
        let (restarted, address) = start(&root.0, "logs").await;
        logs_process = restarted;
        assert_eq!(address, endpoint);
        assert_eq!(
            aws(&endpoint, "logs", "get-delivery", json!({"id":delivery_id}))["delivery"],
            updated
        );
        assert!(
            terraform(&work, &["plan", "-detailed-exitcode"], &variables).contains("No changes")
        );
        terraform(&work, &["destroy", "-auto-approve"], &variables);
        for (operation, field) in [
            ("describe-delivery-sources", "deliverySources"),
            ("describe-delivery-destinations", "deliveryDestinations"),
            ("describe-deliveries", "deliveries"),
        ] {
            assert_eq!(
                aws(&endpoint, "logs", operation, json!({}))[field],
                json!([])
            );
        }
        eprintln!("Terraform AWS provider {version}: delivery lifecycle passed");
    }
}

#![cfg(feature = "ecr")]
use aws_mock::{Context, Store, ecr};
use serde_json::{Value, json};

#[test]
fn exclusions_control_pull_age_and_survive_reopen() {
    let directory = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("ecr-pulls-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&directory).unwrap();
    let path = directory.join("state.sqlite");
    let store = Store::open(&path).unwrap();
    let mut ctx = Context {
        account: "123456789012".into(),
        region: "us-east-1".into(),
        endpoint: "http://localhost:9000".into(),
        access_key: String::new(),
        identity: None,
    };
    let call = |ctx: &Context, action: &str, input: Value| {
        ecr::handle(&store, ctx, action, &input).unwrap()
    };
    assert_eq!(
        call(&ctx, "GetAccountSetting", json!({"name":"BLOB_MOUNTING"}))["value"],
        "DISABLED"
    );
    call(
        &ctx,
        "PutAccountSetting",
        json!({"name":"BLOB_MOUNTING","value":"ENABLED"}),
    );
    assert!(
        ecr::handle(
            &store,
            &ctx,
            "PutAccountSetting",
            &json!({"name":"REGISTRY_POLICY_SCOPE","value":"V1"})
        )
        .is_err()
    );
    call(&ctx, "CreateRepository", json!({"repositoryName":"pulls"}));
    let upload = call(
        &ctx,
        "InitiateLayerUpload",
        json!({"repositoryName":"pulls"}),
    )["uploadId"]
        .clone();
    call(
        &ctx,
        "UploadLayerPart",
        json!({"repositoryName":"pulls","uploadId":upload,"partFirstByte":0,"partLastByte":1,"layerPartBlob":"e30="}),
    );
    let digest = "sha256:44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a";
    call(
        &ctx,
        "CompleteLayerUpload",
        json!({"repositoryName":"pulls","uploadId":upload,"layerDigests":[digest]}),
    );
    let manifest = json!({"schemaVersion":2,"mediaType":"application/vnd.oci.image.manifest.v1+json","config":{"mediaType":"application/vnd.oci.image.config.v1+json","digest":digest,"size":2},"layers":[]}).to_string();
    call(
        &ctx,
        "PutImage",
        json!({"repositoryName":"pulls","imageTag":"latest","imageManifest":manifest}),
    );
    let role = "arn:aws:iam::123456789012:role/puller";
    call(
        &ctx,
        "RegisterPullTimeUpdateExclusion",
        json!({"principalArn":role}),
    );
    assert_eq!(
        ecr::handle(
            &store,
            &ctx,
            "RegisterPullTimeUpdateExclusion",
            &json!({"principalArn":role})
        )
        .unwrap_err()
        .code,
        "ExclusionAlreadyExistsException"
    );
    let user = "arn:aws:iam::123456789012:user/puller";
    call(
        &ctx,
        "RegisterPullTimeUpdateExclusion",
        json!({"principalArn":user}),
    );
    let page = call(
        &ctx,
        "ListPullTimeUpdateExclusions",
        json!({"maxResults":1}),
    );
    assert_eq!(page["pullTimeUpdateExclusions"], json!([role]));
    assert_eq!(
        call(
            &ctx,
            "ListPullTimeUpdateExclusions",
            json!({"maxResults":1,"nextToken":page["nextToken"]})
        )["pullTimeUpdateExclusions"],
        json!([user])
    );
    call(
        &ctx,
        "DeregisterPullTimeUpdateExclusion",
        json!({"principalArn":user}),
    );
    ctx.identity =
        Some(json!({"Arn":"arn:aws:sts::123456789012:assumed-role/puller/session","RoleArn":role}));
    let image = json!({"repositoryName":"pulls","imageIds":[{"imageTag":"latest"}]});
    call(&ctx, "BatchGetImage", image.clone());
    assert!(
        call(&ctx, "DescribeImages", image.clone())["imageDetails"][0]
            .get("lastRecordedPullTime")
            .is_none()
    );
    call(
        &ctx,
        "DeregisterPullTimeUpdateExclusion",
        json!({"principalArn":role}),
    );
    call(&ctx, "BatchGetImage", image.clone());
    let stamp =
        call(&ctx, "DescribeImages", image.clone())["imageDetails"][0]["lastRecordedPullTime"]
            .as_f64()
            .unwrap();
    call(&ctx, "BatchGetImage", image.clone());
    assert_eq!(
        call(&ctx, "DescribeImages", image.clone())["imageDetails"][0]["lastRecordedPullTime"],
        stamp
    );
    let db = rusqlite::Connection::open(&path).unwrap();
    db.execute("UPDATE ecr_images SET pushed=0", []).unwrap();
    call(
        &ctx,
        "PutLifecyclePolicy",
        json!({"repositoryName":"pulls","lifecyclePolicyText":json!({"rules":[{"rulePriority":1,"selection":{"tagStatus":"any","countType":"sinceImagePulled","countUnit":"days","countNumber":1},"action":{"type":"expire"}}]}).to_string()}),
    );
    assert_eq!(ecr::expire(&store).unwrap(), 0);
    db.execute("UPDATE ecr_image_pulls SET pulled=0", [])
        .unwrap();
    assert_eq!(ecr::expire(&store).unwrap(), 1);
    call(
        &ctx,
        "RegisterPullTimeUpdateExclusion",
        json!({"principalArn":role}),
    );
    drop(store);
    let store = Store::open(&path).unwrap();
    assert_eq!(
        ecr::handle(&store, &ctx, "ListPullTimeUpdateExclusions", &json!({})).unwrap()["pullTimeUpdateExclusions"],
        json!([role])
    );
    assert_eq!(
        ecr::handle(
            &store,
            &ctx,
            "GetAccountSetting",
            &json!({"name":"BLOB_MOUNTING"})
        )
        .unwrap()["value"],
        "ENABLED"
    );
    let mut other = ctx.clone();
    other.region = "us-west-2".into();
    assert_eq!(
        ecr::handle(&store, &other, "ListPullTimeUpdateExclusions", &json!({})).unwrap()["pullTimeUpdateExclusions"],
        json!([])
    );
    drop(db);
    drop(store);
    std::fs::remove_dir_all(directory).unwrap();
}

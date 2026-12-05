#![cfg(all(feature = "sqs", feature = "iam"))]
use aws_mock::{Context, Store, iam, sqs};
use serde_json::{Value, json};
use std::{path::PathBuf, sync::Arc, time::Duration};
struct Fixture {
    root: PathBuf,
    store: Arc<Store>,
    admin: Context,
    caller: Context,
    messages: Arc<tokio::sync::Notify>,
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}
impl Fixture {
    fn new() -> Self {
        let root = std::env::current_dir()
            .unwrap()
            .join(".work")
            .join(format!("sqs-auth-{}", uuid::Uuid::new_v4()));
        let store = Arc::new(Store::open(&root.join("state.sqlite")).unwrap());
        let admin = Context {
            account: "000000000000".into(),
            region: "us-east-1".into(),
            endpoint: "http://localhost".into(),
            identity: None,
            access_key: "test".into(),
        };
        let user = iam::handle(
            &store,
            &admin,
            "CreateUser",
            &json!({"UserName":"worker","Tags.member.1.Key":"Team","Tags.member.1.Value":"dev"}),
        )
        .unwrap()["User"]
            .clone();
        let mut caller = admin.clone();
        caller.identity =
            Some(json!({"Account":admin.account,"Arn":user["Arn"],"UserId":user["UserId"]}));
        Self {
            root,
            store,
            admin,
            caller,
            messages: Arc::new(tokio::sync::Notify::new()),
        }
    }
    fn iam(&self, action: &str, input: Value) -> Value {
        iam::handle(&self.store, &self.admin, action, &input).unwrap()
    }
    fn policy(&self, statements: Value) {
        self.iam("PutUserPolicy",json!({"UserName":"worker","PolicyName":"queues","PolicyDocument":json!({"Version":"2012-10-17","Statement":statements}).to_string()}));
    }
    async fn root(&self, action: &str, input: Value) -> Value {
        sqs::handle(&self.store, &self.messages, &self.admin, action, input)
            .await
            .unwrap()
    }
    async fn call(&self, action: &str, input: Value) -> Result<Value, aws_mock::Error> {
        sqs::handle(&self.store, &self.messages, &self.caller, action, input).await
    }
    async fn denied(&self, action: &str, input: Value) {
        let e = self.call(action, input).await.unwrap_err();
        assert_eq!(e.code, "AccessDenied", "{e}");
        assert_eq!(e.status, 403);
    }
    async fn queue(&self, name: &str) -> String {
        self.root("CreateQueue", json!({"QueueName":name})).await["QueueUrl"]
            .as_str()
            .unwrap()
            .to_owned()
    }
    fn count(&self, query: &str) -> i64 {
        self.store
            .lock()
            .unwrap()
            .query_row(query, [], |r| r.get(0))
            .unwrap()
    }
}
fn arn(name: &str) -> String {
    format!("arn:aws:sqs:us-east-1:000000000000:{name}")
}
fn allow(action: Value, resource: Value) -> Value {
    json!({"Effect":"Allow","Action":action,"Resource":resource})
}

#[tokio::test]
async fn public_operations_default_deny_before_any_queue_or_message_mutation() {
    let f = Fixture::new();
    let q = f.queue("application").await;
    f.root(
        "SendMessage",
        json!({"QueueUrl":q,"MessageBody":"retained"}),
    )
    .await;
    let received = f.root("ReceiveMessage", json!({"QueueUrl":q})).await;
    let receipt = received["Messages"][0]["ReceiptHandle"].clone();
    for (action, input) in [
        ("CreateQueue", json!({"QueueName":"denied"})),
        ("ListQueues", json!({})),
        ("GetQueueUrl", json!({"QueueName":"application"})),
        ("DeleteQueue", json!({"QueueUrl":q})),
        (
            "GetQueueAttributes",
            json!({"QueueUrl":q,"AttributeNames":["All"]}),
        ),
        (
            "SetQueueAttributes",
            json!({"QueueUrl":q,"Attributes":{"VisibilityTimeout":"100"}}),
        ),
        ("ListQueueTags", json!({"QueueUrl":q})),
        ("TagQueue", json!({"QueueUrl":q,"Tags":{"Team":"other"}})),
        ("UntagQueue", json!({"QueueUrl":q,"TagKeys":["Team"]})),
        (
            "SendMessage",
            json!({"QueueUrl":q,"MessageBody":"forbidden"}),
        ),
        (
            "SendMessageBatch",
            json!({"QueueUrl":q,"Entries":[{"Id":"one","MessageBody":"forbidden"}]}),
        ),
        ("ReceiveMessage", json!({"QueueUrl":q})),
        ("PurgeQueue", json!({"QueueUrl":q})),
        (
            "DeleteMessage",
            json!({"QueueUrl":q,"ReceiptHandle":receipt}),
        ),
        (
            "DeleteMessageBatch",
            json!({"QueueUrl":q,"Entries":[{"Id":"one","ReceiptHandle":receipt}]}),
        ),
        (
            "ChangeMessageVisibility",
            json!({"QueueUrl":q,"ReceiptHandle":receipt,"VisibilityTimeout":0}),
        ),
        (
            "ChangeMessageVisibilityBatch",
            json!({"QueueUrl":q,"Entries":[{"Id":"one","ReceiptHandle":receipt,"VisibilityTimeout":0}]}),
        ),
        (
            "AddPermission",
            json!({"QueueUrl":q,"Label":"other","AWSAccountIds":["111122223333"],"Actions":["SendMessage"]}),
        ),
        ("RemovePermission", json!({"QueueUrl":q,"Label":"other"})),
        ("ListDeadLetterSourceQueues", json!({"QueueUrl":q})),
        (
            "StartMessageMoveTask",
            json!({"SourceArn":arn("application")}),
        ),
        (
            "ListMessageMoveTasks",
            json!({"SourceArn":arn("application")}),
        ),
    ] {
        f.denied(action, input).await;
    }
    assert_eq!(f.count("SELECT COUNT(*) FROM queues"), 1);
    assert_eq!(f.count("SELECT COUNT(*) FROM messages"), 1);
    assert_eq!(f.count("SELECT receives FROM messages"), 1);
    assert_eq!(f.count("SELECT COUNT(*) FROM sqs_move_tasks"), 0);
    assert_eq!(
        sqs::lambda::handle(
            &f.store,
            &f.caller,
            "GetLambdaSource",
            &json!({"SourceARN":arn("application")})
        )
        .unwrap_err()
        .code,
        "AccessDenied"
    );
}

#[tokio::test]
async fn exact_queue_resources_batch_action_mapping_and_explicit_denies() {
    let f = Fixture::new();
    let q = f.queue("allowed").await;
    let other = f.queue("other").await;
    let operations = json!([
        "sqs:SendMessage",
        "sqs:ReceiveMessage",
        "sqs:ChangeMessageVisibility",
        "sqs:DeleteMessage"
    ]);
    f.policy(json!([allow(operations.clone(), json!(arn("allowed")))]));
    f.denied("SendMessage", json!({"QueueUrl":other,"MessageBody":"no"}))
        .await;
    let sent=f.call("SendMessageBatch",json!({"QueueUrl":q,"Entries":[{"Id":"a","MessageBody":"one"},{"Id":"b","MessageBody":"two"}]})).await.unwrap();
    assert_eq!(sent["Successful"].as_array().unwrap().len(), 2);
    let received = f
        .call(
            "ReceiveMessage",
            json!({"QueueUrl":q,"MaxNumberOfMessages":2}),
        )
        .await
        .unwrap();
    let entries:Vec<_>=received["Messages"].as_array().unwrap().iter().enumerate().map(|(i,v)|json!({"Id":i.to_string(),"ReceiptHandle":v["ReceiptHandle"],"VisibilityTimeout":0})).collect();
    assert_eq!(
        f.call(
            "ChangeMessageVisibilityBatch",
            json!({"QueueUrl":q,"Entries":entries})
        )
        .await
        .unwrap()["Successful"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    let received = f
        .call(
            "ReceiveMessage",
            json!({"QueueUrl":q,"MaxNumberOfMessages":2}),
        )
        .await
        .unwrap();
    let entries: Vec<_> = received["Messages"]
        .as_array()
        .unwrap()
        .iter()
        .enumerate()
        .map(|(i, v)| json!({"Id":i.to_string(),"ReceiptHandle":v["ReceiptHandle"]}))
        .collect();
    assert_eq!(
        f.call(
            "DeleteMessageBatch",
            json!({"QueueUrl":q,"Entries":entries})
        )
        .await
        .unwrap()["Successful"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    f.policy(json!([allow(json!("sqs:SendMessageBatch"), json!("*"))]));
    f.denied(
        "SendMessageBatch",
        json!({"QueueUrl":q,"Entries":[{"Id":"a","MessageBody":"no"}]}),
    )
    .await;
    f.policy(json!([allow(json!("sqs:*"),json!("*")),{"Effect":"Deny","Action":"sqs:SendMessage","Resource":arn("allowed")} ]));
    f.denied(
        "SendMessageBatch",
        json!({"QueueUrl":q,"Entries":[{"Id":"a","MessageBody":"no"}]}),
    )
    .await;
    assert_eq!(f.count("SELECT COUNT(*) FROM messages"), 0);
    f.policy(json!([allow(json!("sqs:ListQueues"), json!(arn("*")))]));
    f.denied("ListQueues", json!({})).await;
    f.policy(json!([allow(json!("sqs:ListQueues"), json!("*"))]));
    assert_eq!(
        f.call("ListQueues", json!({})).await.unwrap()["QueueUrls"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
}

#[tokio::test]
async fn tags_group_policies_and_permissions_boundaries_are_live() {
    let f = Fixture::new();
    let conditions = json!({"StringEquals":{"aws:RequestTag/Team":"${aws:PrincipalTag/Team}"},"ForAllValues:StringEquals":{"aws:TagKeys":["Team"]}});
    let mut create = allow(json!("sqs:CreateQueue"), json!(arn("application")));
    create["Condition"] = conditions.clone();
    f.policy(json!([create]));
    f.denied(
        "CreateQueue",
        json!({"QueueName":"application","tags":{"Team":"dev"}}),
    )
    .await;
    let mut tagged = allow(
        json!(["sqs:CreateQueue", "sqs:TagQueue"]),
        json!(arn("application")),
    );
    tagged["Condition"] = conditions;
    f.policy(json!([tagged]));
    f.denied(
        "CreateQueue",
        json!({"QueueName":"application","tags":{"Team":"prod"}}),
    )
    .await;
    let q = f
        .call(
            "CreateQueue",
            json!({"QueueName":"application","tags":{"Team":"dev"}}),
        )
        .await
        .unwrap()["QueueUrl"]
        .clone();
    let mut access = allow(json!("sqs:GetQueueAttributes"), json!(arn("application")));
    access["Condition"] =
        json!({"StringEquals":{"aws:ResourceTag/Team":"dev","aws:RequestedRegion":"us-east-1"}});
    f.policy(json!([access]));
    f.call("GetQueueAttributes", json!({"QueueUrl":q}))
        .await
        .unwrap();
    f.root("TagQueue", json!({"QueueUrl":q,"Tags":{"Team":"prod"}}))
        .await;
    f.denied("GetQueueAttributes", json!({"QueueUrl":q})).await;
    f.policy(json!([]));
    f.iam("CreateGroup", json!({"GroupName":"readers"}));
    f.iam(
        "AddUserToGroup",
        json!({"GroupName":"readers","UserName":"worker"}),
    );
    let policy=f.iam("CreatePolicy",json!({"PolicyName":"queue-read","PolicyDocument":json!({"Statement":[allow(json!("sqs:GetQueueAttributes"),json!(arn("application")))]}).to_string()}))["Policy"]["Arn"].clone();
    f.iam(
        "AttachGroupPolicy",
        json!({"GroupName":"readers","PolicyArn":policy}),
    );
    f.call("GetQueueAttributes", json!({"QueueUrl":q}))
        .await
        .unwrap();
    let boundary=f.iam("CreatePolicy",json!({"PolicyName":"limit","PolicyDocument":json!({"Statement":[allow(json!("sqs:ListQueues"),json!("*"))]}).to_string()}))["Policy"]["Arn"].clone();
    f.iam(
        "PutUserPermissionsBoundary",
        json!({"UserName":"worker","PermissionsBoundary":boundary}),
    );
    f.denied("GetQueueAttributes", json!({"QueueUrl":q})).await;
    f.iam("CreatePolicyVersion",json!({"PolicyArn":boundary,"SetAsDefault":"true","PolicyDocument":json!({"Statement":[allow(json!("sqs:GetQueueAttributes"),json!(arn("application")))]}).to_string()}));
    f.call("GetQueueAttributes", json!({"QueueUrl":q}))
        .await
        .unwrap();
    f.iam(
        "DetachGroupPolicy",
        json!({"GroupName":"readers","PolicyArn":policy}),
    );
    f.denied("GetQueueAttributes", json!({"QueueUrl":q})).await;
}

#[tokio::test]
async fn revocation_during_long_poll_cannot_claim_a_new_message() {
    let f = Fixture::new();
    let q = f.queue("application").await;
    f.policy(json!([allow(
        json!("sqs:ReceiveMessage"),
        json!(arn("application"))
    )]));
    let store = f.store.clone();
    let notify = f.messages.clone();
    let caller = f.caller.clone();
    let url = q.clone();
    let receive = tokio::spawn(async move {
        sqs::handle(
            &store,
            &notify,
            &caller,
            "ReceiveMessage",
            json!({"QueueUrl":url,"WaitTimeSeconds":2}),
        )
        .await
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!receive.is_finished());
    f.policy(json!([]));
    f.root(
        "SendMessage",
        json!({"QueueUrl":q,"MessageBody":"retained"}),
    )
    .await;
    assert_eq!(receive.await.unwrap().unwrap_err().code, "AccessDenied");
    assert_eq!(f.count("SELECT receives FROM messages"), 0);
    let mut expired = f.caller.clone();
    expired.identity.as_mut().unwrap()["Expiration"] = json!(1);
    assert_eq!(
        sqs::handle(
            &f.store,
            &f.messages,
            &expired,
            "ReceiveMessage",
            json!({"QueueUrl":q})
        )
        .await
        .unwrap_err()
        .code,
        "ExpiredToken"
    );
}

#[tokio::test]
async fn redrive_requires_companion_permissions_and_cannot_gain_new_destinations() {
    let f = Fixture::new();
    let dlq = f.queue("dead").await;
    let source = f.queue("source").await;
    let _future = f.queue("future").await;
    f.root("SetQueueAttributes",json!({"QueueUrl":source,"Attributes":{"RedrivePolicy":json!({"deadLetterTargetArn":arn("dead"),"maxReceiveCount":1}).to_string()}})).await;
    f.root(
        "SendMessage",
        json!({"QueueUrl":dlq,"MessageBody":"retained"}),
    )
    .await;
    f.store
        .lock()
        .unwrap()
        .execute("UPDATE messages SET dead_letter_source=?1", [arn("source")])
        .unwrap();
    f.policy(json!([allow(
        json!("sqs:StartMessageMoveTask"),
        json!(arn("dead"))
    )]));
    f.denied("StartMessageMoveTask", json!({"SourceArn":arn("dead")}))
        .await;
    let source_actions = json!([
        "sqs:StartMessageMoveTask",
        "sqs:GetQueueAttributes",
        "sqs:ReceiveMessage",
        "sqs:DeleteMessage"
    ]);
    f.policy(json!([allow(source_actions.clone(), json!(arn("dead")))]));
    f.denied("StartMessageMoveTask", json!({"SourceArn":arn("dead")}))
        .await;
    assert_eq!(f.count("SELECT COUNT(*) FROM sqs_move_tasks"), 0);
    f.policy(json!([
        allow(source_actions, json!(arn("dead"))),
        allow(json!("sqs:SendMessage"), json!(arn("source")))
    ]));
    let task = f
        .call("StartMessageMoveTask", json!({"SourceArn":arn("dead")}))
        .await
        .unwrap();
    f.denied(
        "CancelMessageMoveTask",
        json!({"TaskHandle":task["TaskHandle"]}),
    )
    .await;
    f.store
        .lock()
        .unwrap()
        .execute("UPDATE messages SET dead_letter_source=?1", [arn("future")])
        .unwrap();
    tokio::time::sleep(Duration::from_millis(110)).await;
    sqs::tick(&f.store).unwrap();
    let tasks = f
        .root("ListMessageMoveTasks", json!({"SourceArn":arn("dead")}))
        .await;
    assert_eq!(tasks["Results"][0]["Status"], "FAILED");
    assert!(tasks["Results"][0].get("_AuthorizedDestinations").is_none());
    assert_eq!(
        f.count(
            "SELECT COUNT(*) FROM messages WHERE queue=(SELECT id FROM queues WHERE name='dead')"
        ),
        1
    );
    assert_eq!(
        f.count(
            "SELECT COUNT(*) FROM messages WHERE queue=(SELECT id FROM queues WHERE name='future')"
        ),
        0
    );
}

#[cfg(feature = "discovery")]
#[tokio::test]
async fn independent_policy_revocation_during_kms_does_not_send_or_claim_messages() {
    use axum::{Json, body::Bytes, http::HeaderMap};
    use std::sync::atomic::{AtomicBool, Ordering};
    let f = Fixture::new();
    let q=f.root("CreateQueue",json!({"QueueName":"encrypted","Attributes":{"KmsMasterKeyId":"arn:aws:kms:us-east-1:000000000000:key/key"}})).await["QueueUrl"].clone();
    f.store
        .lock()
        .unwrap()
        .execute("UPDATE queues SET kms_remote=1", [])
        .unwrap();
    let id = f.caller.identity.as_ref().unwrap()["UserId"]
        .as_str()
        .unwrap()
        .to_owned();
    f.store.lock().unwrap().execute("INSERT INTO sqs_iam_sources(account,partition,identity_id,source) VALUES('000000000000','aws',?1,'iam')",[&id]).unwrap();
    let allowed = Arc::new(AtomicBool::new(true));
    let grant = allowed.clone();
    let entered = Arc::new(tokio::sync::Notify::new());
    let arrived = entered.clone();
    let release = Arc::new(tokio::sync::Notify::new());
    let resumed = release.clone();
    let entity =
        json!({"Arn":f.caller.identity.as_ref().unwrap()["Arn"],"UserId":id,"UserName":"worker"});
    let router=axum::Router::new().fallback(move |headers:HeaderMap,body:Bytes|{
        let grant=grant.clone();let entered=arrived.clone();let release=resumed.clone();let entity=entity.clone();let id=id.clone();
        async move {
            let target=headers["x-amz-target"].to_str().unwrap();
            if target=="AwsEmulatedIam.GetFunctionUrlPolicies" {
                let policies=if grant.load(Ordering::SeqCst){json!([{"Statement":[{"Effect":"Allow","Action":"sqs:*","Resource":"*"}]}])}else{json!([])};
                return Json(json!({"IdentityId":id,"Entity":entity,"Policies":policies,"Boundary":null}));
            }
            let input:Value=serde_json::from_slice(&body).unwrap();
            entered.notify_one();release.notified().await;
            assert!(matches!(target,"AwsEmulatedKms.EncryptSqsMessages"|"AwsEmulatedKms.DecryptSqsMessages"));
            Json(json!({"Records":[{"KeyId":input["Records"][0]["KeyId"],"CiphertextBlob":"Y2lwaGVy","Plaintext":"cGF5bG9hZA=="}]}))
        }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let path = f.root.join("discovery.json");
    std::fs::write(
        &path,
        json!({"services":{"kms":endpoint,"iam":endpoint}}).to_string(),
    )
    .unwrap();
    let services = aws_mock::discovery::Discovery::new(path).unwrap();
    for (action, revoke) in [
        ("SendMessage", true),
        ("SendMessage", false),
        ("ReceiveMessage", true),
    ] {
        allowed.store(true, Ordering::SeqCst);
        let store = f.store.clone();
        let caller = f.caller.clone();
        let notify = f.messages.clone();
        let services = services.clone();
        let q = q.clone();
        let operation = tokio::spawn(async move {
            sqs::handle_discovered(
                &store,
                &notify,
                &caller,
                action,
                json!({"QueueUrl":q,"MessageBody":"payload"}),
                Some(&services),
            )
            .await
        });
        tokio::time::timeout(Duration::from_secs(3), entered.notified())
            .await
            .unwrap();
        // The same source database is available while network work is outstanding.
        assert_eq!(f.count("SELECT COUNT(*) FROM queues"), 1);
        if revoke {
            allowed.store(false, Ordering::SeqCst);
        }
        release.notify_one();
        let result = operation.await.unwrap();
        if revoke {
            assert_eq!(result.unwrap_err().code, "AccessDenied");
        } else {
            result.unwrap();
        }
    }
    assert_eq!(f.count("SELECT COUNT(*) FROM messages"), 1);
    assert_eq!(f.count("SELECT receives FROM messages"), 0);
    assert_eq!(
        f.count("SELECT COUNT(*) FROM messages WHERE body='payload'"),
        0
    );
    server.abort();
    let _ = server.await;
}

#[cfg(feature = "discovery")]
#[tokio::test]
async fn local_session_keys_do_not_claim_remote_iam_ownership() {
    let f = Fixture::new();
    let consumer = Store::open(&f.root.join("consumer.sqlite")).unwrap();
    let mut caller = f.caller.clone();
    caller.access_key = "ASIAlocallyissued".into();
    caller.identity.as_mut().unwrap()["SessionType"] = json!("Session");
    consumer
        .lock()
        .unwrap()
        .execute(
            "INSERT INTO local_credentials(id,account,document) VALUES(?1,'000000000000','{}')",
            [&caller.access_key],
        )
        .unwrap();
    let snapshot = json!({"IdentityId":caller.identity.as_ref().unwrap()["UserId"],"Entity":{"Arn":caller.identity.as_ref().unwrap()["Arn"],"UserId":caller.identity.as_ref().unwrap()["UserId"],"UserName":"worker"},"Policies":[{"Statement":[{"Effect":"Allow","Action":"sqs:CreateQueue","Resource":arn("remote-session")}]}],"Boundary":null});
    let router = axum::Router::new().fallback(move || {
        let snapshot = snapshot.clone();
        async move { axum::Json(snapshot) }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let path = f.root.join("session-discovery.json");
    std::fs::write(&path, json!({"services":{"iam":endpoint}}).to_string()).unwrap();
    let discovery = aws_mock::discovery::Discovery::new(path).unwrap();
    // Missing discovery must fail closed without permanently pinning an empty local owner.
    assert_eq!(
        sqs::handle_discovered(
            &consumer,
            &f.messages,
            &caller,
            "CreateQueue",
            json!({"QueueName":"remote-session"}),
            None
        )
        .await
        .unwrap_err()
        .code,
        "AccessDenied"
    );
    let queue = sqs::handle_discovered(
        &consumer,
        &f.messages,
        &caller,
        "CreateQueue",
        json!({"QueueName":"remote-session"}),
        Some(&discovery),
    )
    .await
    .unwrap();
    assert!(
        queue["QueueUrl"]
            .as_str()
            .unwrap()
            .ends_with("/remote-session")
    );
    assert_eq!(
        consumer
            .lock()
            .unwrap()
            .query_row("SELECT source FROM sqs_iam_sources", [], |row| row
                .get::<_, String>(0))
            .unwrap(),
        "iam"
    );
    server.abort();
    let _ = server.await;
    assert_eq!(
        sqs::handle_discovered(
            &consumer,
            &f.messages,
            &caller,
            "CreateQueue",
            json!({"QueueName":"remote-session"}),
            Some(&discovery)
        )
        .await
        .unwrap_err()
        .code,
        "AccessDenied"
    );
}

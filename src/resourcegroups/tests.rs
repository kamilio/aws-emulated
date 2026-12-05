use super::*;
use std::{
    path::PathBuf,
    sync::{Arc, Mutex},
};

struct Fixture {
    root: PathBuf,
    store: Option<Arc<Store>>,
    ctx: Context,
}
impl Fixture {
    fn new() -> Self {
        let root = std::env::current_dir()
            .unwrap()
            .join(".work")
            .join(format!("rg-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&root).unwrap();
        let store = Arc::new(Store::open(&root.join("state.sqlite")).unwrap());
        Self {
            root,
            store: Some(store),
            ctx: Context::from_request(&HeaderMap::new(), &"/".parse().unwrap(), ""),
        }
    }
    fn store(&self) -> &Store {
        self.store.as_ref().unwrap()
    }
    async fn call(&self, action: &str, input: Value) -> Result<Value, Error> {
        handle(self.store(), &self.ctx, action, &input, None).await
    }
    async fn create(&self, name: &str) -> Value {
        self.call("CreateGroup",json!({"Name":name,"Description":"A pool","Tags":{"Team":"local"},"Configuration":[{"Type":POOL},{"Type":GENERIC,"Parameters":[{"Name":"allowed-resource-types","Values":[RESOURCE]}]}]})).await.unwrap()
    }
    fn members(&self, name: &str, count: usize) {
        let db = self.store().lock().unwrap();
        let mut doc = selected(&db, &self.ctx, &json!({"Group":name})).unwrap();
        doc["members"] = json!(
            (1..=count)
                .map(|n| reservation(&self.ctx, n))
                .collect::<Vec<_>>()
        );
        save(&db, &self.ctx, &doc).unwrap();
    }
    fn remote(&self, name: &str) {
        let db = self.store().lock().unwrap();
        let mut doc = selected(&db, &self.ctx, &json!({"Group":name})).unwrap();
        doc["ec2Owner"] = json!("remote");
        save(&db, &self.ctx, &doc).unwrap();
    }
    fn reopen(&mut self) {
        self.store.take();
        self.store = Some(Arc::new(
            Store::open(&self.root.join("state.sqlite")).unwrap(),
        ));
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        self.store.take();
        let _ = std::fs::remove_dir_all(&self.root);
    }
}
fn reservation(ctx: &Context, n: usize) -> String {
    format!(
        "arn:{}:ec2:{}:{}:capacity-reservation/cr-{n:017x}",
        ctx.partition(),
        ctx.region,
        ctx.account
    )
}

#[tokio::test]
async fn management_scope_validation_and_restart() {
    let mut f = Fixture::new();
    let created = f.create("pool").await;
    assert_eq!(created["GroupConfiguration"]["Status"], "UPDATE_COMPLETE");
    assert_eq!(
        f.call("GetGroup", json!({"GroupName":"pool"}))
            .await
            .unwrap()["Group"],
        created["Group"]
    );
    assert!(
        f.call("GetGroup", json!({"Group":"pool","GroupName":"pool"}))
            .await
            .is_err()
    );
    let mut other = f.ctx.clone();
    other.account = "111111111111".into();
    assert_eq!(
        handle(
            f.store(),
            &other,
            "GetGroup",
            &json!({"Group":"pool"}),
            None
        )
        .await
        .unwrap_err()
        .code,
        "NotFoundException"
    );
    assert_eq!(
        handle(
            f.store(),
            &other,
            "GetGroup",
            &json!({"Group":created["Group"]["GroupArn"]}),
            None
        )
        .await
        .unwrap_err()
        .code,
        "BadRequestException"
    );
    let good = json!({"Name":"valid","Configuration":[{"Type":POOL},{"Type":GENERIC,"Parameters":[{"Name":"allowed-resource-types","Values":[RESOURCE]}]}]});
    for (field, bad_value) in [
        ("Name", json!("AWS-pool")),
        ("Name", json!("invalid/name")),
        ("Tags", json!({"":"bad"})),
        ("Tags", json!({"Name":true})),
        ("Tags", json!({"Name":"bad\nvalue"})),
        ("Configuration", json!([])),
        ("Description", json!("invalid!")),
        ("Owner", json!("local")),
        ("Criticality", json!(1)),
        ("ResourceQuery", json!({})),
    ] {
        let mut input = good.clone();
        input[field] = bad_value;
        assert_eq!(
            f.call("CreateGroup", input).await.unwrap_err().code,
            "BadRequestException",
            "{field}"
        );
        assert!(f.call("GetGroup", json!({"Group":"valid"})).await.is_err());
    }
    f.reopen();
    assert_eq!(
        f.call("GetGroup", json!({"Group":"pool"})).await.unwrap()["Group"],
        created["Group"]
    );
    assert_eq!(
        f.call("DeleteGroup", json!({"Group":created["Group"]["GroupArn"]}))
            .await
            .unwrap()["Group"],
        created["Group"]
    );
    assert_eq!(
        f.call("GetGroup", json!({"Group":"pool"}))
            .await
            .unwrap_err()
            .code,
        "NotFoundException"
    );
    f.ctx.region = "cn-north-1".into();
    assert!(
        f.create("pool").await["Group"]["GroupArn"]
            .as_str()
            .unwrap()
            .starts_with("arn:aws-cn:")
    );
}

#[tokio::test]
async fn snapshot_pagination_scope_expiry_eviction_and_replacement() {
    let mut f = Fixture::new();
    f.create("pool").await;
    f.create("other").await;
    f.members("pool", 3);
    let first = f
        .call("ListGroupResources", json!({"Group":"pool","MaxResults":1}))
        .await
        .unwrap();
    assert_eq!(
        first["Resources"][0]["Identifier"],
        first["ResourceIdentifiers"][0]
    );
    let next = json!({"Group":"pool","MaxResults":1,"NextToken":first["NextToken"]});
    f.members("pool", 4);
    let second = f.call("ListGroupResources", next.clone()).await.unwrap();
    assert_eq!(
        second["ResourceIdentifiers"][0]["ResourceArn"],
        reservation(&f.ctx, 2)
    );
    let replay = f.call("ListGroupResources", next.clone()).await.unwrap();
    assert_eq!(replay["Resources"], second["Resources"]);
    let third = f
        .call(
            "ListGroupResources",
            json!({"Group":"pool","NextToken":second["NextToken"]}),
        )
        .await
        .unwrap();
    assert_eq!(third["Resources"].as_array().unwrap().len(), 1);
    assert!(third.get("NextToken").is_none());
    for input in [
        json!({"Group":"other","NextToken":first["NextToken"]}),
        json!({"Group":"pool","NextToken":first["NextToken"],"Filters":[{"Name":"resource-type","Values":[RESOURCE]}]}),
        json!({"Group":"pool","MaxResults":0}),
        json!({"Group":"pool","MaxResults":51}),
        json!({"Group":"pool","MaxResults":"1"}),
        json!({"Group":"pool","Filters":[{"Name":"resource-type","Values":["AWS::EC2::Instance"]}]}),
    ] {
        assert_eq!(
            f.call("ListGroupResources", input).await.unwrap_err().code,
            "BadRequestException"
        );
    }
    f.store()
        .lock()
        .unwrap()
        .execute("UPDATE resource_group_pages SET last_read=0", [])
        .unwrap();
    assert!(f.call("ListGroupResources", next.clone()).await.is_err());
    let mut oldest = Value::Null;
    for n in 0..257 {
        let page = f
            .call("ListGroupResources", json!({"Group":"pool","MaxResults":1}))
            .await
            .unwrap();
        if n == 0 {
            oldest = page["NextToken"].clone();
        }
    }
    assert_eq!(
        f.store()
            .lock()
            .unwrap()
            .query_row("SELECT count(*) FROM resource_group_pages", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        256
    );
    assert!(
        f.call(
            "ListGroupResources",
            json!({"Group":"pool","NextToken":oldest})
        )
        .await
        .is_err()
    );
    let page = f
        .call("ListGroupResources", json!({"Group":"pool","MaxResults":1}))
        .await
        .unwrap();
    let resume = json!({"Group":"pool","NextToken":page["NextToken"]});
    f.call("DeleteGroup", json!({"Group":"pool"}))
        .await
        .unwrap();
    f.create("pool").await;
    f.members("pool", 4);
    assert!(f.call("ListGroupResources", resume).await.is_err());
    let page = f
        .call("ListGroupResources", json!({"Group":"pool","MaxResults":1}))
        .await
        .unwrap();
    f.reopen();
    assert!(
        f.call(
            "ListGroupResources",
            json!({"Group":"pool","NextToken":page["NextToken"]})
        )
        .await
        .is_err()
    );
    assert_eq!(
        f.call("ListGroupResources", json!({"Group":"pool"}))
            .await
            .unwrap()["Resources"]
            .as_array()
            .unwrap()
            .len(),
        4
    );
}

struct Ec2 {
    task: tokio::task::JoinHandle<()>,
    discovery: Discovery,
    failure: Arc<Mutex<Option<String>>>,
    entered: Arc<tokio::sync::Notify>,
    release: Arc<tokio::sync::Notify>,
}
impl Ec2 {
    async fn start(f: &Fixture) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let path = f.root.join("discovery.json");
        std::fs::write(&path, json!({"services":{"ec2":endpoint}}).to_string()).unwrap();
        let failure = Arc::new(Mutex::new(None::<String>));
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let state = (
            failure.clone(),
            entered.clone(),
            release.clone(),
            f.ctx.clone(),
        );
        let router=axum::Router::new().fallback(axum::routing::post(|axum::extract::State((failure,entered,release,ctx)):axum::extract::State<(Arc<Mutex<Option<String>>>,Arc<tokio::sync::Notify>,Arc<tokio::sync::Notify>,Context)>,body:String|async move {
            let id=url::form_urlencoded::parse(body.as_bytes()).find(|(k,_)|k=="CapacityReservationId.1").unwrap().1.into_owned();
            let n=usize::from_str_radix(id.strip_prefix("cr-").unwrap(),16).unwrap();
            let mode=failure.lock().unwrap().clone();
            if n==2 {if mode.as_deref()==Some("wait") {entered.notify_one();release.notified().await;}
                else if let Some(mode)=mode {return (axum::http::StatusCode::INTERNAL_SERVER_ERROR,format!("<Response><Errors><Error><Code>{mode}</Code><Message>injected</Message></Error></Errors></Response>"));}}
            (axum::http::StatusCode::OK,format!("<DescribeCapacityReservationsResponse><capacityReservationSet><item><capacityReservationId>{id}</capacityReservationId><capacityReservationArn>{}</capacityReservationArn><ownerId>{}</ownerId><state>{}</state></item></capacityReservationSet></DescribeCapacityReservationsResponse>",reservation(&ctx,n),ctx.account,if n==3 {"cancelled"}else{"active"}))
        })).with_state(state);
        let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        Self {
            task,
            discovery: Discovery::new(path).unwrap(),
            failure,
            entered,
            release,
        }
    }
}
impl Drop for Ec2 {
    fn drop(&mut self) {
        self.task.abort();
    }
}

#[tokio::test]
async fn independent_membership_partial_failures_and_atomic_backend_errors() {
    let f = Fixture::new();
    f.create("pool").await;
    f.remote("pool");
    let ec2 = Ec2::start(&f).await;
    let request =
        json!({"Group":"pool","ResourceArns":[reservation(&f.ctx,1),reservation(&f.ctx,2)]});
    *ec2.failure.lock().unwrap() = Some("InternalError".into());
    assert!(
        handle(
            f.store(),
            &f.ctx,
            "GroupResources",
            &request,
            Some(&ec2.discovery)
        )
        .await
        .is_err()
    );
    assert!(
        f.call("ListGroupResources", json!({"Group":"pool"}))
            .await
            .unwrap()["Resources"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    *ec2.failure.lock().unwrap() = None;
    let mut foreign = f.ctx.clone();
    foreign.account = "111111111111".into();
    let result=handle(f.store(),&f.ctx,"GroupResources",&json!({"Group":"pool","ResourceArns":[reservation(&f.ctx,1),reservation(&f.ctx,1),reservation(&f.ctx,3),reservation(&foreign,1)]}),Some(&ec2.discovery)).await.unwrap();
    assert_eq!(result["Succeeded"], json!([reservation(&f.ctx, 1)]));
    assert_eq!(result["Failed"].as_array().unwrap().len(), 2);
    assert_eq!(result["Pending"], json!([]));
    handle(
        f.store(),
        &f.ctx,
        "GroupResources",
        &request,
        Some(&ec2.discovery),
    )
    .await
    .unwrap();
    assert_eq!(
        f.call("ListGroupResources", json!({"Group":"pool"}))
            .await
            .unwrap()["Resources"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    f.store().lock().unwrap().execute_batch("CREATE TRIGGER fail_group BEFORE UPDATE ON resource_groups BEGIN SELECT RAISE(FAIL,'group write'); END;").unwrap();
    assert!(
        handle(
            f.store(),
            &f.ctx,
            "GroupResources",
            &request,
            Some(&ec2.discovery)
        )
        .await
        .is_err()
    );
    assert_eq!(
        f.call("ListGroupResources", json!({"Group":"pool"}))
            .await
            .unwrap()["Resources"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    f.store()
        .lock()
        .unwrap()
        .execute_batch("DROP TRIGGER fail_group")
        .unwrap();
    std::fs::remove_file(f.root.join("discovery.json")).unwrap();
    assert!(
        handle(
            f.store(),
            &f.ctx,
            "GroupResources",
            &request,
            Some(&ec2.discovery)
        )
        .await
        .is_err()
    );
    assert_eq!(
        f.call("ListGroupResources", json!({"Group":"pool"}))
            .await
            .unwrap()["Resources"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
}

#[tokio::test]
async fn deletion_recreation_during_lookup_cannot_change_replacement_group() {
    let f = Fixture::new();
    f.create("pool").await;
    f.remote("pool");
    let ec2 = Ec2::start(&f).await;
    *ec2.failure.lock().unwrap() = Some("wait".into());
    let store = f.store.as_ref().unwrap().clone();
    let ctx = f.ctx.clone();
    let discovery = ec2.discovery.clone();
    let task = tokio::spawn(async move {
        handle(
            &store,
            &ctx,
            "GroupResources",
            &json!({"Group":"pool","ResourceArns":[reservation(&ctx,1),reservation(&ctx,2)]}),
            Some(&discovery),
        )
        .await
    });
    tokio::time::timeout(std::time::Duration::from_secs(3), ec2.entered.notified())
        .await
        .unwrap();
    f.call("DeleteGroup", json!({"Group":"pool"}))
        .await
        .unwrap();
    f.create("pool").await;
    ec2.release.notify_one();
    assert_eq!(task.await.unwrap().unwrap_err().code, "BadRequestException");
    assert!(
        f.call("ListGroupResources", json!({"Group":"pool"}))
            .await
            .unwrap()["Resources"]
            .as_array()
            .unwrap()
            .is_empty()
    );
}

#[test]
fn routing_uses_signing_service_for_s3_collisions() {
    for path in [
        "/groups",
        "/get-group",
        "/delete-group",
        "/group-resources",
        "/list-group-resources",
    ] {
        let uri: Uri = path.parse().unwrap();
        let mut headers = HeaderMap::new();
        assert!(!is_request(&uri, &headers));
        headers.insert("authorization","AWS4-HMAC-SHA256 Credential=test/20261205/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=test".parse().unwrap());
        assert!(!is_request(&uri, &headers));
        headers.insert("authorization","AWS4-HMAC-SHA256 Credential=test/20261205/us-east-1/resource-groups/aws4_request, SignedHeaders=host, Signature=test".parse().unwrap());
        assert!(is_request(&uri, &headers));
    }
}

#[tokio::test]
async fn configuration_tags_updates_and_ungroup_are_atomic_and_durable() {
    let mut f = Fixture::new();
    let created = f.create("pool").await;
    let arn = &created["Group"]["GroupArn"];
    assert_eq!(
        f.call("GetGroupQuery", json!({"Group":"pool"}))
            .await
            .unwrap_err()
            .code,
        "BadRequestException"
    );
    assert_eq!(
        f.call("GetGroupConfiguration", json!({"Group":"pool"}))
            .await
            .unwrap()["GroupConfiguration"],
        created["GroupConfiguration"]
    );
    f.call(
        "UpdateGroup",
        json!({"Group":"pool","Description":"changed"}),
    )
    .await
    .unwrap();
    f.call("Tag", json!({"Arn":arn,"Tags":{"Stage":"local"}}))
        .await
        .unwrap();
    assert_eq!(
        f.call("GetTags", json!({"Arn":arn})).await.unwrap()["Tags"],
        json!({"Team":"local","Stage":"local"})
    );
    assert!(
        f.call("Untag", json!({"Arn":arn,"Keys":["Team",true]}))
            .await
            .is_err()
    );
    assert_eq!(
        f.call("GetTags", json!({"Arn":arn})).await.unwrap()["Tags"]["Team"],
        "local"
    );
    f.call("Untag", json!({"Arn":arn,"Keys":["Team"]}))
        .await
        .unwrap();
    f.members("pool", 3);
    let page = f
        .call("ListGroupResources", json!({"Group":"pool","MaxResults":1}))
        .await
        .unwrap();
    let result = f
        .call(
            "UngroupResources",
            json!({"Group":"pool","ResourceArns":[reservation(&f.ctx,2),reservation(&f.ctx,4)]}),
        )
        .await
        .unwrap();
    assert_eq!(result["Succeeded"], json!([reservation(&f.ctx, 2)]));
    assert_eq!(result["Failed"].as_array().unwrap().len(), 1);
    let next = f
        .call(
            "ListGroupResources",
            json!({"Group":"pool","NextToken":page["NextToken"]}),
        )
        .await
        .unwrap();
    assert_eq!(
        next["ResourceIdentifiers"],
        json!([{"ResourceArn":reservation(&f.ctx,3),"ResourceType":RESOURCE}])
    );
    f.reopen();
    assert_eq!(
        f.call("GetGroup", json!({"Group":"pool"})).await.unwrap()["Group"]["Description"],
        "changed"
    );
    assert_eq!(
        f.call("GetTags", json!({"Arn":arn})).await.unwrap()["Tags"],
        json!({"Stage":"local"})
    );
    assert_eq!(
        f.call("ListGroupResources", json!({"Group":"pool"}))
            .await
            .unwrap()["Resources"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
}

#[cfg(feature = "ec2")]
#[tokio::test]
async fn local_membership_checks_current_identity_activation_and_expiry() {
    let f = Fixture::new();
    f.create("pool").await;
    let now = chrono::Utc::now();
    for (n, state, start, end) in [
        (1, "active", now, None),
        (2, "scheduled", now - chrono::Duration::seconds(1), None),
        (3, "active", now, Some(now - chrono::Duration::seconds(1))),
        (4, "cancelled", now, None),
    ] {
        let id = format!("cr-{n:017x}");
        let mut r = json!({"capacityReservationId":id,"capacityReservationArn":reservation(&f.ctx,n),"ownerId":f.ctx.account,"state":state,"startDate":start.to_rfc3339()});
        if let Some(end) = end {
            r["endDate"] = json!(end.to_rfc3339());
        }
        crate::ec2_catalog::save(
            &f.store().lock().unwrap(),
            &f.ctx,
            "capacity-reservation",
            &id,
            &r,
        )
        .unwrap();
    }
    let result=f.call("GroupResources",json!({"Group":"pool","ResourceArns":(1..=5).map(|n|reservation(&f.ctx,n)).collect::<Vec<_>>()})).await.unwrap();
    assert_eq!(
        result["Succeeded"],
        json!([reservation(&f.ctx, 1), reservation(&f.ctx, 2)])
    );
    assert_eq!(result["Failed"].as_array().unwrap().len(), 3);
    f.store().lock().unwrap().execute("UPDATE ec2_resources SET document=json_set(document,'$.ownerId','111111111111') WHERE id='cr-00000000000000001'",[]).unwrap();
    assert_eq!(
        f.call(
            "GroupResources",
            json!({"Group":"pool","ResourceArns":[reservation(&f.ctx,1)]})
        )
        .await
        .unwrap_err()
        .code,
        "InternalError"
    );
    assert_eq!(
        members(&f.store().lock().unwrap(), &f.ctx, &arn(&f.ctx, "pool"))
            .unwrap()
            .len(),
        2
    );
}

#[tokio::test]
async fn embedded_rest_router_serves_cli_shapes_tags_and_reopens_state() {
    let f = Fixture::new();
    let database = f.root.join("embedded.sqlite");
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let auth = "AWS4-HMAC-SHA256 Credential=test/20261205/us-east-1/resource-groups/aws4_request, SignedHeaders=host, Signature=test";
    for restart in [false, true] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let router = router(&database, None).unwrap();
        let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        if !restart {
            let response=client.post(format!("{endpoint}/groups")).header("authorization",auth).json(&json!({"Name":"pool","Configuration":[{"Type":POOL},{"Type":GENERIC,"Parameters":[{"Name":"allowed-resource-types","Values":[RESOURCE]}]}]})).send().await.unwrap();
            assert_eq!(response.status(), 200);
            assert!(response.headers().contains_key("x-amzn-requestid"));
            let group: Value = response.json().await.unwrap();
            let resource = percent_encoding::utf8_percent_encode(
                group["Group"]["GroupArn"].as_str().unwrap(),
                percent_encoding::NON_ALPHANUMERIC,
            )
            .to_string();
            let path = format!("{endpoint}/resources/{resource}/tags");
            assert_eq!(
                client
                    .put(&path)
                    .header("authorization", auth)
                    .json(&json!({"Tags":{"Team":"local"}}))
                    .send()
                    .await
                    .unwrap()
                    .status(),
                200
            );
            let tags: Value = client
                .get(&path)
                .header("authorization", auth)
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            assert_eq!(tags["Tags"], json!({"Team":"local"}));
            assert_eq!(
                client
                    .patch(&path)
                    .header("authorization", auth)
                    .json(&json!({"Keys":["Team"]}))
                    .send()
                    .await
                    .unwrap()
                    .status(),
                200
            );
            assert_eq!(client.post(format!("{endpoint}/put-group-configuration")).header("authorization",auth).json(&json!({"Group":"pool","Configuration":group["GroupConfiguration"]["Configuration"]})).send().await.unwrap().status(),202);
        }
        let response = client
            .post(format!("{endpoint}/get-group"))
            .header("authorization", auth)
            .json(&json!({"Group":"pool"}))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 200);
        assert_eq!(
            response.json::<Value>().await.unwrap()["Group"]["Name"],
            "pool"
        );
        task.abort();
        let _ = task.await;
    }
}

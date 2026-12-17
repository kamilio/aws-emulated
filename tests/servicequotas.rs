#![cfg(feature = "servicequotas")]
use aws_mock::{Context, Store, servicequotas};
use serde_json::{Value, json};
use std::sync::{Arc, Barrier};
struct Directory(std::path::PathBuf);
impl Directory {
    fn new() -> Self {
        Self(
            std::env::current_dir()
                .unwrap()
                .join(".work")
                .join(format!("quotas-{}", uuid::Uuid::new_v4())),
        )
    }
    fn open(&self) -> Store {
        Store::open(&self.0.join("state.sqlite")).unwrap()
    }
}
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
fn ctx() -> Context {
    Context {
        account: "111111111111".into(),
        region: "us-east-1".into(),
        endpoint: "http://localhost".into(),
        identity: None,
        access_key: "111111111111".into(),
    }
}
fn call(store: &Store, action: &str, input: Value) -> Value {
    servicequotas::handle(store, &ctx(), action, &input, 7).unwrap()
}
fn request() -> Value {
    json!({"ServiceCode":"ec2","QuotaCode":"L-1216C47A","DesiredValue":20})
}
fn error(store: &Store, action: &str, input: Value, code: &str) {
    assert_eq!(
        servicequotas::handle(store, &ctx(), action, &input, 7)
            .unwrap_err()
            .code,
        code
    );
}
#[test]
fn catalog_reads_filters_and_configured_values_match_floci() {
    let dir = Directory::new();
    let store = dir.open();
    let services = call(&store, "ListServices", json!({}))["Services"].clone();
    assert_eq!(services.as_array().unwrap().len(), 15);
    let codes: Vec<_> = services
        .as_array()
        .unwrap()
        .iter()
        .map(|s| s["ServiceCode"].as_str().unwrap())
        .collect();
    let mut sorted = codes.clone();
    sorted.sort();
    assert_eq!(codes, sorted);
    for service in codes.into_iter().chain(["widgetfactory", "AWS-Thing"]) {
        let quotas =
            call(&store, "ListServiceQuotas", json!({"ServiceCode":service}))["Quotas"].clone();
        for quota in quotas.as_array().unwrap() {
            let code = &quota["QuotaCode"];
            assert_eq!(
                call(
                    &store,
                    "GetServiceQuota",
                    json!({"ServiceCode":service,"QuotaCode":code})
                )["Quota"],
                *quota
            );
            assert_eq!(
                quota["QuotaArn"],
                format!(
                    "arn:aws:servicequotas:us-east-1:111111111111:{service}/{}",
                    code.as_str().unwrap()
                )
            );
        }
        assert_eq!(
            call(
                &store,
                "ListServiceQuotas",
                json!({"ServiceCode":service,"QuotaAppliedAtLevel":"RESOURCE"})
            )["Quotas"],
            json!([])
        );
        for level in ["ACCOUNT", "ALL"] {
            assert_eq!(
                call(
                    &store,
                    "ListServiceQuotas",
                    json!({"ServiceCode":service,"QuotaAppliedAtLevel":level})
                )["Quotas"],
                quotas
            );
        }
    }
    for vcpus in [0, 7, i32::MAX as u32] {
        let input = json!({"ServiceCode":"ec2","QuotaCode":"L-1216C47A"});
        assert_eq!(
            servicequotas::handle(&store, &ctx(), "GetServiceQuota", &input, vcpus).unwrap()["Quota"]
                ["Value"],
            json!(f64::from(vcpus))
        );
        assert_eq!(
            servicequotas::handle(&store, &ctx(), "GetAWSDefaultServiceQuota", &input, vcpus)
                .unwrap()["Quota"]["Value"],
            json!(5.0)
        );
    }
    let organization = call(
        &store,
        "GetServiceQuota",
        json!({"ServiceCode":"organizations","QuotaCode":"L-E619E033"}),
    );
    assert_eq!(organization["Quota"]["GlobalQuota"], true);
    let mut china = ctx();
    china.region = "cn-north-1".into();
    assert!(servicequotas::handle(&store,&china,"GetServiceQuota",&request(),7).unwrap()["Quota"]["QuotaArn"].as_str().unwrap().starts_with("arn:aws-cn:servicequotas:cn-north-1:"));
    error(
        &store,
        "GetServiceQuota",
        json!({"ServiceCode":"ec2","QuotaCode":"L-UNKNOWN"}),
        "NoSuchResourceException",
    );
}
#[test]
fn requests_survive_restart_and_remain_pending_without_changing_applied_quota() {
    let dir = Directory::new();
    let store = dir.open();
    let original = call(&store, "RequestServiceQuotaIncrease", request())["RequestedQuota"].clone();
    assert_eq!(original["Status"], "PENDING");
    assert_eq!(original["QuotaRequestedAtLevel"], "ACCOUNT");
    assert!(original["Created"].as_i64().unwrap() > 0);
    assert!(original.get("CaseId").is_none());
    drop(store);
    let store = dir.open();
    assert_eq!(
        call(
            &store,
            "GetRequestedServiceQuotaChange",
            json!({"RequestId":original["Id"]})
        )["RequestedQuota"],
        original
    );
    assert_eq!(
        call(
            &store,
            "ListRequestedServiceQuotaChangeHistoryByQuota",
            request()
        )["RequestedQuotas"],
        json!([original])
    );
    assert_eq!(
        call(&store, "GetServiceQuota", request())["Quota"]["Value"],
        json!(7.0)
    );
    error(
        &store,
        "RequestServiceQuotaIncrease",
        request(),
        "ResourceAlreadyExistsException",
    );
    for (account, region) in [("222222222222", "us-east-1"), ("111111111111", "us-west-2")] {
        let mut other = ctx();
        other.account = account.into();
        other.region = region.into();
        assert_eq!(
            servicequotas::handle(
                &store,
                &other,
                "GetRequestedServiceQuotaChange",
                &json!({"RequestId":original["Id"]}),
                7
            )
            .unwrap_err()
            .code,
            "NoSuchResourceException"
        );
        assert_eq!(
            servicequotas::handle(
                &store,
                &other,
                "ListRequestedServiceQuotaChangeHistoryByQuota",
                &request(),
                7
            )
            .unwrap()["RequestedQuotas"],
            json!([])
        );
        let result =
            servicequotas::handle(&store, &other, "RequestServiceQuotaIncrease", &request(), 7)
                .unwrap();
        assert_ne!(result["RequestedQuota"]["Id"], original["Id"]);
    }
}
#[test]
fn concurrent_admission_and_failed_writes_never_leave_multiple_or_partial_requests() {
    let dir = Directory::new();
    let store = Arc::new(dir.open());
    store.lock().unwrap().execute_batch("CREATE TRIGGER quota_fail BEFORE INSERT ON servicequotas_requests BEGIN SELECT RAISE(ABORT,'injected failure'); END;").unwrap();
    assert!(
        servicequotas::handle(&store, &ctx(), "RequestServiceQuotaIncrease", &request(), 7)
            .is_err()
    );
    assert_eq!(
        call(
            &store,
            "ListRequestedServiceQuotaChangeHistoryByQuota",
            request()
        )["RequestedQuotas"],
        json!([])
    );
    store
        .lock()
        .unwrap()
        .execute_batch("DROP TRIGGER quota_fail;")
        .unwrap();
    let barrier = Arc::new(Barrier::new(8));
    let results: Vec<_> = (0..8)
        .map(|_| {
            let store = store.clone();
            let barrier = barrier.clone();
            std::thread::spawn(move || {
                barrier.wait();
                servicequotas::handle(&store, &ctx(), "RequestServiceQuotaIncrease", &request(), 7)
            })
        })
        .collect();
    let results: Vec<_> = results
        .into_iter()
        .map(|thread| thread.join().unwrap())
        .collect();
    assert_eq!(results.iter().filter(|r| r.is_ok()).count(), 1);
    assert!(
        results
            .iter()
            .filter_map(|r| r.as_ref().err())
            .all(|e| e.code == "ResourceAlreadyExistsException")
    );
    assert_eq!(
        call(
            &store,
            "ListRequestedServiceQuotaChangeHistoryByQuota",
            request()
        )["RequestedQuotas"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
}
#[test]
fn pagination_and_validation_match_catalog_boundaries_without_writes() {
    let dir = Directory::new();
    let store = dir.open();
    let first = call(
        &store,
        "ListServiceQuotas",
        json!({"ServiceCode":"ec2","MaxResults":1}),
    );
    assert_eq!(first["NextToken"], "MQ");
    let next = call(
        &store,
        "ListServiceQuotas",
        json!({"ServiceCode":"ec2","NextToken":first["NextToken"]}),
    );
    assert_eq!(next["Quotas"].as_array().unwrap().len(), 3);
    assert!(next.get("NextToken").is_none());
    assert_eq!(
        call(
            &store,
            "ListServiceQuotas",
            json!({"ServiceCode":"ec2","NextToken":"MQ=="})
        ),
        next
    );
    for token in ["", "bad!", "LTE", "OTk5", "e30"] {
        error(
            &store,
            "ListServices",
            json!({"NextToken":token}),
            "InvalidPaginationTokenException",
        );
    }
    for max in [json!(0), json!(-1), json!(101)] {
        error(
            &store,
            "ListServices",
            json!({"MaxResults":max}),
            "IllegalArgumentException",
        );
    }
    for max in [
        json!(1.5),
        json!("1"),
        json!(true),
        json!({}),
        json!(2147483648i64),
    ] {
        error(
            &store,
            "ListServices",
            json!({"MaxResults":max}),
            "ValidationException",
        );
    }
    for code in ["", "c", "!!!", "1service", "code build", &"a".repeat(64)] {
        error(
            &store,
            "ListServiceQuotas",
            json!({"ServiceCode":code}),
            "IllegalArgumentException",
        );
    }
    for value in [json!(-1), json!(10000000001i64), json!("5"), Value::Null] {
        let mut input = request();
        input["DesiredValue"] = value;
        error(
            &store,
            "RequestServiceQuotaIncrease",
            input,
            "IllegalArgumentException",
        );
    }
    error(
        &store,
        "ListRequestedServiceQuotaChangeHistoryByQuota",
        json!({"ServiceCode":"ec2","QuotaCode":" "}),
        "IllegalArgumentException",
    );
    error(
        &store,
        "ListServiceQuotas",
        json!({"ServiceCode":"ec2","QuotaAppliedAtLevel":"account"}),
        "IllegalArgumentException",
    );
    assert_eq!(
        call(
            &store,
            "ListRequestedServiceQuotaChangeHistoryByQuota",
            request()
        )["RequestedQuotas"],
        json!([])
    );
}
#[tokio::test]
async fn embedded_router_exposes_json_protocol_without_other_services() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let dir = Directory::new();
    let router = servicequotas::router(dir.0.join("state.sqlite"), 7).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let body = request().to_string();
    let mut socket = tokio::net::TcpStream::connect(address).await.unwrap();
    socket.write_all(format!("POST / HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\nX-Amz-Target: ServiceQuotasV20190624.GetServiceQuota\r\nContent-Type: application/x-amz-json-1.1\r\nContent-Length: {}\r\n\r\n{body}",body.len()).as_bytes()).await.unwrap();
    let mut response = String::new();
    socket.read_to_string(&mut response).await.unwrap();
    let (headers, body) = response.split_once("\r\n\r\n").unwrap();
    assert!(headers.starts_with("HTTP/1.1 200"), "{response}");
    assert!(headers.contains("x-amzn-requestid"));
    assert_eq!(
        serde_json::from_str::<Value>(body).unwrap()["Quota"]["Value"],
        json!(7.0)
    );
    for body in [
        "",
        " \t\n",
        "[]",
        "null",
        "true",
        "1",
        "\"text\"",
        "{",
        "{}{}",
        "{} trailing",
    ] {
        let valid = body.trim().is_empty();
        #[cfg(feature = "cli")]
        {
            let mut headers = axum::http::HeaderMap::new();
            headers.insert(
                "x-amz-target",
                "ServiceQuotasV20190624.ListServices".parse().unwrap(),
            );
            let parsed = aws_mock::protocol::Request::parse(
                &axum::http::Method::POST,
                &"/".parse().unwrap(),
                &headers,
                body.as_bytes(),
            );
            if valid {
                assert_eq!(parsed.unwrap().input, json!({}));
            } else {
                assert_eq!(parsed.err().unwrap().code, "SerializationException");
            }
        }
        let mut socket = tokio::net::TcpStream::connect(address).await.unwrap();
        socket.write_all(format!("POST / HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\nX-Amz-Target: ServiceQuotasV20190624.ListServices\r\nContent-Type: application/x-amz-json-1.1\r\nContent-Length: {}\r\n\r\n{body}",body.len()).as_bytes()).await.unwrap();
        let mut response = String::new();
        socket.read_to_string(&mut response).await.unwrap();
        let (headers, body) = response.split_once("\r\n\r\n").unwrap();
        let result: Value = serde_json::from_str(body).unwrap();
        if valid {
            assert!(headers.starts_with("HTTP/1.1 200"), "{response}");
            assert_eq!(result["Services"].as_array().unwrap().len(), 15);
        } else {
            assert!(headers.starts_with("HTTP/1.1 400"), "{response}");
            assert_eq!(result["__type"], "SerializationException");
            assert_eq!(
                result["message"],
                "The request could not be parsed as valid JSON."
            );
        }
    }
    server.abort();
    let _ = server.await;
}

#[test]
fn local_outcomes_update_applied_values_atomically_and_keep_history_and_tags() {
    let dir = Directory::new();
    let store = dir.open();
    let arn = call(&store, "GetServiceQuota", request())["Quota"]["QuotaArn"].clone();
    call(
        &store,
        "TagResource",
        json!({"ResourceARN":arn,"Tags":[{"Key":"owner","Value":"local"}]}),
    );
    let pending = call(&store, "RequestServiceQuotaIncrease", request())["RequestedQuota"].clone();
    call(
        &store,
        "CreateSupportCase",
        json!({"RequestId":pending["Id"]}),
    );
    let opened = call(
        &store,
        "GetRequestedServiceQuotaChange",
        json!({"RequestId":pending["Id"]}),
    )["RequestedQuota"]
        .clone();
    assert_eq!(opened["Status"], "CASE_OPENED");
    assert!(opened["CaseId"].as_str().unwrap().starts_with("local-"));
    error(
        &store,
        "CreateSupportCase",
        json!({"RequestId":pending["Id"]}),
        "ResourceAlreadyExistsException",
    );
    store.lock().unwrap().execute_batch("CREATE TRIGGER fail_resolution BEFORE UPDATE ON servicequotas_requests BEGIN SELECT RAISE(ABORT,'resolution failure'); END").unwrap();
    assert!(
        servicequotas::resolve_request(&store, &ctx(), pending["Id"].as_str().unwrap(), "APPROVED")
            .is_err()
    );
    assert_eq!(
        call(&store, "GetServiceQuota", request())["Quota"]["Value"],
        7.0
    );
    assert_eq!(
        call(
            &store,
            "GetRequestedServiceQuotaChange",
            json!({"RequestId":pending["Id"]})
        )["RequestedQuota"]["Status"],
        "CASE_OPENED"
    );
    store
        .lock()
        .unwrap()
        .execute_batch("DROP TRIGGER fail_resolution")
        .unwrap();
    let approved =
        servicequotas::resolve_request(&store, &ctx(), pending["Id"].as_str().unwrap(), "APPROVED")
            .unwrap();
    assert_eq!(approved["Status"], "APPROVED");
    assert_eq!(
        servicequotas::resolve_request(&store, &ctx(), pending["Id"].as_str().unwrap(), "APPROVED")
            .unwrap(),
        approved
    );
    assert_eq!(
        call(&store, "GetServiceQuota", request())["Quota"]["Value"],
        20.0
    );
    assert_eq!(
        call(&store, "GetAWSDefaultServiceQuota", request())["Quota"]["Value"],
        5.0
    );
    assert_eq!(
        call(&store, "ListTagsForResource", json!({"ResourceARN":arn}))["Tags"],
        json!([{"Key":"owner","Value":"local"}])
    );
    error(
        &store,
        "RequestServiceQuotaIncrease",
        request(),
        "IllegalArgumentException",
    );
    let mut next = request();
    next["DesiredValue"] = json!(30);
    let second = call(&store, "RequestServiceQuotaIncrease", next)["RequestedQuota"].clone();
    servicequotas::resolve_request(&store, &ctx(), second["Id"].as_str().unwrap(), "DENIED")
        .unwrap();
    assert_eq!(
        call(&store, "GetServiceQuota", request())["Quota"]["Value"],
        20.0
    );
    drop(store);
    let store = dir.open();
    assert_eq!(
        call(&store, "GetServiceQuota", request())["Quota"]["Value"],
        20.0
    );
    let history = call(
        &store,
        "ListRequestedServiceQuotaChangeHistory",
        json!({"ServiceCode":"ec2"}),
    );
    assert_eq!(history["RequestedQuotas"].as_array().unwrap().len(), 2);
    assert_eq!(history["RequestedQuotas"][0]["Id"], second["Id"]);
}

#[test]
fn old_request_table_upgrades_without_losing_records_or_unrelated_data() {
    let dir = Directory::new();
    std::fs::create_dir_all(&dir.0).unwrap();
    let db = rusqlite::Connection::open(dir.0.join("state.sqlite")).unwrap();
    db.execute_batch("CREATE TABLE servicequotas_requests(account TEXT NOT NULL,region TEXT NOT NULL,id TEXT NOT NULL,service TEXT NOT NULL,quota TEXT NOT NULL,document TEXT NOT NULL,PRIMARY KEY(account,region,id),UNIQUE(account,region,service,quota)); CREATE TABLE preserved(value TEXT); INSERT INTO preserved VALUES('keep');").unwrap();
    let document = json!({"Id":"legacy-request","ServiceCode":"ec2","QuotaCode":"L-1216C47A","DesiredValue":20.0,"Status":"PENDING","QuotaRequestedAtLevel":"ACCOUNT","GlobalQuota":false,"Created":chrono::Utc::now().timestamp(),"LastUpdated":chrono::Utc::now().timestamp()});
    db.execute(
        "INSERT INTO servicequotas_requests VALUES(?1,?2,?3,?4,?5,?6)",
        rusqlite::params![
            ctx().account,
            ctx().region,
            "legacy-request",
            "ec2",
            "L-1216C47A",
            document.to_string()
        ],
    )
    .unwrap();
    drop(db);
    let store = dir.open();
    assert_eq!(
        call(
            &store,
            "GetRequestedServiceQuotaChange",
            json!({"RequestId":"legacy-request"})
        )["RequestedQuota"],
        document
    );
    assert_eq!(
        store
            .lock()
            .unwrap()
            .query_row("SELECT value FROM preserved", [], |r| r.get::<_, String>(0))
            .unwrap(),
        "keep"
    );
    servicequotas::resolve_request(&store, &ctx(), "legacy-request", "DENIED").unwrap();
    let fresh = call(&store, "RequestServiceQuotaIncrease", request())["RequestedQuota"].clone();
    assert_ne!(fresh["Id"], "legacy-request");
    drop(store);
    let store = dir.open();
    assert_eq!(
        call(
            &store,
            "ListRequestedServiceQuotaChangeHistoryByQuota",
            request()
        )["RequestedQuotas"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
}

#[test]
fn global_outcomes_are_shared_but_history_is_scoped_and_terminal_transitions_are_guarded() {
    let dir = Directory::new();
    let store = dir.open();
    let request = json!({"ServiceCode":"organizations","QuotaCode":"L-E619E033","DesiredValue":60});
    let pending =
        call(&store, "RequestServiceQuotaIncrease", request.clone())["RequestedQuota"].clone();
    assert!(
        servicequotas::resolve_request(
            &store,
            &ctx(),
            pending["Id"].as_str().unwrap(),
            "CASE_CLOSED"
        )
        .is_err()
    );
    servicequotas::resolve_request(&store, &ctx(), pending["Id"].as_str().unwrap(), "APPROVED")
        .unwrap();
    assert!(
        servicequotas::resolve_request(&store, &ctx(), pending["Id"].as_str().unwrap(), "DENIED")
            .is_err()
    );
    let mut other = ctx();
    other.region = "us-west-2".into();
    assert_eq!(
        servicequotas::handle(&store, &other, "GetServiceQuota", &request, 7).unwrap()["Quota"]["Value"],
        60.0
    );
    other.account = "222222222222".into();
    assert_eq!(
        servicequotas::handle(&store, &other, "GetServiceQuota", &request, 7).unwrap()["Quota"]["Value"],
        50.0
    );
}

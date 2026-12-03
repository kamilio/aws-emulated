#![cfg(all(feature = "appconfig", feature = "appconfigdata"))]
use serde_json::{Value, json};

#[tokio::test]
async fn embedded_data_router_keeps_tokens_and_configuration_across_restart() {
    let root = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("appconfigdata-router-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&root).unwrap();
    let database = root.join("state.sqlite");
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let authorization = "AWS4-HMAC-SHA256 Credential=test/20261203/us-east-1/appconfig/aws4_request, SignedHeaders=host, Signature=local";
    let router = aws_mock::appconfig::router(&database).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let app: Value = client
        .post(format!("{endpoint}/applications"))
        .header("authorization", authorization)
        .json(&json!({"Name":"embedded"}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let app = app["Id"].as_str().unwrap();
    let env: Value = client
        .post(format!("{endpoint}/applications/{app}/environments"))
        .header("authorization", authorization)
        .json(&json!({"Name":"local"}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let env = env["Id"].as_str().unwrap();
    let profile: Value = client
        .post(format!(
            "{endpoint}/applications/{app}/configurationprofiles"
        ))
        .header("authorization", authorization)
        .json(&json!({"Name":"settings","LocationUri":"hosted"}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let profile = profile["Id"].as_str().unwrap();
    assert_eq!(client.post(format!("{endpoint}/applications/{app}/configurationprofiles/{profile}/hostedconfigurationversions")).header("authorization",authorization).header("content-type","text/plain").body("embedded configuration").send().await.unwrap().error_for_status().unwrap().bytes().await.unwrap(),"embedded configuration");
    let _:Value=client.post(format!("{endpoint}/applications/{app}/environments/{env}/deployments")).header("authorization",authorization).json(&json!({"ConfigurationProfileId":profile,"ConfigurationVersion":"1","DeploymentStrategyId":"AppConfig.AllAtOnce"})).send().await.unwrap().error_for_status().unwrap().json().await.unwrap();
    server.abort();
    assert!(server.await.unwrap_err().is_cancelled());
    let mut token = String::new();
    for restart in [false, true] {
        let router = aws_mock::appconfigdata::router(&database, None).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        if !restart {
            let session:Value=client.post(format!("{endpoint}/configurationsessions")).header("authorization",authorization).json(&json!({"ApplicationIdentifier":app,"EnvironmentIdentifier":env,"ConfigurationProfileIdentifier":profile})).send().await.unwrap().error_for_status().unwrap().json().await.unwrap();
            token = session["InitialConfigurationToken"]
                .as_str()
                .unwrap()
                .to_owned();
        }
        let response = client
            .get(format!("{endpoint}/configuration"))
            .header("authorization", authorization)
            .query(&[("configuration_token", token.clone())])
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
        let next = response.headers()["next-poll-configuration-token"]
            .to_str()
            .unwrap()
            .to_owned();
        assert_eq!(
            response.bytes().await.unwrap(),
            if restart {
                ""
            } else {
                "embedded configuration"
            }
        );
        assert_eq!(
            client
                .get(format!("{endpoint}/configuration"))
                .header("authorization", authorization)
                .query(&[("configuration_token", &token)])
                .send()
                .await
                .unwrap()
                .status(),
            reqwest::StatusCode::BAD_REQUEST
        );
        token = next;
        server.abort();
        assert!(server.await.unwrap_err().is_cancelled());
    }
    std::fs::remove_dir_all(root).unwrap();
}

#![cfg(all(feature = "stepfunctions", feature = "iam"))]
use aws_mock::{Context, Store, iam, stepfunctions};
use serde_json::json;

#[tokio::test]
async fn embedded_requests_enforce_current_grants_and_issued_identity_validation() {
    let directory = std::env::current_dir().unwrap().join(".work").join(format!("states-iam-{}",uuid::Uuid::new_v4()));
    let store = Store::open(&directory.join("state.sqlite")).unwrap();
    let root = Context::from_request(&Default::default(), &"/".parse().unwrap(), "");
    let user = iam::handle(&store,&root,"CreateUser",&json!({"UserName":"caller"})).unwrap()["User"].clone();
    let caller = Context { identity: Some(json!({"Arn":user["Arn"],"UserId":user["UserId"]})), ..root.clone() };
    let machine = stepfunctions::handle(&store,&root,"CreateStateMachine",&json!({"name":"workflow","type":"EXPRESS","roleArn":"arn:aws:iam::000000000000:role/workflow","definition":json!({"StartAt":"Done","States":{"Done":{"Type":"Succeed"}}}).to_string()})).unwrap();
    let request = json!({"stateMachineArn":machine["stateMachineArn"]});
    assert_eq!(stepfunctions::handle(&store,&caller,"StartExecution",&request).unwrap_err().code,"AccessDeniedException");
    assert_eq!(stepfunctions::dispatch(&store,&caller,"StartSyncExecution",&request).await.unwrap_err().code,"AccessDeniedException");
    iam::handle(&store,&root,"PutUserPolicy",&json!({"UserName":"caller","PolicyName":"states","PolicyDocument":json!({"Statement":[{"Effect":"Allow","Action":"states:StartSyncExecution","Resource":machine["stateMachineArn"]}]}).to_string()})).unwrap();
    assert_eq!(stepfunctions::dispatch(&store,&caller,"StartSyncExecution",&request).await.unwrap()["status"],"SUCCEEDED");
    iam::handle(&store,&root,"DeleteUserPolicy",&json!({"UserName":"caller","PolicyName":"states"})).unwrap();
    assert_eq!(stepfunctions::dispatch(&store,&caller,"StartSyncExecution",&request).await.unwrap_err().code,"AccessDeniedException");
    let invalid = Context { access_key:"ASIA0000000000000000".into(), ..root.clone() };
    assert_eq!(stepfunctions::handle(&store,&invalid,"ListStateMachines",&json!({})).unwrap_err().code,"InvalidClientTokenId");
    let expired = Context { identity: Some(json!({"Arn":"arn:aws:iam::000000000000:root","UserId":"000000000000","Expiration":1})), ..root };
    assert_eq!(stepfunctions::handle(&store,&expired,"ListStateMachines",&json!({})).unwrap_err().code,"ExpiredToken");
    drop(store);
    std::fs::remove_dir_all(directory).unwrap();
}

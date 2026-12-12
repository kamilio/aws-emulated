#![cfg(all(feature = "sns", feature = "iam"))]
use aws_mock::{Context, Store, iam, sns};
use serde_json::json;

#[test]
fn embedded_sns_checks_grants_and_topic_denies_inside_its_transaction() {
    let path = std::env::current_dir().unwrap().join(".work").join(format!("sns-auth-{}",uuid::Uuid::new_v4()));
    let store = Store::open(&path.join("state.sqlite")).unwrap();
    let root = Context { account:"000000000000".into(),region:"us-east-1".into(),endpoint:String::new(),access_key:"test".into(),identity:None };
    let user = iam::handle(&store,&root,"CreateUser",&json!({"UserName":"publisher"})).unwrap()["User"].clone();
    let caller = Context { identity:Some(json!({"Arn":user["Arn"],"UserId":user["UserId"]})), ..root.clone() };
    let arn = sns::handle(&store,&root,"CreateTopic",&json!({"Name":"events"})).unwrap()["TopicArn"].clone();
    let input = json!({"TopicArn":arn,"Message":"event"});
    assert_eq!(sns::handle(&store,&caller,"Publish",&input).unwrap_err().code,"AuthorizationError");
    iam::handle(&store,&root,"PutUserPolicy",&json!({"UserName":"publisher","PolicyName":"publish","PolicyDocument":json!({"Statement":[{
        "Effect":"Allow","Action":"sns:Publish","Resource":arn
    }]}).to_string()})).unwrap();
    assert!(sns::handle(&store,&caller,"Publish",&input).unwrap()["MessageId"].is_string());
    sns::handle(&store,&root,"SetTopicAttributes",&json!({"TopicArn":arn,"AttributeName":"Policy","AttributeValue":json!({"Statement":[{
        "Effect":"Deny","Principal":"*","Action":"sns:Publish","Resource":arn
    }]}).to_string()})).unwrap();
    assert_eq!(sns::handle(&store,&caller,"Publish",&input).unwrap_err().code,"AuthorizationError");
    assert_eq!(sns::handle(&store,&root,"Publish",&input).unwrap_err().code,"AuthorizationError");
    drop(store);
    std::fs::remove_dir_all(path).unwrap();
}

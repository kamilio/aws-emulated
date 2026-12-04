use super::*;

#[test]
fn upstream_semantic_configuration_cases() {
    let ctx = Context::from_request(
        &axum::http::HeaderMap::new(),
        &"/".parse().unwrap(),
        "http://127.0.0.1:4566",
    );
    let cases: Vec<Value> = serde_json::from_str(include_str!(
        "../../../tests/fixtures/eventbridgev2-webhook-config.json"
    ))
    .unwrap();
    assert_eq!(cases.len(), 55);
    for case in cases {
        let previous = case["previous"]
            .as_str()
            .map(|kind| json!({"AuthConfiguration":{kind:{}}}));
        let result = validate(&ctx, &case["configuration"], previous.as_ref());
        if let Some(message) = case["error"].as_str() {
            let error = result.expect_err(case["test"].as_str().unwrap());
            assert_eq!(error.code, "InvalidInputException");
            assert_eq!(error.message, message, "{}", case["test"]);
        } else {
            assert_eq!(result.unwrap().0, case["echo"], "{}", case["test"]);
        }
    }
}

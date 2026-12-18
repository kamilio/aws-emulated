use super::*;

pub(super) fn get(id: &str) -> Result<Value, Error> {
    let (name, properties) = match id {
        "android" => (
            "Android",
            json!([
                {"name":"groupId","friendlyName":"Group ID","required":true},
                {"name":"artifactId","friendlyName":"Artifact ID","required":true},
                {"name":"artifactVersion","friendlyName":"Artifact Version","required":true},
                {"name":"invokerPackage","friendlyName":"Invoker Package","required":true}
            ]),
        ),
        "java" => (
            "Java",
            json!([
                {"name":"serviceName","friendlyName":"Service Name","required":true},
                {"name":"javaPackageName","friendlyName":"Java Package Name","required":true}
            ]),
        ),
        "javascript" => ("JavaScript", json!([])),
        "objectivec" => (
            "iOS (Objective-C)",
            json!([
                {"name":"classPrefix","friendlyName":"Class Prefix","required":true}
            ]),
        ),
        "ruby" => (
            "Ruby",
            json!([
                {"name":"service.name","friendlyName":"Service Name","required":true},
                {"name":"ruby.gem-name","friendlyName":"Ruby Gem Name","required":false},
                {"name":"ruby.gem-version","friendlyName":"Ruby Gem Version","required":false,"defaultValue":"1.0.0"}
            ]),
        ),
        "swift" => (
            "iOS (Swift)",
            json!([
                {"name":"classPrefix","friendlyName":"Class Prefix","required":true}
            ]),
        ),
        _ => return Err(missing()),
    };
    Ok(json!({
        "id":id,
        "friendlyName":name,
        "description":format!("SDK for {name}"),
        "configurationProperties":properties
    }))
}

pub(super) fn control(ctx: &Context, uri: &Uri, p: &[&str]) -> Result<(StatusCode, Value), Error> {
    let value = match p {
        ["sdktypes"] => page(
            ctx,
            uri,
            [
                "android",
                "java",
                "javascript",
                "objectivec",
                "ruby",
                "swift",
            ]
            .into_iter()
            .map(get)
            .collect::<Result<Vec<_>, _>>()?,
        )?,
        ["sdktypes", id] => get(id)?,
        _ => return Err(missing()),
    };
    Ok((StatusCode::OK, value))
}

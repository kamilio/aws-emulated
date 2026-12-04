//! IAM management-event fields from the AWS Query model, with sensitive members omitted.
use crate::{Context, Error, Store, cloudtrail_capture};
use serde_json::{Map, Value, json};
use std::{collections::BTreeSet, sync::OnceLock};

fn model() -> &'static Value {
    static MODEL: OnceLock<Value> = OnceLock::new();
    MODEL.get_or_init(|| {
        serde_json::from_str(include_str!("audit-shapes.json")).expect("bundled IAM audit shapes")
    })
}

/// Record the original Query fields and the operation result after credential resolution.
/// Read responses, sensitive model members and unknown fields never enter audit storage.
pub fn record(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
    result: &Result<Value, Error>,
) -> Result<(), Error> {
    if result
        .as_ref()
        .is_err_and(|e| matches!(e.code.as_str(), "NotImplemented" | "UnsupportedOperation"))
    {
        return Ok(());
    }
    let model = model();
    let operation = &model["operations"][action];
    let read = model["readOnlyActions"]
        .as_array()
        .expect("read actions")
        .iter()
        .any(|v| v == action);
    let error = result.as_ref().err();
    let parameters = if error
        .is_some_and(|e| matches!(e.code.as_str(), "AccessDenied" | "InvalidClientTokenId"))
    {
        Value::Null
    } else {
        operation["input"]
            .as_str()
            .and_then(|s| parameter(s, "", input))
            .unwrap_or(Value::Null)
    };
    let mut ctx = ctx.clone();
    ctx.region = match ctx.partition() {
        "aws-cn" => "cn-north-1",
        "aws-us-gov" => "us-gov-west-1",
        _ => "us-east-1",
    }
    .into();
    let mut event =
        cloudtrail_capture::event(&ctx, "iam", action, read, Value::Null, parameters, error);
    if let Some(identity) = &ctx.identity {
        if let Some(principal) = identity.get("UserId") {
            event["userIdentity"]["principalId"] = principal.clone();
        }
    }
    if let Some(error) = error {
        event["errorCode"] = model["errors"]
            .get(&error.code)
            .cloned()
            .unwrap_or_else(|| json!(error.code));
        event["errorMessage"] = json!(error.message);
    } else if !read {
        event["responseElements"] = operation["output"]
            .as_str()
            .and_then(|s| value(s, result.as_ref().expect("successful result"), true))
            .filter(|v| v.as_object().is_some_and(|o| !o.is_empty()))
            .unwrap_or(Value::Null);
    }
    // CloudTrail omits fields over 100 KiB; keep the event even for a large policy.
    for field in ["requestParameters", "responseElements"] {
        if event[field].to_string().len() > 100 * 1024 {
            event[field] = Value::Null;
        }
    }
    cloudtrail_capture::capture(store, &ctx, &event)
}

fn lower_first(name: &str) -> String {
    let mut chars = name.chars();
    match chars.next() {
        Some(first) => first.to_lowercase().chain(chars).collect(),
        None => String::new(),
    }
}

// Query indices are ordered numerically; sparse lists do not allocate their missing entries.
fn indices(input: &Value, prefix: &str) -> BTreeSet<u64> {
    input
        .as_object()
        .into_iter()
        .flat_map(|o| o.keys())
        .filter_map(|key| {
            let tail = key.strip_prefix(prefix)?;
            tail.split('.').next()?.parse().ok()
        })
        .collect()
}

fn parameter(name: &str, path: &str, input: &Value) -> Option<Value> {
    let shape = &model()["shapes"][name];
    if shape["sensitive"] == true {
        return None;
    }
    match shape["type"].as_str()? {
        "structure" => {
            let mut object = Map::new();
            for (key, child) in shape["members"].as_object()? {
                let field = if path.is_empty() {
                    key.clone()
                } else {
                    format!("{path}.{key}")
                };
                if let Some(v) = parameter(child.as_str()?, &field, input) {
                    object.insert(lower_first(key), v);
                }
            }
            (!object.is_empty()).then_some(Value::Object(object))
        }
        "list" => {
            let prefix = format!("{path}.member.");
            let entries = indices(input, &prefix);
            if entries.is_empty() {
                return None;
            }
            Some(Value::Array(
                entries
                    .into_iter()
                    .filter_map(|i| {
                        parameter(shape["member"].as_str()?, &format!("{prefix}{i}"), input)
                    })
                    .collect(),
            ))
        }
        "map" => {
            let prefix = format!("{path}.entry.");
            let entries = indices(input, &prefix);
            if entries.is_empty() {
                return None;
            }
            let mut object = Map::new();
            for i in entries {
                let entry = format!("{prefix}{i}");
                if let Some(key) = input[format!("{entry}.key")].as_str() {
                    object.insert(
                        key.into(),
                        parameter(shape["value"].as_str()?, &format!("{entry}.value"), input)
                            .unwrap_or(Value::Null),
                    );
                }
            }
            Some(Value::Object(object))
        }
        _ => input.get(path).and_then(|v| value(name, v, false)),
    }
}

fn value(name: &str, input: &Value, output: bool) -> Option<Value> {
    let shape = &model()["shapes"][name];
    if shape["sensitive"] == true || input.is_null() {
        return None;
    }
    match shape["type"].as_str()? {
        "structure" => {
            let mut object = Map::new();
            for (key, child) in shape["members"].as_object()? {
                if let Some(v) = input
                    .get(key)
                    .and_then(|v| value(child.as_str()?, v, output))
                {
                    object.insert(lower_first(key), v);
                }
            }
            Some(Value::Object(object))
        }
        "list" => Some(Value::Array(
            input
                .as_array()?
                .iter()
                .filter_map(|v| value(shape["member"].as_str()?, v, output))
                .collect(),
        )),
        "map" => Some(Value::Object(
            input
                .as_object()?
                .iter()
                .filter_map(|(k, v)| {
                    value(shape["value"].as_str()?, v, output).map(|v| (k.clone(), v))
                })
                .collect(),
        )),
        kind => {
            if input.is_object() || input.is_array() {
                return None;
            }
            if let Some(text) = input.as_str() {
                let trimmed = text.trim();
                match kind {
                    "integer" | "long" => {
                        if let Ok(n) = trimmed.parse::<i64>() {
                            return Some(json!(n));
                        }
                        if let Ok(n) = trimmed.parse::<u64>() {
                            return Some(json!(n));
                        }
                    }
                    "boolean" if matches!(trimmed, "true" | "false") => {
                        return Some(json!(trimmed == "true"));
                    }
                    "timestamp" if output => {
                        if let Ok(at) = chrono::DateTime::parse_from_rfc3339(trimmed) {
                            return Some(json!(
                                at.with_timezone(&chrono::Utc)
                                    .format("%b %-d, %Y %-I:%M:%S %p")
                                    .to_string()
                            ));
                        }
                    }
                    _ => {}
                }
            }
            // Invalid scalar types are preserved as sent, never guessed from their spelling.
            Some(input.clone())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request(action: &str, fields: Value) -> Value {
        parameter(
            model()["operations"][action]["input"].as_str().unwrap(),
            "",
            &fields,
        )
        .unwrap_or(Value::Null)
    }

    #[test]
    fn query_shapes_preserve_types_and_omit_sensitive_or_unknown_fields() {
        assert_eq!(
            request(
                "CreateRole",
                json!({"Action":"CreateRole","RoleName":"ops","MaxSessionDuration":"7200","Tags.member.10.Key":"ten","Tags.member.10.Value":"true","Tags.member.2.Key":"two","Tags.member.2.Value":"1","Unknown":"private"})
            ),
            json!({"roleName":"ops","maxSessionDuration":7200,"tags":[{"key":"two","value":"1"},{"key":"ten","value":"true"}]})
        );
        assert_eq!(
            request(
                "CreateLoginProfile",
                json!({"UserName":"alice","Password":"secret","PasswordResetRequired":"true"})
            ),
            json!({"userName":"alice","passwordResetRequired":true})
        );
        assert_eq!(
            request(
                "ChangePassword",
                json!({"OldPassword":"old","NewPassword":"new"})
            ),
            Value::Null
        );
        assert_eq!(
            request(
                "UploadServerCertificate",
                json!({"ServerCertificateName":"tls","PrivateKey":"private pem","CertificateBody":"public pem"})
            ),
            json!({"serverCertificateName":"tls","certificateBody":"public pem"})
        );
        assert_eq!(
            request(
                "UntagUser",
                json!({"UserName":"alice","TagKeys.member.2":"env","TagKeys.member.1":"team"})
            ),
            json!({"userName":"alice","tagKeys":["team","env"]})
        );
        assert_eq!(
            request("CreateRole", json!({"MaxSessionDuration":"not a number"})),
            json!({"maxSessionDuration":"not a number"})
        );
        assert_eq!(
            request("CreateUser", json!({"UserName":{"Password":"secret"}})),
            Value::Null
        );
    }

    #[test]
    fn response_shapes_redact_secrets_and_format_dates_without_changing_strings() {
        let source = json!({"AccessKey":{"UserName":"alice","AccessKeyId":"AKIAEXAMPLE","SecretAccessKey":"secret","CreateDate":"2023-07-19T21:25:09Z","Internal":"hidden"},"Unknown":"hidden"});
        let response = value("CreateAccessKeyResponse", &source, true).unwrap();
        assert_eq!(
            response,
            json!({"accessKey":{"userName":"alice","accessKeyId":"AKIAEXAMPLE","createDate":"Jul 19, 2023 9:25:09 PM"}})
        );
        let response = value("CreatePolicyResponse", &json!({"Policy":{"AttachmentCount":0,"PermissionsBoundaryUsageCount":"0","IsAttachable":"true","Description":"true","DefaultVersionId":"v1"}}), true).unwrap();
        assert_eq!(
            response,
            json!({"policy":{"attachmentCount":0,"permissionsBoundaryUsageCount":0,"isAttachable":true,"description":"true","defaultVersionId":"v1"}})
        );
        let response = value("CreateServiceSpecificCredentialResponse", &json!({"ServiceSpecificCredential":{"ServiceUserName":"alice","ServicePassword":"secret","ServiceCredentialSecret":"also secret"}}), true).unwrap();
        assert!(!response.to_string().contains("secret"));
    }

    #[test]
    fn bundled_model_is_closed_and_sensitive_shapes_are_marked() {
        let shapes = model()["shapes"].as_object().unwrap();
        for op in model()["operations"].as_object().unwrap().values() {
            for reference in op.as_object().unwrap().values() {
                assert!(shapes.contains_key(reference.as_str().unwrap()));
            }
        }
        for shape in shapes.values() {
            for reference in shape["members"]
                .as_object()
                .into_iter()
                .flat_map(|o| o.values())
                .chain(
                    [shape.get("member"), shape.get("value")]
                        .into_iter()
                        .flatten(),
                )
            {
                assert!(shapes.contains_key(reference.as_str().unwrap()));
            }
        }
        for name in [
            "accessKeySecretType",
            "passwordType",
            "privateKeyType",
            "servicePassword",
            "serviceCredentialSecret",
            "BootstrapDatum",
        ] {
            assert_eq!(shapes[name]["sensitive"], true, "{name}");
        }
        assert_eq!(model()["errors"]["NoSuchEntity"], "NoSuchEntityException");
        assert_eq!(
            model()["errors"]["ReportInProgress"],
            "CredentialReportNotReadyException"
        );
        assert!(
            model()["readOnlyActions"]
                .as_array()
                .unwrap()
                .iter()
                .any(|v| v == "GenerateCredentialReport")
        );
    }
}

//! Webhook semantic validation and public redaction, after request-shape checks.
use super::super::*;
use std::collections::BTreeSet;
pub(super) const WEBHOOK: &str = "WebhookEventsConfiguration";
pub(super) const STATIC: &str = "StaticTokenAuthConfiguration";
pub(super) const BASIC: &str = "BasicHttpAuthConfiguration";
pub(super) const HMAC: &str = "HmacAuthConfiguration";
const AUTH: &str = "WebhookEventsConfiguration.AuthConfiguration";
const METADATA: &str = "WebhookEventsConfiguration.MetadataHttpHeaders";
const COMMON: &[&str] = &[
    "host", "x-forwarded-for", "x-forwarded-host", "x-forwarded-proto", "connection",
    "transfer-encoding", "cookie", "via", "upgrade", "te", "keep-alive", "forwarded",
    "proxy-authorization", "trailer", "proxy-connection", "max-forwards",
];
fn copy_strings(input: &Value, output: &mut Value, fields: &[&str]) -> Result<(), Error> {
    for field in fields {
        if let Some(value) = text(input, field)? { output[field] = json!(value); }
    }
    Ok(())
}
fn refuse_auth_header(kind: &str, field: &str, value: Option<&str>) -> Result<(), Error> {
    if let Some(value) = value {
        let lower = value.to_ascii_lowercase();
        if COMMON.contains(&lower.as_str()) || matches!(lower.as_str(), "content-length" | "set-cookie") {
            return Err(invalid(format!("{AUTH}.{kind}.{field} can't be the header {value}: it is not allowed. Header names are case-insensitive.")));
        }
    }
    Ok(())
}
pub(super) fn auth(webhook: &Value) -> Result<&'static str, Error> {
    let present: Vec<_> = [STATIC, HMAC, BASIC].into_iter()
        .filter(|key| webhook["AuthConfiguration"].get(*key).is_some_and(|v| !v.is_null())).collect();
    if present.len() != 1 {
        return Err(invalid(format!("{AUTH} must set exactly one of StaticTokenAuthConfiguration, BasicHttpAuthConfiguration or HmacAuthConfiguration")));
    }
    Ok(present[0])
}
fn hmac_invalid(reason: impl std::fmt::Display) -> Error {
    invalid(format!("{AUTH}.{HMAC} is invalid: {reason}"))
}
fn hmac_secret(value: &str, config: &Value, rotating: bool) -> Result<String, Error> {
    let base64 = config["SecretEncoding"] == "BASE64";
    let value = if base64 { value.strip_prefix("whsec_").unwrap_or(value) } else { value };
    let length = if base64 {
        // Use the same Java-compatible decoder as request authentication.
        super::auth::base64(value).ok_or_else(|| invalid(if rotating {
            "Credential.HmacSecretValue must be standard Base64 when the SecretEncoding of the EventSource is BASE64".into()
        } else { format!("{AUTH}.{HMAC}.SecretValue must be standard Base64 when SecretEncoding is BASE64") }))?.len()
    } else { value.len() };
    if !(16..=512).contains(&length) {
        return Err(if rotating {
            invalid("Credential.HmacSecretValue cannot be used with the authentication settings of this EventSource")
        } else if length < 16 {
            hmac_invalid("SecretValue must be at least 16 bytes (for BASE64, after decoding)")
        } else { hmac_invalid("SecretValue must be at most 512 bytes (for BASE64, after decoding)") });
    }
    Ok(value.to_owned())
}
pub(in crate::eventbridgev2) fn key_scope(ctx: &Context, webhook: &Value) -> Result<(), Error> {
    if let Some(key) = text(webhook, "KmsKeyIdentifier")?.filter(|key| key.starts_with("arn:")) {
        let parts: Vec<_> = key.splitn(6, ':').collect();
        if parts.len() == 6 {
            for (field, actual, expected) in [("region", parts[3], ctx.region.as_str()), ("account", parts[4], ctx.account.as_str())] {
                if actual != expected {
                    return Err(invalid(format!("{WEBHOOK}.KmsKeyIdentifier {field} '{actual}' must match the caller's {field} '{expected}'")));
                }
            }
        }
    }
    Ok(())
}
// Returns the redacted configuration and the credential owner's acquisition fields.
pub(super) fn validate(ctx: &Context, configuration: &Value, previous: Option<&Value>) -> Result<(Value, Value), Error> {
    let object = configuration.as_object().ok_or_else(|| invalid("Configuration must be a structure"))?;
    if object.values().filter(|v| !v.is_null()).count() != 1 {
        return Err(invalid("Exactly one Configuration sub-field must be provided"));
    }
    let webhook = structure(configuration, WEBHOOK)?.ok_or_else(|| invalid("EventSource type is immutable: the configuration variant must remain WEBHOOK_EVENTS"))?;
    if let Some(previous) = previous {
        for member in [STATIC, BASIC, HMAC] {
            if ["SecretValue", "Username", "Password"].iter().any(|field| webhook["AuthConfiguration"][member].get(field).is_some_and(|v| !v.is_null())) {
                return Err(invalid("UpdateEventSource does not accept SecretValue, Username or Password; webhook credentials change only through RotateWebhookCredentials"));
            }
        }
        if let Ok(kind) = auth(webhook) {
            if auth(previous)? != kind {
                return Err(invalid("The webhook authentication type can't be changed after the EventSource is created"));
            }
        }
        key_scope(ctx, webhook)?;
    }
    let kind = auth(webhook)?;
    let settings = &webhook["AuthConfiguration"][kind];
    let mut echoed_auth = json!({});
    let mut credential = json!({"AuthType":match kind { STATIC => "STATIC_TOKEN", BASIC => "BASIC", _ => "HMAC" }});
    let mut auth_header = None;
    if kind == BASIC {
        let username = text(settings, "Username")?;
        let password = text(settings, "Password")?;
        if username.is_some() != password.is_some() {
            return Err(invalid(format!("{AUTH}.{BASIC} must set both Username and Password, or neither. Supplying only one is not valid; omit both to have EventBridge generate the credential.")));
        }
        if let Some(username) = username {
            credential["Username"] = json!(username);
            credential["SecretValue"] = json!(password.unwrap());
        }
    } else {
        let field = if kind == STATIC { "TokenHttpHeader" } else { "SignatureHttpHeader" };
        let selected = required(settings, field)?;
        auth_header = Some((selected, field));
        echoed_auth[field] = json!(selected);
        if let Some(value) = text(settings, "SecretValue")? {
            credential["SecretValue"] = json!(if kind == HMAC { hmac_secret(value, settings, false)? } else { value.to_owned() });
        }
        if kind == HMAC {
            let timestamp = text(settings, "TimestampHttpHeader")?;
            let composition = required(settings, "SignedMessageComposition")?;
            let signs_time = matches!(composition, "TIMESTAMP_DOT_BODY" | "MESSAGE_ID_DOT_TIMESTAMP_DOT_BODY");
            let tolerance = settings.get("TimestampToleranceInSeconds").filter(|v| !v.is_null());
            if tolerance.is_some() && timestamp.is_none() {
                return Err(hmac_invalid("TimestampToleranceInSeconds requires TimestampHttpHeader to be set"));
            }
            if timestamp.is_some() && !signs_time {
                return Err(hmac_invalid("TimestampHttpHeader and TimestampToleranceInSeconds require a SignedMessageComposition that signs the timestamp (TIMESTAMP_DOT_BODY or MESSAGE_ID_DOT_TIMESTAMP_DOT_BODY)"));
            }
            if signs_time && timestamp.is_none() {
                return Err(hmac_invalid(format!("{composition} requires TimestampHttpHeader to be set")));
            }
            if composition == "MESSAGE_ID_DOT_TIMESTAMP_DOT_BODY" && text(settings, "MessageIdHttpHeader")?.is_none() {
                return Err(hmac_invalid("MESSAGE_ID_DOT_TIMESTAMP_DOT_BODY requires MessageIdHttpHeader to be set"));
            }
            if timestamp.is_some_and(|v| v.eq_ignore_ascii_case(selected)) {
                if text(settings, "Delimiter")?.is_none() {
                    return Err(hmac_invalid("Delimiter is required when SignatureHttpHeader and TimestampHttpHeader are the same"));
                }
                if text(settings, "SignaturePrefix")?.is_none() || text(settings, "TimestampPrefix")?.is_none() {
                    return Err(hmac_invalid("SignaturePrefix and TimestampPrefix are both required when SignatureHttpHeader and TimestampHttpHeader are the same"));
                }
            }
            for field in ["SignatureHttpHeader", "TimestampHttpHeader", "MessageIdHttpHeader"] {
                refuse_auth_header(kind, field, text(settings, field)?)?;
            }
            copy_strings(settings, &mut echoed_auth, &["Algorithm", "Encoding", "SecretEncoding", "SignedMessageComposition", "SignaturePrefix", "TimestampPrefix", "Delimiter", "TimestampHttpHeader", "MessageIdHttpHeader"])?;
            if let Some(tolerance) = tolerance { echoed_auth["TimestampToleranceInSeconds"] = tolerance.clone(); }
        } else { refuse_auth_header(kind, field, Some(selected))?; }
    }
    if let Some(headers) = webhook.get("MetadataHttpHeaders").and_then(Value::as_array) {
        let mut seen = BTreeSet::new();
        for header in headers {
            let header = header.as_str().unwrap();
            let key = header.to_ascii_lowercase();
            if COMMON.contains(&key.as_str()) || key == "authorization" {
                return Err(invalid(format!("{METADATA} can't include the header {header}: it is not allowed")));
            }
            if let Some((auth_header, field)) = auth_header {
                if auth_header.eq_ignore_ascii_case(header) {
                    return Err(invalid(format!("{METADATA} can't include the header {header} because it is {kind}.{field}")));
                }
            }
            if !seen.insert(key) {
                return Err(invalid(format!("{METADATA} lists the header {header} more than once. Header names are case-insensitive.")));
            }
        }
    }
    let mut echo = json!({"RoleArn":required(webhook, "RoleArn")?,"AuthConfiguration":{kind:echoed_auth}});
    if let Some(key) = text(webhook, "KmsKeyIdentifier")? {
        if !key.is_empty() { credential["KmsKeyIdentifier"] = json!(key); }
        if !key.is_empty() || previous.is_some() { echo["KmsKeyIdentifier"] = json!(key); }
    }
    if let Some(headers) = webhook.get("MetadataHttpHeaders").filter(|v| !v.is_null()) { echo["MetadataHttpHeaders"] = headers.clone(); }
    if structure(webhook, "DeduplicationConfiguration")?.is_some() {
        echo["DeduplicationConfiguration"] = json!({"DeduplicationType":"CONTENT_BASED"});
    }
    if let Some(config) = structure(webhook, "LogConfiguration")? {
        let mut logs = json!({});
        copy_strings(config, &mut logs, &["Level", "IncludePayload"])?;
        echo["LogConfiguration"] = logs;
    }
    Ok((json!({WEBHOOK:echo}), credential))
}
pub(super) fn rotation_member(input: &Value) -> Result<Option<(&str, &str)>, Error> {
    let Some(credential) = structure(input, "Credential")? else { return Ok(None); };
    let present: Vec<_> = ["StaticTokenSecretValue", "BasicHttpPassword", "HmacSecretValue"].into_iter()
        .filter_map(|field| credential.get(field).and_then(Value::as_str).map(|value| (field, value))).collect();
    if present.len() != 1 {
        return Err(invalid("Credential must set exactly one of StaticTokenSecretValue, BasicHttpPassword or HmacSecretValue"));
    }
    Ok(Some(present[0]))
}
pub(super) fn rotation(webhook: &Value, credential: Option<(&str, &str)>) -> Result<Option<String>, Error> {
    let Some((given, value)) = credential else { return Ok(None); };
    let kind = auth(webhook)?;
    let field = match kind { STATIC => "StaticTokenSecretValue", BASIC => "BasicHttpPassword", _ => "HmacSecretValue" };
    if given != field {
        return Err(invalid(format!("Credential must set {field}, because the authentication type of this EventSource is {kind}")));
    }
    Ok(Some(if kind == HMAC { hmac_secret(value, &webhook["AuthConfiguration"][HMAC], true)? } else { value.to_owned() }))
}

#[cfg(test)]
#[path = "config_tests.rs"]
mod tests;

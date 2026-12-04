//! Webhook configuration validation and public redaction.
use super::super::*;
use std::collections::BTreeSet;
pub(super) const WEBHOOK: &str = "WebhookEventsConfiguration";
pub(super) const STATIC: &str = "StaticTokenAuthConfiguration";
pub(super) const BASIC: &str = "BasicHttpAuthConfiguration";
pub(super) const HMAC: &str = "HmacAuthConfiguration";
const COMMON: &[&str] = &[
    "host",
    "x-forwarded-for",
    "x-forwarded-host",
    "x-forwarded-proto",
    "connection",
    "transfer-encoding",
    "cookie",
    "via",
    "upgrade",
    "te",
    "keep-alive",
    "forwarded",
    "proxy-authorization",
    "trailer",
    "proxy-connection",
    "max-forwards",
];
fn copy_strings(input: &Value, output: &mut Value, fields: &[&str]) -> Result<(), Error> {
    for field in fields {
        if let Some(value) = text(input, field)? {
            output[field] = json!(value);
        }
    }
    Ok(())
}
fn enumeration(input: &Value, field: &str, values: &[&str], needed: bool) -> Result<(), Error> {
    match text(input, field)? {
        Some(value) if values.contains(&value) => Ok(()),
        None if !needed => Ok(()),
        _ => Err(invalid(format!("Invalid {field}"))),
    }
}
fn header(value: &str, max: usize, metadata: bool) -> Result<(), Error> {
    let lower = value.to_ascii_lowercase();
    if value.is_empty()
        || value.len() > max
        || !value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b))
        || COMMON.contains(&lower.as_str())
        || if metadata {
            lower == "authorization"
        } else {
            matches!(lower.as_str(), "content-length" | "set-cookie")
        }
    {
        return Err(invalid("Invalid or forbidden webhook HTTP header"));
    }
    Ok(())
}
fn secret(value: &str) -> Result<(), Error> {
    if !(6..=512).contains(&value.encode_utf16().count()) {
        return Err(invalid("Credential must contain 6 to 512 characters"));
    }
    Ok(())
}
pub(super) fn auth(webhook: &Value) -> Result<&'static str, Error> {
    let value = structure(webhook, "AuthConfiguration")?
        .ok_or_else(|| invalid("AuthConfiguration is required"))?;
    let present: Vec<_> = [STATIC, BASIC, HMAC]
        .into_iter()
        .filter(|key| value.get(*key).is_some_and(|v| !v.is_null()))
        .collect();
    if present.len() != 1 {
        return Err(invalid(
            "AuthConfiguration must set exactly one authentication type",
        ));
    }
    Ok(present[0])
}
pub(super) fn hmac_secret(value: &str, config: &Value) -> Result<String, Error> {
    secret(value)?;
    let base64 = config["SecretEncoding"] == "BASE64";
    let value = if base64 {
        value.strip_prefix("whsec_").unwrap_or(value)
    } else {
        value
    };
    let length = if base64 {
        // Java accepts an omitted final padding group in standard Base64.
        let engine = base64::engine::general_purpose::GeneralPurpose::new(
            &base64::alphabet::STANDARD,
            base64::engine::general_purpose::GeneralPurposeConfig::new()
                .with_decode_padding_mode(base64::engine::DecodePaddingMode::Indifferent),
        );
        engine
            .decode(value)
            .map_err(|_| invalid("HMAC SecretValue must be standard Base64"))?
            .len()
    } else {
        value.len()
    };
    if !(16..=512).contains(&length) {
        return Err(invalid("HMAC SecretValue must contain 16 to 512 bytes"));
    }
    Ok(value.to_owned())
}
// Returns the redacted configuration and the credential owner's acquisition fields.
pub(super) fn validate(
    ctx: &Context,
    configuration: &Value,
    previous: Option<&Value>,
) -> Result<(Value, Value), Error> {
    let object = configuration
        .as_object()
        .ok_or_else(|| invalid("Configuration must be a structure"))?;
    if object.values().filter(|v| !v.is_null()).count() != 1 {
        return Err(invalid(
            "Exactly one Configuration sub-field must be provided",
        ));
    }
    let webhook = structure(configuration, WEBHOOK)?
        .ok_or_else(|| invalid("Configuration type must remain WEBHOOK"))?;
    let kind = auth(webhook)?;
    let settings = structure(&webhook["AuthConfiguration"], kind)?.unwrap();
    if let Some(previous) = previous {
        if auth(previous)? != kind {
            return Err(invalid("The webhook authentication type cannot be changed"));
        }
        for member in [STATIC, BASIC, HMAC] {
            if ["SecretValue", "Username", "Password"].iter().any(|field| {
                webhook["AuthConfiguration"][member]
                    .get(field)
                    .is_some_and(|v| !v.is_null())
            }) {
                return Err(invalid(
                    "UpdateEventSource does not accept credentials; use RotateWebhookCredentials",
                ));
            }
        }
    }
    let role = required(webhook, "RoleArn")?;
    static ROLE: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
        regex::Regex::new(r"^arn:aws(-[a-z0-9]+)*:iam::[0-9]{12}:role/[A-Za-z0-9_+=,.@/-]+$")
            .unwrap()
    });
    if role.len() > 1600 || !ROLE.is_match(role) {
        return Err(invalid("Invalid RoleArn"));
    }
    if role.split(':').nth(4) != Some(&ctx.account) {
        return Err(error(
            "AccessDeniedException",
            "Access denied",
            StatusCode::FORBIDDEN,
        ));
    }
    let mut echo = json!({"RoleArn":role});
    let mut credential =
        json!({"AuthType":match kind { STATIC => "STATIC_TOKEN", BASIC => "BASIC", _ => "HMAC" }});
    if let Some(key) = text(webhook, "KmsKeyIdentifier")? {
        if key.len() > 2048
            || !key
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"_-/:".contains(&b))
        {
            return Err(invalid("Invalid KmsKeyIdentifier"));
        }
        if key.starts_with("arn:") {
            let parts: Vec<_> = key.splitn(6, ':').collect();
            if parts.len() == 6 && (parts[3] != ctx.region || parts[4] != ctx.account) {
                return Err(invalid(
                    "Webhook key must belong to the caller account and region",
                ));
            }
        }
        if !key.is_empty() {
            credential["KmsKeyIdentifier"] = json!(key);
        }
        if !key.is_empty() || previous.is_some() {
            echo["KmsKeyIdentifier"] = json!(key);
        }
    }
    let mut echoed_auth = json!({});
    let mut auth_header = None;
    if kind == BASIC {
        let username = text(settings, "Username")?;
        let password = text(settings, "Password")?;
        if username.is_some() != password.is_some() {
            return Err(invalid(
                "Basic authentication requires both username and password, or neither",
            ));
        }
        if let Some(username) = username {
            if username.is_empty()
                || username.encode_utf16().count() > 512
                || username
                    .chars()
                    .any(|c| c == ':' || matches!(c, ' ' | '\t' | '\n' | '\r' | '\x0b' | '\x0c'))
            {
                return Err(invalid("Invalid webhook username"));
            }
            secret(password.unwrap())?;
            credential["Username"] = json!(username);
            credential["SecretValue"] = json!(password.unwrap());
        }
    } else {
        let field = if kind == STATIC {
            "TokenHttpHeader"
        } else {
            "SignatureHttpHeader"
        };
        let selected = required(settings, field)?;
        header(selected, 512, false)?;
        auth_header = Some(selected);
        echoed_auth[field] = json!(selected);
        if let Some(value) = text(settings, "SecretValue")? {
            secret(value)?;
            credential["SecretValue"] = json!(if kind == HMAC {
                hmac_secret(value, settings)?
            } else {
                value.to_owned()
            });
        }
        if kind == HMAC {
            enumeration(settings, "Algorithm", &["SHA1", "SHA256"], true)?;
            enumeration(settings, "Encoding", &["HEX", "BASE64"], true)?;
            enumeration(settings, "SecretEncoding", &["RAW", "BASE64"], false)?;
            enumeration(
                settings,
                "SignedMessageComposition",
                &[
                    "BODY",
                    "TIMESTAMP_DOT_BODY",
                    "MESSAGE_ID_DOT_TIMESTAMP_DOT_BODY",
                ],
                true,
            )?;
            copy_strings(
                settings,
                &mut echoed_auth,
                &[
                    "Algorithm",
                    "Encoding",
                    "SecretEncoding",
                    "SignedMessageComposition",
                    "SignaturePrefix",
                    "TimestampPrefix",
                    "Delimiter",
                    "TimestampHttpHeader",
                    "MessageIdHttpHeader",
                ],
            )?;
            for field in ["SignaturePrefix", "TimestampPrefix", "Delimiter"] {
                if let Some(value) = text(settings, field)?
                    && (value.is_empty()
                        || value.len() > 64
                        || !value.bytes().all(|b| (32..=126).contains(&b)))
                {
                    return Err(invalid(format!("Invalid {field}")));
                }
            }
            for field in ["TimestampHttpHeader", "MessageIdHttpHeader"] {
                if let Some(value) = text(settings, field)? {
                    header(value, 512, false)?;
                }
            }
            let timestamp = text(settings, "TimestampHttpHeader")?;
            let signs_time = settings["SignedMessageComposition"] != "BODY";
            if signs_time != timestamp.is_some() {
                return Err(invalid(
                    "Timestamp header and timestamp message composition must be configured together",
                ));
            }
            if settings["SignedMessageComposition"] == "MESSAGE_ID_DOT_TIMESTAMP_DOT_BODY"
                && text(settings, "MessageIdHttpHeader")?.is_none()
            {
                return Err(invalid("MessageIdHttpHeader is required"));
            }
            if let Some(value) = settings
                .get("TimestampToleranceInSeconds")
                .filter(|v| !v.is_null())
            {
                if timestamp.is_none() || !value.as_u64().is_some_and(|v| (1..=900).contains(&v)) {
                    return Err(invalid("Invalid TimestampToleranceInSeconds"));
                }
                echoed_auth["TimestampToleranceInSeconds"] = value.clone();
            }
            if timestamp.is_some_and(|v| v.eq_ignore_ascii_case(selected))
                && ["Delimiter", "SignaturePrefix", "TimestampPrefix"]
                    .iter()
                    .any(|field| settings.get(field).is_none_or(Value::is_null))
            {
                return Err(invalid(
                    "Shared signature/timestamp headers require a delimiter and both prefixes",
                ));
            }
        }
    }
    echo["AuthConfiguration"] = json!({kind:echoed_auth});
    if let Some(value) = webhook.get("MetadataHttpHeaders").filter(|v| !v.is_null()) {
        let headers = value
            .as_array()
            .filter(|v| v.len() <= 20)
            .ok_or_else(|| invalid("MetadataHttpHeaders must contain at most 20 headers"))?;
        let mut seen = BTreeSet::new();
        for value in headers {
            let value = value
                .as_str()
                .ok_or_else(|| invalid("Invalid metadata header"))?;
            header(value, 128, true)?;
            if auth_header.is_some_and(|h| h.eq_ignore_ascii_case(value))
                || !seen.insert(value.to_ascii_lowercase())
            {
                return Err(invalid(
                    "Metadata headers cannot repeat or include the authentication header",
                ));
            }
        }
        echo["MetadataHttpHeaders"] = value.clone();
    }
    if let Some(config) = structure(webhook, "DeduplicationConfiguration")? {
        enumeration(config, "DeduplicationType", &["CONTENT_BASED"], true)?;
        echo["DeduplicationConfiguration"] = json!({"DeduplicationType":"CONTENT_BASED"});
    }
    if let Some(config) = structure(webhook, "LogConfiguration")? {
        enumeration(config, "Level", &["ERROR", "INFO", "OFF"], false)?;
        enumeration(config, "IncludePayload", &["ON_ERROR_ONLY", "FULL"], false)?;
        let mut logs = json!({});
        copy_strings(config, &mut logs, &["Level", "IncludePayload"])?;
        echo["LogConfiguration"] = logs;
    }
    Ok((json!({WEBHOOK:echo}), credential))
}

pub(super) fn rotation(webhook: &Value, input: &Value) -> Result<Option<String>, Error> {
    let Some(credential) = structure(input, "Credential")? else {
        return Ok(None);
    };
    let kind = auth(webhook)?;
    let field = match kind {
        STATIC => "StaticTokenSecretValue",
        BASIC => "BasicHttpPassword",
        _ => "HmacSecretValue",
    };
    let present: Vec<_> = [
        "StaticTokenSecretValue",
        "BasicHttpPassword",
        "HmacSecretValue",
    ]
    .into_iter()
    .filter(|key| credential.get(*key).is_some_and(|v| !v.is_null()))
    .collect();
    if present.len() != 1 || present[0] != field {
        return Err(invalid(format!(
            "Credential must set {field} for this source"
        )));
    }
    let value = required(credential, field)?;
    secret(value)?;
    Ok(Some(if kind == HMAC {
        hmac_secret(value, &webhook["AuthConfiguration"][HMAC])?
    } else {
        value.to_owned()
    }))
}

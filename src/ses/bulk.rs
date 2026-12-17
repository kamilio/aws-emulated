//! Bounded local bulk delivery using the ordinary SES sender and capture store.
use super::*;

pub(super) fn send_bulk(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let v2 = action == "SendBulkEmail";
    let entries = input[if v2 {
        "BulkEmailEntries"
    } else {
        "Destinations"
    }]
    .as_array()
    .filter(|v| !v.is_empty() && v.len() <= 50)
    .ok_or_else(|| invalid("Bulk email requires 1 to 50 destinations"))?;
    for key in ["EndpointId", "TenantName", "ConfigurationOverrides"] {
        if input.get(key).is_some() {
            return Err(Error::unsupported(&format!("SES bulk {key}")));
        }
    }
    if v2
        && input["DefaultContent"]
            .as_object()
            .is_none_or(|v| v.len() != 1 || !v.get("Template").is_some_and(Value::is_object))
    {
        return Err(invalid("DefaultContent must select a template"));
    }
    let mut base = input.clone();
    base.as_object_mut()
        .ok_or_else(|| invalid("Expected an object"))?
        .remove(if v2 {
            "BulkEmailEntries"
        } else {
            "Destinations"
        });
    let mut results = Vec::with_capacity(entries.len());
    for entry in entries {
        let mut request = base.clone();
        request["Destination"] = entry["Destination"].clone();
        let (send_action, tag_key) = if v2 {
            request["Content"] = input["DefaultContent"].clone();
            if let Some(data) = entry["ReplacementEmailContent"]["ReplacementTemplate"]
                .get("ReplacementTemplateData")
            {
                request["Content"]["Template"]["TemplateData"] = data.clone();
            }
            ("SendEmail", "EmailTags")
        } else {
            request["TemplateData"] = entry
                .get("ReplacementTemplateData")
                .unwrap_or(&input["DefaultTemplateData"])
                .clone();
            ("SendTemplatedEmail", "Tags")
        };
        request[tag_key] = entry
            .get("ReplacementTags")
            .unwrap_or(
                &input[if v2 {
                    "DefaultEmailTags"
                } else {
                    "DefaultTags"
                }],
            )
            .clone();
        db.execute_batch("SAVEPOINT ses_bulk_entry")?;
        let malformed_replacement = entry.get("ReplacementEmailContent").is_some_and(|content| {
            content.as_object().is_none_or(|value| {
                value.len() != 1
                    || value
                        .get("ReplacementTemplate")
                        .and_then(Value::as_object)
                        .is_none_or(|template| {
                            template.len() != 1
                                || !template
                                    .get("ReplacementTemplateData")
                                    .is_some_and(Value::is_string)
                        })
            })
        });
        let result = if malformed_replacement {
            Err(invalid(
                "ReplacementEmailContent must contain ReplacementTemplateData",
            ))
        } else if entry.get("ReplacementHeaders").is_some()
            || request["Content"]["Template"].get("Headers").is_some()
            || request["Content"]["Template"].get("Attachments").is_some()
        {
            Err(Error::unsupported(
                "SES bulk template headers and attachments",
            ))
        } else {
            send(db, ctx, send_action, &request)
        };
        match result {
            Ok(mut result) => {
                result["Status"] = json!(if v2 { "SUCCESS" } else { "Success" });
                results.push(result);
            }
            Err(error) => {
                db.execute_batch("ROLLBACK TO ses_bulk_entry")?;
                let (legacy, modern) = match error.code.as_str() {
                    "MessageRejected" => ("MessageRejected", "MESSAGE_REJECTED"),
                    "TemplateDoesNotExist" => ("TemplateDoesNotExist", "TEMPLATE_DOES_NOT_EXIST"),
                    "ConfigurationSetDoesNotExist" => (
                        "ConfigurationSetDoesNotExist",
                        "CONFIGURATION_SET_DOES_NOT_EXIST",
                    ),
                    "AccountSendingPausedException" => {
                        ("AccountSendingPaused", "ACCOUNT_SENDING_PAUSED")
                    }
                    "ConfigurationSetSendingPausedException" => (
                        "ConfigurationSetSendingPaused",
                        "CONFIGURATION_SET_SENDING_PAUSED",
                    ),
                    "InvalidParameterValue" | "MissingRenderingAttributeException" => {
                        ("InvalidParameterValue", "INVALID_PARAMETER_VALUE")
                    }
                    _ => ("Failed", "FAILED"),
                };
                results.push(json!({"Status":if v2 {modern}else{legacy},"Error":error.message}));
            }
        }
        db.execute_batch("RELEASE ses_bulk_entry")?;
    }
    Ok(json!({if v2 {"BulkEmailEntryResults"}else{"Status"}:results}))
}

pub(super) fn test_render(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let message = render(
        &selected_template(db, ctx, input, "TemplateName")?,
        required(input, "TemplateData")?,
    )?;
    let boundary = format!("ses-{}", uuid::Uuid::new_v4());
    let subject = STANDARD.encode(message["Subject"]["Data"].as_str().unwrap_or_default());
    let mut mime = format!(
        "Subject: =?UTF-8?B?{subject}?=\r\nMIME-Version: 1.0\r\nContent-Type: multipart/alternative; boundary=\"{boundary}\"\r\n\r\n"
    );
    for (key, kind) in [("Text", "plain"), ("Html", "html")] {
        if let Some(body) = message["Body"][key]["Data"].as_str() {
            mime.push_str(&format!("--{boundary}\r\nContent-Type: text/{kind}; charset=UTF-8\r\nContent-Transfer-Encoding: base64\r\n\r\n"));
            for line in STANDARD.encode(body).as_bytes().chunks(76) {
                mime.push_str(std::str::from_utf8(line).expect("base64"));
                mime.push_str("\r\n");
            }
        }
    }
    mime.push_str(&format!("--{boundary}--\r\n"));
    Ok(json!({"RenderedTemplate":mime}))
}

pub(super) fn email_tags(value: &Value) -> Result<Value, Error> {
    if value.is_null() {
        return Ok(json!([]));
    }
    let tags = value
        .as_array()
        .filter(|v| v.len() <= 50)
        .ok_or_else(|| invalid("At most 50 email tags are allowed"))?;
    for tag in tags {
        for key in ["Name", "Value"] {
            let text = required(tag, key)?;
            if text.len() > 256
                || !text
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-'))
            {
                return Err(invalid("Invalid email tag"));
            }
        }
    }
    Ok(value.clone())
}

use super::*;

pub(super) const KIND: &str = "custom-verification-email-template";

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let v2 = input["_v2"] == true;
    execute(db, ctx, action, input, v2).map_err(|mut e| {
        e.code = match e.code.as_str() {
            "NotFoundException" if !v2 => "CustomVerificationEmailTemplateDoesNotExist",
            "AlreadyExistsException" if !v2 => "CustomVerificationEmailTemplateAlreadyExists",
            "InvalidParameterValue" if v2 => "BadRequestException",
            "FromEmailAddressNotVerified" if v2 => "BadRequestException",
            "ConfigurationSetDoesNotExist" if v2 => "NotFoundException",
            _ => return e,
        }
        .into();
        e
    })
}

fn execute(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
    v2: bool,
) -> Result<Value, Error> {
    if action == "ListCustomVerificationEmailTemplates" {
        let mut paging = input.clone();
        if !v2 {
            paging["MaxItems"] = json!(
                input["MaxResults"]
                    .as_u64()
                    .filter(|n| (1..=50).contains(n))
                    .unwrap_or(50)
            );
        }
        let mut result = list(db, ctx, KIND, &paging)?;
        let rows = result.as_object_mut().unwrap().remove("Items").unwrap();
        result["CustomVerificationEmailTemplates"] = json!(
            rows.as_array()
                .unwrap()
                .iter()
                .map(|row| &row["Document"])
                .collect::<Vec<_>>()
        );
        return Ok(result);
    }
    let n = required(input, "TemplateName")?;
    name(n)?;
    match action {
        "CreateCustomVerificationEmailTemplate" | "UpdateCustomVerificationEmailTemplate" => {
            let updating = action == "UpdateCustomVerificationEmailTemplate";
            let mut value = if updating {
                load(db, ctx, KIND, n)?
            } else {
                json!({"TemplateName":n,"Tags":if v2 {tags(input.get("Tags"))?} else {json!([])}})
            };
            for field in [
                "FromEmailAddress",
                "TemplateSubject",
                "TemplateContent",
                "SuccessRedirectionURL",
                "FailureRedirectionURL",
            ] {
                if !updating || v2 || input.get(field).is_some() {
                    value[field] = json!(required(input, field)?);
                }
            }
            let sender = mailbox(required(&value, "FromEmailAddress")?)?;
            if verified(db, ctx, &sender)?.is_none() {
                return Err(Error::new(
                    "FromEmailAddressNotVerified",
                    "Template sender is not verified in this account and region",
                ));
            }
            if required(&value, "TemplateSubject")?.contains(['\r', '\n']) {
                return Err(invalid("TemplateSubject cannot contain line breaks"));
            }
            if required(&value, "TemplateContent")?.len()
                + required(&value, "TemplateSubject")?.len()
                >= 10 * 1024 * 1024
            {
                return Err(Error::new(
                    if v2 {
                        "BadRequestException"
                    } else {
                        "CustomVerificationEmailInvalidContent"
                    },
                    "TemplateContent exceeds 10 MB",
                ));
            }
            for field in ["SuccessRedirectionURL", "FailureRedirectionURL"] {
                let url = url::Url::parse(required(&value, field)?)
                    .map_err(|_| invalid(format!("Invalid {field}")))?;
                if !matches!(url.scheme(), "http" | "https") || url.host_str().is_none() {
                    return Err(invalid(format!("Invalid {field}")));
                }
            }
            if updating {
                save(db, ctx, KIND, n, &value)?;
            } else {
                create(db, ctx, KIND, n, &value)?;
            }
            Ok(json!({}))
        }
        "GetCustomVerificationEmailTemplate" => {
            let mut value = load(db, ctx, KIND, n)?;
            if !v2 {
                value.as_object_mut().unwrap().remove("Tags");
            }
            Ok(value)
        }
        "DeleteCustomVerificationEmailTemplate" => {
            if v2 {
                load(db, ctx, KIND, n)?;
            }
            delete(db, ctx, KIND, n)?;
            Ok(json!({}))
        }
        "SendCustomVerificationEmail" => {
            if account::settings(db, ctx)?["ProductionAccessEnabled"] == false {
                return Err(Error::new(
                    if v2 {
                        "MessageRejected"
                    } else {
                        "ProductionAccessNotGranted"
                    },
                    "Custom verification email requires production access",
                ));
            }
            let value = load(db, ctx, KIND, n)?;
            let email = required(input, "EmailAddress")?;
            if mailbox(email)? != email {
                return Err(invalid("Expected an email address without a display name"));
            }
            let sender = mailbox(required(&value, "FromEmailAddress")?)?;
            if verified(db, ctx, &sender)?.is_none() {
                return Err(Error::new(
                    "FromEmailAddressNotVerified",
                    "Template sender is not verified in this account and region",
                ));
            }
            let mut message = json!({
                "Source":value["FromEmailAddress"],
                "Destination":{"ToAddresses":[email]},
                "Message":{"Subject":{"Data":value["TemplateSubject"]},"Body":{"Html":{"Data":value["TemplateContent"]}}}
            });
            if input.get("ConfigurationSetName").is_some() {
                message["ConfigurationSetName"] = json!(required(input, "ConfigurationSetName")?);
            }
            let result = send(db, ctx, "SendEmail", &message)?;
            match load(db, ctx, "identity", email) {
                Ok(_) => {}
                Err(e) if e.code == "NotFoundException" => {
                    let mut identity = new_identity(email);
                    identity["VerifiedForSendingStatus"] = json!(false);
                    identity["VerificationStatus"] = json!("PENDING");
                    save(db, ctx, "identity", email, &identity)?;
                }
                Err(e) => return Err(e),
            }
            Ok(result)
        }
        _ => Err(Error::unsupported(action)),
    }
}

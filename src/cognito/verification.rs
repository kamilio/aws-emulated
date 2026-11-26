use super::*;
use base64::{Engine, engine::general_purpose::STANDARD};
use rand::Rng;

pub(super) fn handles(action: &str) -> bool {
    matches!(
        action,
        "SignUp"
            | "ConfirmSignUp"
            | "ResendConfirmationCode"
            | "AdminConfirmSignUp"
            | "ForgotPassword"
            | "ConfirmForgotPassword"
    )
}
fn code_error(code: &str) -> Error {
    Error::new(
        code,
        "Invalid verification code provided, please request a new code",
    )
}
fn details(email: &str) -> Value {
    let masked = email
        .split_once('@')
        .map(|(local, domain)| format!("{}***@{}", local.chars().next().unwrap_or('*'), domain))
        .unwrap_or_else(|| "***".into());
    json!({"AttributeName":"email","DeliveryMedium":"EMAIL","Destination":masked})
}
fn email<'a>(pool: &Value, user: &'a Value, recovery: bool) -> Result<Option<&'a str>, Error> {
    if recovery {
        let configured = pool["AccountRecoverySetting"]["RecoveryMechanisms"].as_array();
        let mut methods = configured.cloned().unwrap_or_else(|| {
            vec![
                json!({"Name":"verified_email","Priority":1}),
                json!({"Name":"verified_phone_number","Priority":2}),
            ]
        });
        methods.sort_by_key(|v| v["Priority"].as_u64().unwrap_or(u64::MAX));
        for method in methods {
            match method["Name"].as_str() {
                Some("admin_only") => {
                    return Err(denied("Contact an administrator to reset the password"));
                }
                Some("verified_email")
                    if users::attribute(user, "email_verified") == Some("true") =>
                {
                    if let Some(email) = users::attribute(user, "email") {
                        return Ok(Some(email));
                    }
                }
                Some("verified_phone_number")
                    if users::attribute(user, "phone_number_verified") == Some("true") =>
                {
                    return Err(Error::unsupported("Cognito SMS recovery"));
                }
                Some("verified_email" | "verified_phone_number") => {}
                _ => return Err(invalid("Invalid account recovery mechanism")),
            }
        }
        return Err(invalid(
            "No verified contact is available for password recovery",
        ));
    }
    let automatic = pool["AutoVerifiedAttributes"].as_array();
    if automatic.is_some_and(|v| v.contains(&json!("phone_number")))
        && users::attribute(user, "phone_number").is_some()
    {
        return Err(Error::unsupported("Cognito SMS verification"));
    }
    if automatic.is_some_and(|v| v.contains(&json!("email"))) {
        return users::attribute(user, "email")
            .map(Some)
            .ok_or_else(|| invalid("Email is required for verification"));
    }
    Ok(None)
}
pub(super) fn control(
    db: &Connection,
    caller: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if action == "AdminConfirmSignUp" {
        let pool_id = required(input, "UserPoolId")?;
        let pool = load(db, caller, "pool", pool_id)?;
        let (id, mut user) = users::find(db, caller, &pool, required(input, "Username")?)?;
        if user["UserStatus"] != "UNCONFIRMED" {
            return Err(denied("User cannot be confirmed in the current state"));
        }
        user["UserStatus"] = json!("CONFIRMED");
        user["UserLastModifiedDate"] = json!(now());
        let mut saved = private(db, caller, "user", &id)?;
        if let Some(codes) = saved["verification"].as_object_mut() {
            codes.remove("signup");
        }
        save_private(db, caller, "user", &id, &saved)?;
        save(db, caller, "user", &id, pool_id, &user)?;
        return Ok(json!({}));
    }
    let (ctx, client) = public_resource(db, caller, "client", required(input, "ClientId")?)?;
    let pool_id = required(&client, "UserPoolId")?;
    let mut pool = load(db, &ctx, "pool", pool_id)?;
    let username = required(input, "Username")?;
    crypto::secret_hash(&client, username, input["SecretHash"].as_str())?;
    if action == "SignUp" {
        if pool["AdminCreateUserConfig"]["AllowAdminCreateUserOnly"] == true {
            return Err(denied("Self registration is disabled for this pool"));
        }
        let attributes = input.get("UserAttributes").cloned().unwrap_or(json!([]));
        for attribute in attributes
            .as_array()
            .ok_or_else(|| invalid("UserAttributes must be an array"))?
        {
            let name = required(attribute, "Name")?;
            if matches!(name, "sub" | "email_verified" | "phone_number_verified")
                || name.starts_with("dev:")
                || client["WriteAttributes"]
                    .as_array()
                    .is_some_and(|v| !v.contains(&json!(name)))
            {
                return Err(invalid("Attribute is not writable by this client"));
            }
        }
        let user = users::create(
            db,
            &ctx,
            &mut pool,
            input,
            required(input, "Password")?,
            "UNCONFIRMED",
        )?;
        for attr in pool["SchemaAttributes"].as_array().expect("schema") {
            if attr["Required"] == true
                && users::attribute(&user, required(attr, "Name")?).is_none_or(str::is_empty)
            {
                return Err(invalid("A required user attribute is missing"));
            }
        }
        let mut response = json!({"UserConfirmed":false,"UserSub":users::attribute(&user,"sub")});
        if let Some(email) = email(&pool, &user, false)? {
            issue(db, &ctx, &pool, &client, &user, email, "signup")?;
            response["CodeDeliveryDetails"] = details(email);
        }
        return Ok(response);
    }
    let (id, mut user) = match users::find(db, &ctx, &pool, username) {
        Ok(user) => user,
        Err(e)
            if e.code == "UserNotFoundException"
                && client["PreventUserExistenceErrors"] == "ENABLED"
                && matches!(
                    action,
                    "ForgotPassword" | "ResendConfirmationCode" | "ConfirmForgotPassword"
                ) =>
        {
            return if action == "ConfirmForgotPassword" {
                Err(code_error("CodeMismatchException"))
            } else {
                Ok(json!({"CodeDeliveryDetails":details(username)}))
            };
        }
        Err(e) => return Err(e),
    };
    if user["Enabled"] != true {
        return Err(denied("User is disabled"));
    }
    if matches!(action, "ConfirmSignUp" | "ResendConfirmationCode")
        && user["UserStatus"] != "UNCONFIRMED"
    {
        return Err(invalid(
            "User is already confirmed or was created by an administrator",
        ));
    }
    if matches!(action, "ForgotPassword" | "ConfirmForgotPassword")
        && user["UserStatus"] == "UNCONFIRMED"
    {
        return Err(Error::new(
            "UserNotConfirmedException",
            "User is not confirmed",
        ));
    }
    match action {
        "ResendConfirmationCode" | "ForgotPassword" => {
            let recovery = action == "ForgotPassword";
            let email = email(&pool, &user, recovery)?
                .ok_or_else(|| invalid("Automatic email verification is disabled"))?;
            issue(
                db,
                &ctx,
                &pool,
                &client,
                &user,
                email,
                if recovery { "reset" } else { "signup" },
            )?;
            Ok(json!({"CodeDeliveryDetails":details(email)}))
        }
        "ConfirmSignUp" => {
            if input["ForceAliasCreation"] == true {
                return Err(Error::unsupported("Forcing Cognito alias migration"));
            }
            consume(
                db,
                &ctx,
                &id,
                &user,
                "signup",
                required(input, "ConfirmationCode")?,
            )?;
            let attrs = user["Attributes"].as_array_mut().expect("attributes");
            attrs.retain(|a| a["Name"] != "email_verified");
            attrs.push(json!({"Name":"email_verified","Value":"true"}));
            users::check_aliases(db, &ctx, &pool, &user, Some(&id))?;
            user["UserStatus"] = json!("CONFIRMED");
            user["UserLastModifiedDate"] = json!(now());
            save(db, &ctx, "user", &id, pool_id, &user)?;
            Ok(json!({}))
        }
        "ConfirmForgotPassword" => {
            email(&pool, &user, true)?;
            let password = required(input, "Password")?;
            users::validate_password(&pool, password)?;
            consume(
                db,
                &ctx,
                &id,
                &user,
                "reset",
                required(input, "ConfirmationCode")?,
            )?;
            users::set_password(db, &ctx, &pool, &id, password, true)?;
            users::revoke(db, &id)?;
            user["UserStatus"] = json!("CONFIRMED");
            user["UserLastModifiedDate"] = json!(now());
            save(db, &ctx, "user", &id, pool_id, &user)?;
            Ok(json!({}))
        }
        _ => Err(Error::unsupported(action)),
    }
}
fn issue(
    db: &Connection,
    ctx: &Context,
    pool: &Value,
    client: &Value,
    user: &Value,
    email: &str,
    purpose: &str,
) -> Result<(), Error> {
    let id = users::id(pool, required(user, "Username")?)?;
    let mut saved = private(db, ctx, "user", &id)?;
    if saved["verification"][purpose]["issued"]
        .as_f64()
        .is_some_and(|t| now() - t < 30.0)
    {
        return Err(Error::new(
            "LimitExceededException",
            "Please wait before requesting another code",
        ));
    }
    let code = format!("{:06}", rand::thread_rng().gen_range(0..1_000_000));
    let salt = crypto::random()?;
    let key = ring::hmac::Key::new(ring::hmac::HMAC_SHA256, salt.as_bytes());
    let hash = STANDARD.encode(ring::hmac::sign(&key, code.as_bytes()).as_ref());
    send(db, ctx, pool, client, user, email, &code, purpose).map_err(delivery_error)?;
    saved["verification"][purpose] = json!({"hash":hash,"salt":salt,"destination":email,"issued":now(),"expires":now()+if purpose=="signup"{86400.0}else{3600.0},"attempts":0,"passwordVersion":saved["passwordVersion"]});
    save_private(db, ctx, "user", &id, &saved)
}
fn consume(
    db: &Connection,
    ctx: &Context,
    id: &str,
    user: &Value,
    purpose: &str,
    code: &str,
) -> Result<(), Error> {
    let mut saved = private(db, ctx, "user", id)?;
    let record = &saved["verification"][purpose];
    if !record.is_object() {
        return Err(code_error("CodeMismatchException"));
    }
    if record["expires"].as_f64().is_none_or(|v| v <= now())
        || record["destination"].as_str() != users::attribute(user, "email")
        || record["passwordVersion"] != saved["passwordVersion"]
    {
        saved["verification"]
            .as_object_mut()
            .expect("verification")
            .remove(purpose);
        save_private(db, ctx, "user", id, &saved)?;
        return Err(code_error("ExpiredCodeException"));
    }
    let salt = required(record, "salt")?;
    let hash = STANDARD
        .decode(required(record, "hash")?)
        .map_err(|_| Error::internal("Invalid stored verification proof"))?;
    let key = ring::hmac::Key::new(ring::hmac::HMAC_SHA256, salt.as_bytes());
    if ring::hmac::verify(&key, code.as_bytes(), &hash).is_err() {
        let attempts = record["attempts"].as_u64().unwrap_or(0) + 1;
        if attempts >= 5 {
            saved["verification"]
                .as_object_mut()
                .expect("verification")
                .remove(purpose);
        } else {
            saved["verification"][purpose]["attempts"] = json!(attempts);
        }
        save_private(db, ctx, "user", id, &saved)?;
        return Err(code_error("CodeMismatchException"));
    }
    saved["verification"]
        .as_object_mut()
        .expect("verification")
        .remove(purpose);
    save_private(db, ctx, "user", id, &saved)
}
pub(super) fn invitation(
    db: &Connection,
    ctx: &Context,
    pool: &Value,
    user: &Value,
    input: &Value,
    password: &str,
) -> Result<(), Error> {
    let default = json!(["SMS"]);
    let mediums = input
        .get("DesiredDeliveryMediums")
        .unwrap_or(&default)
        .as_array()
        .ok_or_else(|| invalid("DesiredDeliveryMediums must be an array"))?;
    for medium in mediums {
        match medium.as_str() {
            Some("EMAIL") if users::attribute(user, "email").is_none() => {
                return Err(invalid("Email delivery requires an email attribute"));
            }
            Some("SMS") if users::attribute(user, "phone_number").is_some() => {
                return Err(Error::unsupported("Cognito SMS invitation delivery"));
            }
            Some("SMS") if input.get("DesiredDeliveryMediums").is_some() => {
                return Err(invalid("SMS delivery requires a phone_number attribute"));
            }
            Some("EMAIL" | "SMS") => {}
            _ => return Err(invalid("Invalid invitation delivery medium")),
        }
    }
    if mediums.contains(&json!("EMAIL")) {
        send(
            db,
            ctx,
            pool,
            &Value::Null,
            user,
            users::attribute(user, "email").expect("validated email"),
            password,
            "invitation",
        )
        .map_err(delivery_error)?;
    }
    Ok(())
}

fn delivery_error(error: Error) -> Error {
    if error.status.is_server_error() || error.code == "InvalidParameterException" {
        error
    } else {
        Error::new("CodeDeliveryFailureException", error.message)
    }
}

#[allow(clippy::too_many_arguments)]
fn send(
    _db: &Connection,
    _ctx: &Context,
    _pool: &Value,
    _client: &Value,
    _user: &Value,
    _email: &str,
    _code: &str,
    _purpose: &str,
) -> Result<(), Error> {
    #[cfg(not(feature = "ses"))]
    {
        Err(Error::unsupported(
            "Cognito email delivery requires the SES module",
        ))
    }
    #[cfg(feature = "ses")]
    {
        let mut ctx = _ctx.clone();
        let config = &_pool["EmailConfiguration"];
        let source = if let Some(reference) = config["SourceArn"].as_str() {
            let fields: Vec<_> = reference.splitn(6, ':').collect();
            if fields.len() != 6
                || fields[0] != "arn"
                || fields[1] != ctx.partition()
                || fields[2] != "ses"
                || fields[3].is_empty()
                || fields[4] != ctx.account
            {
                return Err(invalid(
                    "SourceArn must identify an SES identity in this account",
                ));
            }
            ctx.region = fields[3].to_owned();
            let identity = fields[5]
                .strip_prefix("identity/")
                .ok_or_else(|| invalid("Invalid SES identity ARN"))?;
            crate::ses::dispatch(
                _db,
                &ctx,
                "GetEmailIdentity",
                &json!({"EmailIdentity":identity}),
            )?;
            config["From"].as_str().unwrap_or(identity).to_owned()
        } else {
            if config["EmailSendingAccount"] == "DEVELOPER" || config.get("From").is_some() {
                return Err(invalid("Custom email sending requires SourceArn"));
            }
            let source = "no-reply@verificationemail.com";
            crate::ses::dispatch(
                _db,
                &ctx,
                "VerifyEmailIdentity",
                &json!({"EmailAddress":source}),
            )?;
            source.to_owned()
        };
        let template = &_pool["VerificationMessageTemplate"];
        let (subject, text, html) = if _purpose == "invitation" {
            let template = &_pool["AdminCreateUserConfig"]["InviteMessageTemplate"];
            let subject = template["EmailSubject"]
                .as_str()
                .unwrap_or("Your temporary password")
                .to_owned();
            let body = template["EmailMessage"]
                .as_str()
                .unwrap_or("Your username is {username} and temporary password is {####}.");
            if !body.contains("{username}") || !body.contains("{####}") {
                return Err(invalid(
                    "Invitation templates require {username} and {####}",
                ));
            }
            let username = if _pool["UsernameAttributes"]
                .as_array()
                .is_some_and(|v| v.contains(&json!("email")))
            {
                _email
            } else {
                required(_user, "Username")?
            };
            let render = |username: &str, password: &str| {
                body.split("{username}")
                    .map(|part| part.replace("{####}", password))
                    .collect::<Vec<_>>()
                    .join(username)
            };
            (
                subject,
                render(username, _code),
                render(&escape(username), &escape(_code)),
            )
        } else if _purpose == "signup" && template["DefaultEmailOption"] == "CONFIRM_WITH_LINK" {
            let mut link = url::Url::parse(&format!(
                "{}/_aws/cognito/{}/confirmUser",
                ctx.endpoint.trim_end_matches('/'),
                required(_pool, "Id")?
            ))
            .map_err(|_| invalid("A local endpoint is required for confirmation links"))?;
            link.query_pairs_mut()
                .append_pair("client_id", required(_client, "ClientId")?)
                .append_pair("user_name", required(_user, "Username")?)
                .append_pair("confirmation_code", _code);
            let subject = template["EmailSubjectByLink"]
                .as_str()
                .unwrap_or("Confirm your email address")
                .to_owned();
            let body = template["EmailMessageByLink"]
                .as_str()
                .unwrap_or("Please {##verify your email address##}.");
            let start = body.find("{##").ok_or_else(|| {
                invalid("Confirmation template requires a {##link text##} placeholder")
            })?;
            let end = body[start + 3..]
                .find("##}")
                .map(|n| start + 3 + n)
                .ok_or_else(|| invalid("Invalid confirmation link placeholder"))?;
            let label = &body[start + 3..end];
            if label.is_empty() {
                return Err(invalid("Confirmation link text is required"));
            }
            let html = format!(
                "{}<a href=\"{}\">{}</a>{}",
                &body[..start],
                link.as_str().replace('&', "&amp;").replace('\"', "&quot;"),
                label,
                &body[end + 3..]
            );
            (subject, format!("Confirm your email address: {link}"), html)
        } else {
            let subject = template["EmailSubject"]
                .as_str()
                .or_else(|| _pool["EmailVerificationSubject"].as_str())
                .unwrap_or("Your verification code")
                .to_owned();
            let body = template["EmailMessage"]
                .as_str()
                .or_else(|| _pool["EmailVerificationMessage"].as_str())
                .unwrap_or("Your verification code is {####}.");
            if !body.contains("{####}") {
                return Err(invalid("Verification email template must include {####}"));
            }
            let body = body.replace("{####}", _code);
            (subject, body.clone(), body)
        };
        let mut input = json!({"Source":source,"Destination":{"ToAddresses":[_email]},"Message":{"Subject":{"Data":subject},"Body":{"Text":{"Data":text},"Html":{"Data":html}}}});
        if let Some(value) = config.get("ReplyToEmailAddress") {
            input["ReplyToAddresses"] = json!([value]);
        }
        if let Some(value) = config.get("ConfigurationSet") {
            input["ConfigurationSetName"] = value.clone();
        }
        crate::ses::dispatch(_db, &ctx, "SendEmail", &input)?;
        Ok(())
    }
}

/// A confirmation link proves possession of its code without exposing an app client secret.
pub(super) fn link_request(
    store: &Store,
    pool_id: &str,
    uri: &axum::http::Uri,
    endpoint: &str,
) -> Result<(Context, Value), Error> {
    let query: std::collections::BTreeMap<_, _> =
        url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
            .into_owned()
            .collect();
    let get = |key: &str| {
        query
            .get(key)
            .filter(|v| !v.is_empty())
            .ok_or_else(|| invalid("Invalid confirmation link"))
    };
    let caller = Context {
        account: String::new(),
        region: String::new(),
        endpoint: endpoint.into(),
        identity: None,
        access_key: String::new(),
    };
    let db = store.lock()?;
    let (ctx, client) = public_resource(&db, &caller, "client", get("client_id")?)?;
    if client["UserPoolId"] != pool_id {
        return Err(invalid("Confirmation link belongs to another pool"));
    }
    let username = get("user_name")?;
    let mut input = json!({"ClientId":client["ClientId"],"Username":username,"ConfirmationCode":get("confirmation_code")?});
    if let Some(secret) = client["ClientSecret"].as_str() {
        let key = ring::hmac::Key::new(ring::hmac::HMAC_SHA256, secret.as_bytes());
        input["SecretHash"] = json!(
            STANDARD.encode(
                ring::hmac::sign(
                    &key,
                    format!("{username}{}", required(&client, "ClientId")?).as_bytes()
                )
                .as_ref()
            )
        );
    }
    Ok((ctx, input))
}

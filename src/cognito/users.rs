use super::*;

pub(super) fn handles(action: &str) -> bool {
    matches!(
        action,
        "AdminCreateUser"
            | "AdminGetUser"
            | "AdminSetUserPassword"
            | "AdminEnableUser"
            | "AdminDisableUser"
            | "AdminDeleteUser"
            | "AdminUpdateUserAttributes"
            | "AdminDeleteUserAttributes"
            | "ListUsers"
            | "AdminUserGlobalSignOut"
    )
}
pub(super) fn control(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
    discovered: bool,
) -> Result<Value, Error> {
    let pool_id = required(input, "UserPoolId")?;
    let mut pool = load(db, ctx, "pool", pool_id)?;
    match action {
        "AdminCreateUser" => {
            if input.get("MessageAction").is_some()
                && !matches!(input["MessageAction"].as_str(), Some("SUPPRESS" | "RESEND"))
            {
                return Err(invalid("Invalid invitation message action"));
            }
            if input["ForceAliasCreation"] == true {
                return Err(Error::unsupported("Forcing Cognito alias migration"));
            }
            let generated = format!(
                "Aa1!{}{}{}{}",
                uuid::Uuid::new_v4().simple(),
                uuid::Uuid::new_v4().simple(),
                uuid::Uuid::new_v4().simple(),
                uuid::Uuid::new_v4().simple()
            );
            let password = input["TemporaryPassword"]
                .as_str()
                .unwrap_or(&generated[..100]);
            let user = if input["MessageAction"] == "RESEND" {
                let (id, mut user) = find(db, ctx, &pool, required(input, "Username")?)?;
                if user["UserStatus"] != "FORCE_CHANGE_PASSWORD" {
                    return Err(Error::new(
                        "UnsupportedUserStateException",
                        "Only users awaiting a new password can be reinvited",
                    ));
                }
                set_password(db, ctx, &pool, &id, password, false)?;
                revoke(db, &id)?;
                user["UserLastModifiedDate"] = json!(now());
                save(db, ctx, "user", &id, pool_id, &user)?;
                user
            } else {
                create(db, ctx, &mut pool, input, password, "FORCE_CHANGE_PASSWORD")?
            };
            if input["MessageAction"] != "SUPPRESS" {
                verification::invitation(db, ctx, &pool, &user, input, password, discovered)?;
            }
            Ok(json!({"User":user}))
        }
        "ListUsers" => {
            let mut users = list(db, ctx, "user", Some(pool_id))?;
            if input.get("Filter").is_some() {
                return Err(Error::unsupported("Cognito user list filters"));
            }
            if let Some(attributes) = input.get("AttributesToGet") {
                let names = attributes
                    .as_array()
                    .ok_or_else(|| invalid("AttributesToGet must be an array"))?;
                for user in &mut users {
                    user["Attributes"]
                        .as_array_mut()
                        .expect("attributes")
                        .retain(|a| names.contains(&a["Name"]));
                }
            }
            let mut response = page(
                users,
                &json!({"MaxResults":input.get("Limit").cloned().unwrap_or(json!(60)),"NextToken":input["PaginationToken"]}),
                "Users",
            )?;
            if let Some(token) = response.as_object_mut().expect("page").remove("NextToken") {
                response["PaginationToken"] = token;
            }
            Ok(response)
        }
        _ => {
            let (id, mut user) = find(db, ctx, &pool, required(input, "Username")?)?;
            match action {
                "AdminGetUser" => {
                    let attributes = user
                        .as_object_mut()
                        .expect("user")
                        .remove("Attributes")
                        .expect("attributes");
                    user["UserAttributes"] = attributes;
                    return Ok(user);
                }
                "AdminSetUserPassword" => {
                    let permanent = input["Permanent"].as_bool().unwrap_or(false);
                    set_password(db, ctx, &pool, &id, required(input, "Password")?, permanent)?;
                    user["UserStatus"] = json!(if permanent {
                        "CONFIRMED"
                    } else {
                        "FORCE_CHANGE_PASSWORD"
                    });
                }
                "AdminEnableUser" => user["Enabled"] = json!(true),
                "AdminDisableUser" => {
                    user["Enabled"] = json!(false);
                    revoke(db, &id)?;
                }
                "AdminUserGlobalSignOut" => {
                    revoke(db, &id)?;
                    return Ok(json!({}));
                }
                "AdminDeleteUser" => {
                    revoke(db, &id)?;
                    db.execute("DELETE FROM cognito_group_users WHERE user_id=?1", [&id])?;
                    db.execute("DELETE FROM cognito_resources WHERE account=?1 AND region=?2 AND kind='user' AND id=?3",params![ctx.account,ctx.region,id])?;
                    count(db, ctx, &mut pool)?;
                    return Ok(json!({}));
                }
                "AdminUpdateUserAttributes" => {
                    let updates =
                        validate_attributes(&pool, &input["UserAttributes"], Some(&user))?;
                    for attr in updates.as_array().expect("updates") {
                        let attrs = user["Attributes"].as_array_mut().expect("attributes");
                        attrs.retain(|a| a["Name"] != attr["Name"]);
                        attrs.push(attr.clone());
                    }
                    check_aliases(db, ctx, &pool, &user, Some(&id))?;
                }
                "AdminDeleteUserAttributes" => {
                    let names = input["UserAttributeNames"]
                        .as_array()
                        .ok_or_else(|| invalid("UserAttributeNames must be an array"))?;
                    for name in names {
                        let attr = pool["SchemaAttributes"]
                            .as_array()
                            .expect("schema")
                            .iter()
                            .find(|a| a["Name"] == *name)
                            .ok_or_else(|| invalid("Unknown attribute"))?;
                        if attr["Required"] == true || attr["Mutable"] == false {
                            return Err(invalid("Cannot delete a required or immutable attribute"));
                        }
                    }
                    user["Attributes"]
                        .as_array_mut()
                        .expect("attributes")
                        .retain(|a| !names.contains(&a["Name"]));
                }
                _ => return Err(Error::unsupported(action)),
            }
            user["UserLastModifiedDate"] = json!(now());
            save(db, ctx, "user", &id, pool_id, &user)?;
            Ok(json!({}))
        }
    }
}
pub(super) fn create(
    db: &Connection,
    ctx: &Context,
    pool: &mut Value,
    input: &Value,
    password: &str,
    status: &str,
) -> Result<Value, Error> {
    let pool_id = required(pool, "Id")?.to_owned();
    if input["ForceAliasCreation"] == true {
        return Err(Error::unsupported("Forcing Cognito alias migration"));
    }
    let username = required(input, "Username")?;
    if username.chars().count() > 128
        || username
            .chars()
            .any(|c| c.is_whitespace() || c.is_control())
    {
        return Err(invalid("Invalid username"));
    }
    match find(db, ctx, pool, username) {
        Ok(_) => return Err(Error::new("UsernameExistsException", "User already exists")),
        Err(error) if error.code == "UserNotFoundException" => {}
        Err(error) => return Err(error),
    }
    let sub = uuid::Uuid::new_v4().to_string();
    let mut attributes = input.get("UserAttributes").cloned().unwrap_or(json!([]));
    if let Some(username_attributes) = pool["UsernameAttributes"].as_array() {
        let field = if username.contains('@') && username_attributes.contains(&json!("email")) {
            "email"
        } else if username.starts_with('+') && username_attributes.contains(&json!("phone_number"))
        {
            "phone_number"
        } else {
            return Err(invalid(
                "Username must be an enabled email address or phone number",
            ));
        };
        let attrs = attributes
            .as_array_mut()
            .ok_or_else(|| invalid("UserAttributes must be an array"))?;
        if let Some(value) = attrs.iter_mut().find(|a| a["Name"] == field) {
            value["Value"] = json!(username);
        } else {
            attrs.push(json!({"Name":field,"Value":username}));
        }
    }
    let mut attributes = validate_attributes(pool, &attributes, None)?;
    attributes
        .as_array_mut()
        .expect("attributes")
        .push(json!({"Name":"sub","Value":sub}));
    let username = if pool["UsernameAttributes"]
        .as_array()
        .is_some_and(|v| !v.is_empty())
    {
        sub.as_str()
    } else {
        username
    };
    let user = json!({"Username":username,"Attributes":attributes,"Enabled":true,"UserStatus":status,"UserCreateDate":now(),"UserLastModifiedDate":now()});
    check_aliases(db, ctx, pool, &user, None)?;
    validate_password(pool, password)?;
    let id = id(pool, username)?;
    save(db, ctx, "user", &id, &pool_id, &user)?;
    set_password(db, ctx, pool, &id, password, status == "UNCONFIRMED")?;
    count(db, ctx, pool)?;
    Ok(user)
}
pub(super) fn id(pool: &Value, username: &str) -> Result<String, Error> {
    Ok(format!(
        "{}/{}",
        required(pool, "Id")?,
        normalized(pool, username)
    ))
}
fn normalized(pool: &Value, value: &str) -> String {
    if pool["UsernameConfiguration"]["CaseSensitive"] == false {
        value.to_lowercase()
    } else {
        value.to_owned()
    }
}
pub(super) fn attribute<'a>(user: &'a Value, name: &str) -> Option<&'a str> {
    user["Attributes"]
        .as_array()?
        .iter()
        .find(|a| a["Name"] == name)?["Value"]
        .as_str()
}
pub(super) fn find(
    db: &Connection,
    ctx: &Context,
    pool: &Value,
    username: &str,
) -> Result<(String, Value), Error> {
    let requested = normalized(pool, username);
    for user in list(db, ctx, "user", Some(required(pool, "Id")?))? {
        let user_name = required(&user, "Username")?;
        let alias = ["email", "phone_number", "preferred_username"]
            .into_iter()
            .any(|name| {
                let username_attribute = pool["UsernameAttributes"]
                    .as_array()
                    .is_some_and(|v| v.contains(&json!(name)));
                let alias_attribute = pool["AliasAttributes"]
                    .as_array()
                    .is_some_and(|v| v.contains(&json!(name)))
                    && (name == "preferred_username"
                        || attribute(&user, &format!("{name}_verified")) == Some("true"));
                (username_attribute || alias_attribute)
                    && attribute(&user, name).is_some_and(|v| normalized(pool, v) == requested)
            });
        if normalized(pool, user_name) == requested || alias {
            return Ok((id(pool, user_name)?, user));
        }
    }
    Err(Error::new("UserNotFoundException", "User does not exist"))
}
pub(super) fn validate_password(pool: &Value, password: &str) -> Result<(), Error> {
    let policy = &pool["Policies"]["PasswordPolicy"];
    if password.chars().count() < policy["MinimumLength"].as_u64().unwrap_or(8) as usize
        || password.chars().count() > 256
        || password.chars().any(char::is_whitespace)
        || [
            (
                "RequireUppercase",
                password.chars().any(|c| c.is_ascii_uppercase()),
            ),
            (
                "RequireLowercase",
                password.chars().any(|c| c.is_ascii_lowercase()),
            ),
            (
                "RequireNumbers",
                password.chars().any(|c| c.is_ascii_digit()),
            ),
            (
                "RequireSymbols",
                password.chars().any(|c| c.is_ascii_punctuation()),
            ),
        ]
        .iter()
        .any(|(key, present)| policy[*key] == true && !present)
    {
        return Err(Error::new(
            "InvalidPasswordException",
            "Password does not satisfy the user pool policy",
        ));
    }
    Ok(())
}
pub(super) fn set_password(
    db: &Connection,
    ctx: &Context,
    pool: &Value,
    id: &str,
    password: &str,
    permanent: bool,
) -> Result<(), Error> {
    validate_password(pool, password)?;
    let mut internal = private(db, ctx, "user", id)?;
    internal["password"] = crypto::password(password)?;
    internal["passwordVersion"] = json!(uuid::Uuid::new_v4().to_string());
    internal["temporary"] = json!(!permanent);
    let days = pool["Policies"]["PasswordPolicy"]["TemporaryPasswordValidityDays"]
        .as_i64()
        .filter(|d| *d > 0)
        .unwrap_or(7);
    internal["passwordExpires"] = if permanent {
        Value::Null
    } else {
        json!(now() + days as f64 * 86400.0)
    };
    save_private(db, ctx, "user", id, &internal)
}
pub(super) fn validate_attributes(
    pool: &Value,
    input: &Value,
    old: Option<&Value>,
) -> Result<Value, Error> {
    let values = input
        .as_array()
        .ok_or_else(|| invalid("UserAttributes must be an array"))?;
    let mut seen = std::collections::BTreeSet::new();
    for item in values {
        let name = required(item, "Name")?;
        let value = item["Value"]
            .as_str()
            .ok_or_else(|| invalid("Attribute values must be strings"))?;
        let schema = pool["SchemaAttributes"]
            .as_array()
            .expect("schema")
            .iter()
            .find(|a| a["Name"] == name)
            .ok_or_else(|| invalid("Unknown user attribute"))?;
        if !seen.insert(name)
            || name == "sub"
            || old.is_some_and(|u| schema["Mutable"] == false && attribute(u, name).is_some())
        {
            return Err(invalid("Duplicate or immutable attribute"));
        }
        match required(schema, "AttributeDataType")? {
            "String" => {
                let length = value.chars().count();
                let min = schema["StringAttributeConstraints"]["MinLength"]
                    .as_str()
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(0);
                let max = schema["StringAttributeConstraints"]["MaxLength"]
                    .as_str()
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(2048);
                if length < min || length > max {
                    return Err(invalid("Attribute length is outside its schema bounds"));
                }
            }
            "Number" => {
                let number: bigdecimal::BigDecimal = value
                    .parse()
                    .map_err(|_| invalid("Invalid numeric attribute"))?;
                for (field, minimum) in [("MinValue", true), ("MaxValue", false)] {
                    if let Some(bound) = schema["NumberAttributeConstraints"][field].as_str() {
                        let bound: bigdecimal::BigDecimal = bound
                            .parse()
                            .map_err(|_| Error::internal("Invalid saved attribute bound"))?;
                        if minimum && number < bound || !minimum && number > bound {
                            return Err(invalid("Numeric attribute is outside its schema bounds"));
                        }
                    }
                }
            }
            "Boolean" if !matches!(value, "true" | "false") => {
                return Err(invalid("Invalid boolean attribute"));
            }
            "DateTime" if chrono::DateTime::parse_from_rfc3339(value).is_err() => {
                return Err(invalid("Invalid datetime attribute"));
            }
            _ => {}
        }
    }
    Ok(input.clone())
}
pub(super) fn check_aliases(
    db: &Connection,
    ctx: &Context,
    pool: &Value,
    user: &Value,
    skip: Option<&str>,
) -> Result<(), Error> {
    for other in list(db, ctx, "user", Some(required(pool, "Id")?))? {
        if skip.is_some_and(|id_| {
            id(pool, required(&other, "Username").unwrap_or_default()).is_ok_and(|id| id == id_)
        }) {
            continue;
        }
        for name in ["email", "phone_number", "preferred_username"] {
            let enabled = pool["UsernameAttributes"]
                .as_array()
                .is_some_and(|v| v.contains(&json!(name)))
                || pool["AliasAttributes"]
                    .as_array()
                    .is_some_and(|v| v.contains(&json!(name)))
                    && (name == "preferred_username"
                        || attribute(user, &format!("{name}_verified")) == Some("true")
                            && attribute(&other, &format!("{name}_verified")) == Some("true"));
            if enabled
                && attribute(user, name)
                    .zip(attribute(&other, name))
                    .is_some_and(|(a, b)| normalized(pool, a) == normalized(pool, b))
            {
                return Err(Error::new(
                    "AliasExistsException",
                    "An account with that alias already exists",
                ));
            }
        }
    }
    Ok(())
}
pub(super) fn revoke(db: &Connection, user: &str) -> Result<(), Error> {
    db.execute("DELETE FROM cognito_sessions WHERE user_id=?1", [user])?;
    Ok(())
}
fn count(db: &Connection, ctx: &Context, pool: &mut Value) -> Result<(), Error> {
    let id = required(pool, "Id")?.to_owned();
    pool["EstimatedNumberOfUsers"] = json!(list(db, ctx, "user", Some(&id))?.len());
    save(db, ctx, "pool", &id, &id, pool)
}

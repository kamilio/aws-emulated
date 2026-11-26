use super::*;

pub(super) fn control(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    match action {
        "CreateUserPool" => {
            let id = format!(
                "{}_{}",
                ctx.region,
                &uuid::Uuid::new_v4().simple().to_string()[..9]
            );
            let mut pool = configuration(input)?;
            pool["Id"] = json!(id);
            pool["Arn"] = json!(format!(
                "arn:{}:cognito-idp:{}:{}:userpool/{id}",
                ctx.partition(),
                ctx.region,
                ctx.account
            ));
            pool["CreationDate"] = json!(now());
            pool["SchemaAttributes"] = json!(schema(input, false)?);
            pool["UsernameConfiguration"] = input
                .get("UsernameConfiguration")
                .cloned()
                .unwrap_or(json!({"CaseSensitive":true}));
            copy(input, &mut pool, &["AliasAttributes", "UsernameAttributes"]);
            if pool.get("AliasAttributes").is_some() && pool.get("UsernameAttributes").is_some() {
                return Err(invalid("Specify aliases or username attributes, not both"));
            }
            pool["UserPoolTags"] = input.get("UserPoolTags").cloned().unwrap_or(json!({}));
            tags(&pool["UserPoolTags"])?;
            save(db, ctx, "pool", &id, &id, &pool)?;
            db.execute(
                "INSERT INTO cognito_issuers(issuer,pool_id,jwks) VALUES (?1,?2,?3)",
                params![
                    crate::cognito_catalog::issuer(&ctx.region, &id),
                    id,
                    json!({"keys":[]}).to_string()
                ],
            )?;
            Ok(json!({"UserPool":pool}))
        }
        "DescribeUserPool" => {
            Ok(json!({"UserPool":load(db,ctx,"pool",required(input,"UserPoolId")?)?}))
        }
        "UpdateUserPool" => {
            let id = required(input, "UserPoolId")?;
            let old = load(db, ctx, "pool", id)?;
            let mut params = input.clone();
            if params.get("PoolName").is_none() {
                params["PoolName"] = old["Name"].clone();
            }
            let mut pool = configuration(&params)?;
            copy(
                &old,
                &mut pool,
                &[
                    "Id",
                    "Arn",
                    "CreationDate",
                    "EstimatedNumberOfUsers",
                    "SchemaAttributes",
                    "UsernameConfiguration",
                    "AliasAttributes",
                    "UsernameAttributes",
                    "UserPoolTags",
                    "Domain",
                ],
            );
            if let Some(value) = input.get("UserPoolTags") {
                tags(value)?;
                pool["UserPoolTags"] = value.clone();
            }
            save(db, ctx, "pool", id, id, &pool)?;
            Ok(json!({}))
        }
        "DeleteUserPool" => {
            let id = required(input, "UserPoolId")?;
            let pool = load(db, ctx, "pool", id)?;
            if pool["DeletionProtection"] == "ACTIVE" {
                return Err(invalid(
                    "Disable deletion protection before deleting the user pool",
                ));
            }
            if !list(db, ctx, "domain", Some(id))?.is_empty() {
                return Err(invalid(
                    "Delete the user pool domain before deleting its pool",
                ));
            }
            db.execute("DELETE FROM cognito_sessions WHERE pool_id=?1", [id])?;
            db.execute("DELETE FROM cognito_group_users WHERE pool_id=?1", [id])?;
            db.execute(
                "UPDATE cognito_issuers SET jwks=?1 WHERE pool_id=?2",
                params![json!({"keys":[]}).to_string(), id],
            )?;
            db.execute(
                "DELETE FROM cognito_resources WHERE account=?1 AND region=?2 AND pool_id=?3",
                params![ctx.account, ctx.region, id],
            )?;
            Ok(json!({}))
        }
        "ListUserPools" => {
            let rows = list(db, ctx, "pool", None)?
                .into_iter()
                .map(|pool| {
                    let mut value = json!({});
                    copy(
                        &pool,
                        &mut value,
                        &[
                            "Id",
                            "Name",
                            "CreationDate",
                            "LastModifiedDate",
                            "LambdaConfig",
                        ],
                    );
                    value
                })
                .collect();
            page(rows, input, "UserPools")
        }
        "AddCustomAttributes" => {
            let id = required(input, "UserPoolId")?;
            let mut pool = load(db, ctx, "pool", id)?;
            let additions = schema(&json!({"Schema":input["CustomAttributes"]}), true)?;
            let current = pool["SchemaAttributes"].as_array_mut().expect("schema");
            for attribute in &additions {
                if current.iter().any(|a| a["Name"] == attribute["Name"]) {
                    return Err(invalid("A schema attribute with that name already exists"));
                }
            }
            if current
                .iter()
                .filter(|a| a["Name"].as_str().is_some_and(|n| n.starts_with("custom:")))
                .count()
                + additions.len()
                > 50
            {
                return Err(invalid("At most 50 custom attributes are allowed"));
            }
            current.extend(additions);
            pool["LastModifiedDate"] = json!(now());
            save(db, ctx, "pool", id, id, &pool)?;
            Ok(json!({}))
        }
        "GetUserPoolMfaConfig" | "SetUserPoolMfaConfig" => {
            let id = required(input, "UserPoolId")?;
            load(db, ctx, "pool", id)?;
            if action == "SetUserPoolMfaConfig" {
                validate_mfa(input)?;
                let mut configuration = json!({"MfaConfiguration":"OFF"});
                copy(
                    input,
                    &mut configuration,
                    &["SoftwareTokenMfaConfiguration"],
                );
                save(db, ctx, "mfa", id, id, &configuration)?;
                return Ok(configuration);
            }
            Ok(list(db, ctx, "mfa", Some(id))?
                .into_iter()
                .next()
                .unwrap_or(json!({"MfaConfiguration":"OFF"})))
        }
        "TagResource" | "UntagResource" | "ListTagsForResource" => {
            let arn = required(input, "ResourceArn")?;
            let mut pool = list(db, ctx, "pool", None)?
                .into_iter()
                .find(|p| p["Arn"] == arn)
                .ok_or_else(|| {
                    Error::new("ResourceNotFoundException", "User pool does not exist")
                })?;
            if action == "ListTagsForResource" {
                return Ok(json!({"Tags":pool["UserPoolTags"]}));
            }
            if action == "TagResource" {
                tags(&input["Tags"])?;
                pool["UserPoolTags"]
                    .as_object_mut()
                    .expect("pool tags")
                    .extend(input["Tags"].as_object().expect("validated tags").clone());
                tags(&pool["UserPoolTags"])?;
            } else {
                let keys = input["TagKeys"]
                    .as_array()
                    .ok_or_else(|| invalid("TagKeys must be an array"))?;
                for key in keys {
                    pool["UserPoolTags"]
                        .as_object_mut()
                        .expect("tags")
                        .remove(key.as_str().ok_or_else(|| invalid("Invalid tag key"))?);
                }
            }
            save(
                db,
                ctx,
                "pool",
                required(&pool, "Id")?,
                required(&pool, "Id")?,
                &pool,
            )?;
            Ok(json!({}))
        }
        _ => Err(Error::unsupported(action)),
    }
}
fn validate_mfa(input: &Value) -> Result<(), Error> {
    if input["MfaConfiguration"]
        .as_str()
        .is_some_and(|v| v != "OFF")
        || input["SoftwareTokenMfaConfiguration"]["Enabled"] == true
        || input.get("SmsMfaConfiguration").is_some()
        || input.get("EmailMfaConfiguration").is_some()
        || input.get("WebAuthnConfiguration").is_some()
    {
        return Err(Error::unsupported("Cognito MFA and WebAuthn"));
    }
    Ok(())
}
fn configuration(input: &Value) -> Result<Value, Error> {
    let name = required(input, "PoolName")?;
    if name.chars().count() > 128
        || name
            .chars()
            .any(|c| !(c.is_alphanumeric() || c.is_whitespace() || "_+=,.@-".contains(c)))
    {
        return Err(invalid("Invalid pool name"));
    }
    validate_mfa(input)?;
    for key in [
        "LambdaConfig",
        "SmsConfiguration",
        "DeviceConfiguration",
        "UserPoolAddOns",
        "DcrConfiguration",
        "KeyConfiguration",
        "IssuerConfiguration",
        "AcrConfiguration",
    ] {
        if input
            .get(key)
            .is_some_and(|v| v.as_object().is_none_or(|o| !o.is_empty()))
        {
            return Err(Error::unsupported(key));
        }
    }
    if input["DeletionProtection"]
        .as_str()
        .is_some_and(|v| !matches!(v, "ACTIVE" | "INACTIVE"))
    {
        return Err(invalid("Invalid deletion protection"));
    }
    let mut pool = json!({"Name":name,"Status":"Enabled","LastModifiedDate":now(),"EstimatedNumberOfUsers":0,"MfaConfiguration":"OFF","DeletionProtection":"INACTIVE","LambdaConfig":{},"UserPoolTier":"ESSENTIALS","Policies":{"PasswordPolicy":{"MinimumLength":8,"RequireUppercase":true,"RequireLowercase":true,"RequireNumbers":true,"RequireSymbols":true,"TemporaryPasswordValidityDays":7}},"AdminCreateUserConfig":{"AllowAdminCreateUserOnly":false},"EmailConfiguration":{"EmailSendingAccount":"COGNITO_DEFAULT"},"VerificationMessageTemplate":{"DefaultEmailOption":"CONFIRM_WITH_CODE"}});
    copy(
        input,
        &mut pool,
        &[
            "DeletionProtection",
            "AutoVerifiedAttributes",
            "SmsVerificationMessage",
            "EmailVerificationMessage",
            "EmailVerificationSubject",
            "VerificationMessageTemplate",
            "SmsAuthenticationMessage",
            "UserAttributeUpdateSettings",
            "EmailConfiguration",
            "AdminCreateUserConfig",
            "AccountRecoverySetting",
            "UserPoolTier",
        ],
    );
    if let Some(policy) = input.get("Policies") {
        if policy.get("SignInPolicy").is_some() {
            return Err(Error::unsupported("Cognito choice-based authentication"));
        }
        let password = policy["PasswordPolicy"]
            .as_object()
            .ok_or_else(|| invalid("PasswordPolicy is required"))?;
        pool["Policies"]["PasswordPolicy"]
            .as_object_mut()
            .expect("policy")
            .extend(password.clone());
    }
    let policy = &pool["Policies"]["PasswordPolicy"];
    if policy["MinimumLength"]
        .as_u64()
        .is_none_or(|v| !(6..=99).contains(&v))
        || policy["TemporaryPasswordValidityDays"]
            .as_u64()
            .is_none_or(|v| v > 365)
    {
        return Err(invalid("Invalid password policy limits"));
    }
    for field in [
        "RequireUppercase",
        "RequireLowercase",
        "RequireNumbers",
        "RequireSymbols",
    ] {
        if !policy[field].is_boolean() {
            return Err(invalid("Password policy flags must be booleans"));
        }
    }
    if policy["PasswordHistorySize"]
        .as_u64()
        .is_some_and(|v| v > 0)
    {
        return Err(Error::unsupported("Cognito password history"));
    }
    Ok(pool)
}
fn schema(input: &Value, custom_only: bool) -> Result<Vec<Value>, Error> {
    let names = [
        "sub",
        "name",
        "given_name",
        "family_name",
        "middle_name",
        "nickname",
        "preferred_username",
        "profile",
        "picture",
        "website",
        "email",
        "email_verified",
        "gender",
        "birthdate",
        "zoneinfo",
        "locale",
        "phone_number",
        "phone_number_verified",
        "address",
        "updated_at",
    ];
    let mut attributes = names.iter().map(|name| {
        let kind = if name.ends_with("_verified") {"Boolean"} else if *name == "updated_at" {"Number"} else {"String"};
        let mut attribute = json!({"Name":name,"AttributeDataType":kind,"DeveloperOnlyAttribute":false,"Mutable":*name != "sub","Required":*name == "sub"});
        if kind == "String" { attribute["StringAttributeConstraints"] = json!({"MinLength":if *name == "sub" {"1"} else if *name == "birthdate" {"10"} else {"0"},"MaxLength":if *name == "birthdate" {"10"} else {"2048"}}); }
        if *name == "updated_at" { attribute["NumberAttributeConstraints"] = json!({"MinValue":"0"}); }
        attribute
    }).collect::<Vec<_>>();
    if custom_only {
        attributes.clear();
    }
    let Some(supplied) = input.get("Schema") else {
        return Ok(attributes);
    };
    let supplied = supplied
        .as_array()
        .ok_or_else(|| invalid("Schema must be an array"))?;
    if supplied.len() > 50 {
        return Err(invalid("At most 50 schema entries are allowed"));
    }
    let mut seen = std::collections::BTreeSet::new();
    for attr in supplied {
        let supplied_name = required(attr, "Name")?;
        if supplied_name.starts_with("dev:") {
            return Err(Error::unsupported("Developer-only attributes"));
        }
        let name = supplied_name
            .strip_prefix("custom:")
            .unwrap_or(supplied_name);
        if name.is_empty() || name.chars().count() > 20 || name.chars().any(char::is_whitespace) {
            return Err(invalid("Invalid or duplicate schema name"));
        }
        let kind = required(attr, "AttributeDataType")?;
        if !matches!(kind, "String" | "Number" | "Boolean" | "DateTime") {
            return Err(invalid("Invalid attribute type"));
        }
        let standard = !custom_only && supplied_name == name && names.contains(&name);
        let normalized_name = if standard {
            name.to_owned()
        } else {
            format!("custom:{name}")
        };
        if !seen.insert(normalized_name.clone()) {
            return Err(invalid("Duplicate schema name"));
        }
        for field in ["Mutable", "Required", "DeveloperOnlyAttribute"] {
            if attr.get(field).is_some_and(|v| !v.is_boolean()) {
                return Err(invalid("Schema flags must be booleans"));
            }
        }
        if standard {
            let original = attributes
                .iter()
                .find(|a| a["Name"] == name)
                .expect("standard attribute");
            if original["AttributeDataType"] != kind
                || name == "sub" && (attr["Mutable"] == true || attr["Required"] == false)
            {
                return Err(invalid("Invalid change to a standard attribute"));
            }
        }
        for (field, expected, min_key, max_key) in [
            (
                "StringAttributeConstraints",
                "String",
                "MinLength",
                "MaxLength",
            ),
            (
                "NumberAttributeConstraints",
                "Number",
                "MinValue",
                "MaxValue",
            ),
        ] {
            if let Some(constraints) = attr.get(field) {
                if kind != expected || !constraints.is_object() {
                    return Err(invalid("Constraints do not match the attribute type"));
                }
                let bound = |key: &str| -> Result<Option<bigdecimal::BigDecimal>, Error> {
                    constraints
                        .get(key)
                        .map(|v| {
                            v.as_str()
                                .ok_or_else(|| invalid("Attribute constraints must be strings"))?
                                .parse()
                                .map_err(|_| invalid("Invalid attribute constraint"))
                        })
                        .transpose()
                };
                let min = bound(min_key)?;
                let max = bound(max_key)?;
                if min
                    .as_ref()
                    .zip(max.as_ref())
                    .is_some_and(|(min, max)| min > max)
                {
                    return Err(invalid("Attribute constraint minimum exceeds maximum"));
                }
                if expected == "String" {
                    for key in [min_key, max_key] {
                        if constraints.get(key).is_some_and(|v| {
                            v.as_str()
                                .and_then(|v| v.parse::<u64>().ok())
                                .is_none_or(|v| v > 2048)
                        }) {
                            return Err(invalid(
                                "String constraints must be integers from 0 to 2048",
                            ));
                        }
                    }
                }
            }
        }
        if !standard && attr["Required"] == true {
            return Err(invalid("Custom attributes cannot be required"));
        }
        if attr["DeveloperOnlyAttribute"] == true {
            return Err(Error::unsupported("Developer-only attributes"));
        }
        let mut normalized = json!({"Name":normalized_name,"AttributeDataType":kind,"Mutable":true,"Required":false,"DeveloperOnlyAttribute":false});
        copy(
            attr,
            &mut normalized,
            &[
                "Mutable",
                "Required",
                "StringAttributeConstraints",
                "NumberAttributeConstraints",
            ],
        );
        if let Some(index) = attributes
            .iter()
            .position(|a| a["Name"] == normalized["Name"])
        {
            attributes[index] = normalized;
        } else {
            attributes.push(normalized);
        }
    }
    Ok(attributes)
}

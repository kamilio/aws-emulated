use super::*;

pub(super) fn handles(action: &str) -> bool {
    matches!(
        action,
        "CreateUserPoolClient"
            | "DescribeUserPoolClient"
            | "UpdateUserPoolClient"
            | "DeleteUserPoolClient"
            | "ListUserPoolClients"
    )
}
pub(super) fn control(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if matches!(action, "CreateUserPoolClient" | "UpdateUserPoolClient")
        && let Some(value) = input.get("AuthSessionValidity")
    {
        let minutes = value
            .as_i64()
            .ok_or_else(|| invalid("AuthSessionValidity must be an integer"))?;
        if !(3..=15).contains(&minutes) {
            let constraint = if minutes < 3 {
                "Member must have value greater than or equal to 3"
            } else {
                "Member must have value less than or equal to 15"
            };
            return Err(invalid(format!(
                "1 validation error detected: Value '{minutes}' at 'authSessionValidity' failed to satisfy constraint: {constraint}"
            )));
        }
    }
    let pool_id = required(input, "UserPoolId")?;
    let pool = load(db, ctx, "pool", pool_id)?;
    match action {
        "CreateUserPoolClient" => {
            let id = uuid::Uuid::new_v4().simple().to_string()[..26].to_owned();
            let mut client = configuration(input, &pool)?;
            client["ClientId"] = json!(id);
            client["UserPoolId"] = json!(pool_id);
            client["CreationDate"] = json!(now());
            if input.get("ClientSecret").is_some() {
                return Err(Error::unsupported("Caller-supplied client secrets"));
            }
            if input["GenerateSecret"] == true {
                client["ClientSecret"] = json!(format!(
                    "{}{}",
                    uuid::Uuid::new_v4().simple(),
                    uuid::Uuid::new_v4().simple()
                ));
            }
            oauth::validate_client(db, ctx, pool_id, &client)?;
            save(db, ctx, "client", &id, pool_id, &client)?;
            Ok(json!({"UserPoolClient":client}))
        }
        "ListUserPoolClients" => {
            let rows = list(db,ctx,"client",Some(pool_id))?.into_iter().map(|c| json!({"ClientId":c["ClientId"],"UserPoolId":c["UserPoolId"],"ClientName":c["ClientName"]})).collect();
            page(rows, input, "UserPoolClients")
        }
        _ => {
            let id = required(input, "ClientId")?;
            let old = load(db, ctx, "client", id)?;
            if old["UserPoolId"] != pool_id {
                return Err(Error::new(
                    "ResourceNotFoundException",
                    "User pool client does not exist",
                ));
            }
            match action {
                "DescribeUserPoolClient" => Ok(json!({"UserPoolClient":old})),
                "DeleteUserPoolClient" => {
                    db.execute("DELETE FROM cognito_sessions WHERE client_id=?1", [id])?;
                    db.execute("DELETE FROM cognito_resources WHERE account=?1 AND region=?2 AND kind='client' AND id=?3",params![ctx.account,ctx.region,id])?;
                    Ok(json!({}))
                }
                _ => {
                    let mut params = input.clone();
                    if params.get("ClientName").is_none() {
                        params["ClientName"] = old["ClientName"].clone();
                    }
                    let mut client = configuration(&params, &pool)?;
                    copy(
                        &old,
                        &mut client,
                        &["ClientId", "UserPoolId", "CreationDate", "ClientSecret"],
                    );
                    oauth::validate_client(db, ctx, pool_id, &client)?;
                    save(db, ctx, "client", id, pool_id, &client)?;
                    Ok(json!({"UserPoolClient":client}))
                }
            }
        }
    }
}
fn configuration(input: &Value, pool: &Value) -> Result<Value, Error> {
    let name = required(input, "ClientName")?;
    if name.chars().count() > 128 {
        return Err(invalid("ClientName is too long"));
    }
    for key in ["AnalyticsConfiguration", "RefreshTokenRotation"] {
        if input.get(key).is_some() {
            return Err(Error::unsupported(key));
        }
    }
    if input["EnablePropagateAdditionalUserContextData"] == true {
        return Err(Error::unsupported("Additional user context propagation"));
    }
    let mut client = json!({"ClientName":name,"LastModifiedDate":now(),"RefreshTokenValidity":30,"AccessTokenValidity":1,"IdTokenValidity":1,"TokenValidityUnits":{"AccessToken":"hours","IdToken":"hours","RefreshToken":"days"},"ExplicitAuthFlows":["ALLOW_REFRESH_TOKEN_AUTH","ALLOW_USER_SRP_AUTH","ALLOW_CUSTOM_AUTH"],"SupportedIdentityProviders":["COGNITO"],"PreventUserExistenceErrors":"LEGACY","EnableTokenRevocation":true,"EnablePropagateAdditionalUserContextData":false,"AuthSessionValidity":3,"AllowedOAuthFlowsUserPoolClient":false});
    copy(
        input,
        &mut client,
        &[
            "RefreshTokenValidity",
            "AccessTokenValidity",
            "IdTokenValidity",
            "ReadAttributes",
            "WriteAttributes",
            "ExplicitAuthFlows",
            "SupportedIdentityProviders",
            "CallbackURLs",
            "LogoutURLs",
            "DefaultRedirectURI",
            "AllowedOAuthFlows",
            "AllowedOAuthScopes",
            "AllowedOAuthFlowsUserPoolClient",
            "PreventUserExistenceErrors",
            "EnableTokenRevocation",
            "AuthSessionValidity",
        ],
    );
    if let Some(units) = input.get("TokenValidityUnits") {
        let units = units
            .as_object()
            .ok_or_else(|| invalid("TokenValidityUnits must be an object"))?;
        client["TokenValidityUnits"]
            .as_object_mut()
            .expect("units")
            .extend(units.clone());
    }
    for (field, unit, min, max) in [
        ("AccessTokenValidity", "AccessToken", 300, 86400),
        ("IdTokenValidity", "IdToken", 300, 86400),
        ("RefreshTokenValidity", "RefreshToken", 3600, 315360000),
    ] {
        let multiplier = match client["TokenValidityUnits"][unit].as_str() {
            Some("seconds") => 1,
            Some("minutes") => 60,
            Some("hours") => 3600,
            Some("days") => 86400,
            _ => return Err(invalid("Invalid token validity units")),
        };
        let seconds = client[field]
            .as_u64()
            .and_then(|v| v.checked_mul(multiplier))
            .ok_or_else(|| invalid("Invalid token validity"))?;
        if !(min..=max).contains(&seconds) {
            return Err(invalid("Token validity is outside supported bounds"));
        }
    }
    if !matches!(
        client["PreventUserExistenceErrors"].as_str(),
        Some("LEGACY" | "ENABLED")
    ) {
        return Err(invalid("Invalid PreventUserExistenceErrors"));
    }
    for field in ["ReadAttributes", "WriteAttributes"] {
        if let Some(attributes) = client.get(field) {
            let attributes = attributes
                .as_array()
                .ok_or_else(|| invalid("Attributes must be an array"))?;
            for name in attributes {
                if !pool["SchemaAttributes"]
                    .as_array()
                    .expect("schema")
                    .iter()
                    .any(|a| a["Name"] == *name)
                    || (field == "WriteAttributes"
                        && matches!(
                            name.as_str(),
                            Some("sub" | "email_verified" | "phone_number_verified")
                        ))
                {
                    return Err(invalid("Invalid readable or writable attribute"));
                }
            }
        }
    }
    let flows = client["ExplicitAuthFlows"]
        .as_array()
        .ok_or_else(|| invalid("ExplicitAuthFlows must be an array"))?;
    for flow in flows {
        if !matches!(
            flow.as_str(),
            Some(
                "ALLOW_REFRESH_TOKEN_AUTH"
                    | "ALLOW_USER_PASSWORD_AUTH"
                    | "ALLOW_ADMIN_USER_PASSWORD_AUTH"
                    | "ALLOW_USER_SRP_AUTH"
                    | "ALLOW_CUSTOM_AUTH"
                    | "ADMIN_NO_SRP_AUTH"
                    | "USER_PASSWORD_AUTH"
                    | "CUSTOM_AUTH_FLOW_ONLY"
            )
        ) {
            return Err(invalid("Invalid explicit authentication flow"));
        }
    }
    if flows
        .iter()
        .any(|f| f.as_str().is_some_and(|s| s.starts_with("ALLOW_")))
        && flows
            .iter()
            .any(|f| f.as_str().is_some_and(|s| !s.starts_with("ALLOW_")))
    {
        return Err(invalid(
            "Legacy and ALLOW authentication flows cannot be combined",
        ));
    }
    if client["SupportedIdentityProviders"]
        .as_array()
        .is_none_or(|v| v.iter().any(|p| p != "COGNITO"))
    {
        return Err(Error::unsupported("Federated identity providers"));
    }
    for field in ["CallbackURLs", "LogoutURLs"] {
        if let Some(values) = client.get(field) {
            for value in values
                .as_array()
                .ok_or_else(|| invalid("URLs must be an array"))?
            {
                let url = url::Url::parse(
                    value
                        .as_str()
                        .ok_or_else(|| invalid("Invalid callback URL"))?,
                )
                .map_err(|_| invalid("Invalid callback URL"))?;
                if url.fragment().is_some()
                    || matches!(
                        url.scheme(),
                        "javascript" | "data" | "file" | "vbscript" | "about"
                    )
                    || value
                        .as_str()
                        .is_some_and(|value| value.chars().any(char::is_control))
                    || url.scheme() == "http"
                        && !matches!(url.host_str(), Some("localhost" | "127.0.0.1" | "[::1]"))
                {
                    return Err(invalid(
                        "Callback URLs require HTTPS or a local/custom application URL",
                    ));
                }
            }
        }
    }
    if let Some(uri) = client.get("DefaultRedirectURI")
        && !client["CallbackURLs"]
            .as_array()
            .is_some_and(|urls| urls.contains(uri))
    {
        return Err(invalid("DefaultRedirectURI must be a callback URL"));
    }
    if input.get("TokenValidityUnits").is_none() {
        client
            .as_object_mut()
            .expect("client")
            .remove("TokenValidityUnits");
    }
    Ok(client)
}

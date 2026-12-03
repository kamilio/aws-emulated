use super::*;

pub(super) fn handles(action: &str) -> bool {
    matches!(
        action,
        "InitiateAuth"
            | "AdminInitiateAuth"
            | "RespondToAuthChallenge"
            | "AdminRespondToAuthChallenge"
            | "GetUser"
            | "GlobalSignOut"
            | "ChangePassword"
            | "DeleteUser"
            | "RevokeToken"
    )
}
pub(super) fn control(
    db: &Connection,
    caller: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    db.execute("DELETE FROM cognito_sessions WHERE expires<=?1", [now()])?;
    if matches!(
        action,
        "GetUser" | "GlobalSignOut" | "ChangePassword" | "DeleteUser"
    ) {
        let authenticated = authenticate(
            db,
            caller,
            required(input, "AccessToken")?,
            "aws.cognito.signin.user.admin",
        )?;
        let ctx = &authenticated.ctx;
        return match action {
            "GetUser" => Ok(
                json!({"Username":authenticated.user["Username"],"UserAttributes":readable(&authenticated.user,&authenticated.client)}),
            ),
            "GlobalSignOut" => {
                users::revoke(db, &authenticated.user_id)?;
                Ok(json!({}))
            }
            "DeleteUser" => users::control(
                db,
                ctx,
                "AdminDeleteUser",
                &json!({"UserPoolId":authenticated.pool["Id"],"Username":authenticated.user["Username"]}),
                false,
            ),
            _ => {
                let saved = private(db, ctx, "user", &authenticated.user_id)?;
                if !crypto::verify_password(
                    required(input, "PreviousPassword")?,
                    &saved["password"],
                ) {
                    return Err(denied("Incorrect username or password"));
                }
                users::set_password(
                    db,
                    ctx,
                    &authenticated.pool,
                    &authenticated.user_id,
                    required(input, "ProposedPassword")?,
                    true,
                )?;
                Ok(json!({}))
            }
        };
    }
    let client_id = required(input, "ClientId")?;
    let (ctx, client) = if action.starts_with("Admin") {
        let client = load(db, caller, "client", client_id)?;
        if client["UserPoolId"] != required(input, "UserPoolId")? {
            return Err(Error::new(
                "ResourceNotFoundException",
                "User pool client does not exist",
            ));
        }
        (caller.clone(), client)
    } else {
        public_resource(db, caller, "client", client_id)?
    };
    let pool_id = required(&client, "UserPoolId")?;
    let pool = load(db, &ctx, "pool", pool_id)?;
    if action == "RevokeToken" {
        let unauthorized = || {
            let mut error = Error::new("UnauthorizedException", "Invalid client secret");
            error.status = axum::http::StatusCode::FORBIDDEN;
            error
        };
        match client["ClientSecret"].as_str() {
            Some(secret) => {
                let key = ring::hmac::Key::new(
                    ring::hmac::HMAC_SHA256,
                    b"aws-emulated Cognito client proof",
                );
                let proof = ring::hmac::sign(&key, secret.as_bytes());
                ring::hmac::verify(
                    &key,
                    input["ClientSecret"]
                        .as_str()
                        .ok_or_else(unauthorized)?
                        .as_bytes(),
                    proof.as_ref(),
                )
                .map_err(|_| unauthorized())?;
            }
            None if input.get("ClientSecret").is_some() => {
                return Err(unauthorized());
            }
            None => {}
        }
        if client["EnableTokenRevocation"] != true {
            return Err(Error::new(
                "UnsupportedOperationException",
                "Token revocation is disabled for this client",
            ));
        }
        let supplied = required(input, "Token")?;
        if let Ok((header, claims, message, signature)) = crypto::decode(supplied) {
            let usage = claims["token_use"].as_str().unwrap_or_default();
            if matches!(usage, "access" | "id")
                && (claims["client_id"] == client_id || claims["aud"] == client_id)
            {
                let saved = private(db, &ctx, "pool", pool_id)?;
                let key = &saved["signingKeys"][usage]["public"];
                if key.is_object() && crypto::verify(&header, &message, &signature, key).is_ok() {
                    return Err(Error::new(
                        "UnsupportedTokenTypeException",
                        "Only refresh tokens can be revoked",
                    ));
                }
            }
        }
        let token = crypto::digest(supplied);
        if let Some((user, document)) = session(db, &token, "refresh", pool_id, client_id)? {
            db.execute("DELETE FROM cognito_sessions WHERE pool_id=?1 AND client_id=?2 AND user_id=?3 AND json_extract(document,'$.family')=?4",params![pool_id,client_id,user,required(&document,"family")?])?;
        }
        return Ok(json!({}));
    }
    if matches!(
        action,
        "RespondToAuthChallenge" | "AdminRespondToAuthChallenge"
    ) {
        if input["ChallengeName"] != "NEW_PASSWORD_REQUIRED" {
            return Err(Error::unsupported("Cognito challenge type"));
        }
        let token = crypto::digest(required(input, "Session")?);
        let (user_id, document) = session(db, &token, "challenge", pool_id, client_id)?
            .ok_or_else(|| denied("Invalid or expired challenge session"))?;
        let responses = &input["ChallengeResponses"];
        let username = required(responses, "USERNAME")?;
        crypto::secret_hash(&client, username, responses["SECRET_HASH"].as_str())?;
        let (found, mut user) =
            users::find(db, &ctx, &pool, username).map_err(|_| denied("Invalid challenge user"))?;
        let saved = private(db, &ctx, "user", &user_id)?;
        if found != user_id
            || user["Enabled"] != true
            || user["UserStatus"] != "FORCE_CHANGE_PASSWORD"
            || document["passwordVersion"] != saved["passwordVersion"]
        {
            return Err(denied("Invalid challenge session"));
        }
        let mut changes = vec![];
        for (key, value) in responses
            .as_object()
            .ok_or_else(|| invalid("ChallengeResponses must be an object"))?
        {
            if let Some(name) = key.strip_prefix("userAttributes.") {
                if client["WriteAttributes"]
                    .as_array()
                    .is_some_and(|v| !v.contains(&json!(name)))
                    || matches!(name, "sub" | "email_verified" | "phone_number_verified")
                {
                    return Err(invalid("Attribute is not writable by this client"));
                }
                changes.push(json!({"Name":name,"Value":value}));
            }
        }
        users::validate_attributes(&pool, &json!(changes), Some(&user))?;
        for change in changes {
            let attributes = user["Attributes"].as_array_mut().expect("attributes");
            attributes.retain(|a| a["Name"] != change["Name"]);
            attributes.push(change);
        }
        for attr in pool["SchemaAttributes"].as_array().expect("schema") {
            if attr["Required"] == true
                && users::attribute(&user, required(attr, "Name")?).is_none_or(str::is_empty)
            {
                return Err(invalid("A required user attribute is missing"));
            }
        }
        users::check_aliases(db, &ctx, &pool, &user, Some(&user_id))?;
        users::set_password(
            db,
            &ctx,
            &pool,
            &user_id,
            required(responses, "NEW_PASSWORD")?,
            true,
        )?;
        user["UserStatus"] = json!("CONFIRMED");
        user["UserLastModifiedDate"] = json!(now());
        save(db, &ctx, "user", &user_id, pool_id, &user)?;
        db.execute("DELETE FROM cognito_sessions WHERE token=?1", [token])?;
        return tokens(db, &ctx, &pool, &client, &user_id, &user, None, None);
    }
    let flow = required(input, "AuthFlow")?;
    let parameters = &input["AuthParameters"];
    if matches!(flow, "REFRESH_TOKEN_AUTH" | "REFRESH_TOKEN") {
        allowed(&client, "ALLOW_REFRESH_TOKEN_AUTH", None)?;
        let (user_id, document) = session(
            db,
            &crypto::digest(required(parameters, "REFRESH_TOKEN")?),
            "refresh",
            pool_id,
            client_id,
        )?
        .ok_or_else(|| denied("Invalid refresh token"))?;
        let user = load(db, &ctx, "user", &user_id).map_err(|_| denied("Invalid refresh token"))?;
        if user["Enabled"] != true {
            return Err(denied("User is disabled"));
        }
        let username = if pool["UsernameAttributes"]
            .as_array()
            .is_some_and(|v| !v.is_empty())
        {
            users::attribute(&user, "sub").ok_or_else(|| Error::internal("User has no subject"))?
        } else {
            required(&user, "Username")?
        };
        crypto::secret_hash(&client, username, parameters["SECRET_HASH"].as_str())?;
        return tokens(
            db,
            &ctx,
            &pool,
            &client,
            &user_id,
            &user,
            Some(&document),
            None,
        );
    }
    match (action, flow) {
        ("InitiateAuth", "USER_PASSWORD_AUTH") => allowed(
            &client,
            "ALLOW_USER_PASSWORD_AUTH",
            Some("USER_PASSWORD_AUTH"),
        )?,
        ("AdminInitiateAuth", "ADMIN_USER_PASSWORD_AUTH" | "ADMIN_NO_SRP_AUTH") => allowed(
            &client,
            "ALLOW_ADMIN_USER_PASSWORD_AUTH",
            Some("ADMIN_NO_SRP_AUTH"),
        )?,
        _ => return Err(Error::unsupported("Cognito authentication flow")),
    }
    let username = required(parameters, "USERNAME")?;
    let password = required(parameters, "PASSWORD")?;
    crypto::secret_hash(&client, username, parameters["SECRET_HASH"].as_str())?;
    let (user_id, user, saved) = password_user(db, &ctx, &pool, &client, username, password)?;
    if saved["temporary"] == true || user["UserStatus"] == "FORCE_CHANGE_PASSWORD" {
        if saved["passwordExpires"].as_f64().is_none_or(|v| v <= now()) {
            return Err(denied("Temporary password has expired"));
        }
        let token = crypto::random()?;
        save_session(
            db,
            &crypto::digest(&token),
            "challenge",
            pool_id,
            client_id,
            &user_id,
            now() + client["AuthSessionValidity"].as_f64().unwrap_or(3.0) * 60.0,
            &json!({"passwordVersion":saved["passwordVersion"]}),
        )?;
        let attributes = readable(&user, &client)
            .as_array()
            .expect("attributes")
            .iter()
            .map(|a| {
                (
                    required(a, "Name").unwrap_or_default().to_owned(),
                    a["Value"].clone(),
                )
            })
            .collect::<serde_json::Map<_, _>>();
        let required_attributes = pool["SchemaAttributes"]
            .as_array()
            .expect("schema")
            .iter()
            .filter(|a| {
                a["Required"] == true
                    && users::attribute(&user, a["Name"].as_str().unwrap_or_default())
                        .is_none_or(str::is_empty)
            })
            .map(|a| a["Name"].clone())
            .collect::<Vec<_>>();
        return Ok(
            json!({"ChallengeName":"NEW_PASSWORD_REQUIRED","Session":token,"ChallengeParameters":{"USER_ID_FOR_SRP":user["Username"],"USERNAME":user["Username"],"requiredAttributes":json!(required_attributes).to_string(),"userAttributes":json!(attributes).to_string()}}),
        );
    }
    if user["UserStatus"] != "CONFIRMED" {
        return Err(Error::new(
            "UserNotConfirmedException",
            "User is not confirmed",
        ));
    }
    tokens(db, &ctx, &pool, &client, &user_id, &user, None, None)
}
pub(super) fn password_user(
    db: &Connection,
    ctx: &Context,
    pool: &Value,
    client: &Value,
    username: &str,
    password: &str,
) -> Result<(String, Value, Value), Error> {
    let (user_id, user) = match users::find(db, ctx, pool, username) {
        Ok(user) => user,
        Err(error)
            if error.code == "UserNotFoundException"
                && client["PreventUserExistenceErrors"] == "ENABLED" =>
        {
            let _ = crypto::password(password)?;
            return Err(denied("Incorrect username or password"));
        }
        Err(error) => return Err(error),
    };
    let saved = private(db, ctx, "user", &user_id)?;
    if !crypto::verify_password(password, &saved["password"]) {
        return Err(denied("Incorrect username or password"));
    }
    if user["Enabled"] != true {
        return Err(denied("User is disabled"));
    }
    Ok((user_id, user, saved))
}
fn allowed(client: &Value, flow: &str, legacy: Option<&str>) -> Result<(), Error> {
    if !client["ExplicitAuthFlows"].as_array().is_some_and(|flows| {
        flows.contains(&json!(flow))
            || legacy.is_some_and(|legacy| flows.contains(&json!(legacy)))
            || (flow == "ALLOW_REFRESH_TOKEN_AUTH"
                && flows
                    .iter()
                    .all(|f| f.as_str().is_some_and(|s| !s.starts_with("ALLOW_"))))
    }) {
        return Err(invalid(
            "Authentication flow is not enabled for this client",
        ));
    }
    Ok(())
}
pub(super) fn duration(client: &Value, kind: &str) -> i64 {
    let unit = client["TokenValidityUnits"][kind]
        .as_str()
        .unwrap_or(if kind == "RefreshToken" {
            "days"
        } else {
            "hours"
        });
    let multiplier = match unit {
        "seconds" => 1,
        "minutes" => 60,
        "days" => 86400,
        _ => 3600,
    };
    client[format!("{kind}Validity")]
        .as_i64()
        .unwrap_or(if kind == "RefreshToken" { 30 } else { 1 })
        * multiplier
}
#[allow(clippy::too_many_arguments)]
pub(super) fn tokens(
    db: &Connection,
    ctx: &Context,
    pool: &Value,
    client: &Value,
    user_id: &str,
    user: &Value,
    previous: Option<&Value>,
    authorization: Option<&Value>,
) -> Result<Value, Error> {
    let pool_id = required(pool, "Id")?;
    let client_id = required(client, "ClientId")?;
    let now = chrono::Utc::now().timestamp();
    let family = previous
        .and_then(|v| v["family"].as_str())
        .map(str::to_owned)
        .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
    let grant = previous.or(authorization);
    let auth_time = grant.and_then(|v| v["authTime"].as_i64()).unwrap_or(now);
    let oauth_scopes = grant.and_then(|value| value["oauthScopes"].as_array());
    if previous.is_some()
        && let Some(scopes) = oauth_scopes
    {
        let allowed = oauth::allowed_scopes(db, ctx, client)?;
        if scopes
            .iter()
            .any(|scope| scope.as_str().is_none_or(|scope| !allowed.contains(scope)))
            || client["AllowedOAuthFlowsUserPoolClient"] != true
        {
            return Err(denied(
                "Client is no longer allowed to refresh these OAuth scopes",
            ));
        }
    }
    let subject =
        users::attribute(user, "sub").ok_or_else(|| Error::internal("User has no subject"))?;
    let access_id = uuid::Uuid::new_v4().to_string();
    let mut access = json!({"sub":subject,"iss":crate::cognito_catalog::issuer(&ctx.region,pool_id),"client_id":client_id,"token_use":"access","scope":"aws.cognito.signin.user.admin","auth_time":auth_time,"iat":now,"exp":now+duration(client,"AccessToken"),"jti":access_id,"username":user["Username"],"version":2});
    let mut identity = json!({"sub":subject,"iss":crate::cognito_catalog::issuer(&ctx.region,pool_id),"aud":client_id,"token_use":"id","auth_time":auth_time,"iat":now,"exp":now+duration(client,"IdToken"),"jti":uuid::Uuid::new_v4().to_string(),"cognito:username":user["Username"]});
    if let Some(scopes) = oauth_scopes {
        let scopes = scopes
            .iter()
            .filter_map(Value::as_str)
            .collect::<Vec<_>>()
            .join(" ");
        if scopes.is_empty() {
            access.as_object_mut().expect("access").remove("scope");
        } else {
            access["scope"] = json!(scopes);
        }
    }
    if let Some(nonce) = authorization.and_then(|value| value.get("nonce")) {
        identity["nonce"] = nonce.clone();
    }
    if client["EnableTokenRevocation"] == true {
        access["origin_jti"] = json!(family);
        identity["origin_jti"] = json!(family);
    }
    identity
        .as_object_mut()
        .expect("identity")
        .extend(oidc_attributes(
            user,
            client,
            oauth_scopes.and_then(|_| access["scope"].as_str()),
        )?);
    groups::token_claims(db, ctx, pool_id, user_id, &mut access, &mut identity)?;
    let access_key = crypto::key(db, ctx, pool_id, "access")?;
    let mut result = json!({"AccessToken":crypto::sign(&access_key,&access)?,"TokenType":"Bearer","ExpiresIn":duration(client,"AccessToken")});
    if oauth_scopes.is_none_or(|scopes| scopes.contains(&json!("openid"))) {
        let identity_key = crypto::key(db, ctx, pool_id, "id")?;
        result["IdToken"] = json!(crypto::sign(&identity_key, &identity)?);
    }
    save_session(
        db,
        &crypto::digest(&access_id),
        "access",
        pool_id,
        client_id,
        user_id,
        (now + duration(client, "AccessToken")) as f64,
        &json!({"family":family}),
    )?;
    if previous.is_none() {
        let refresh = crypto::random()?;
        let mut document = json!({"family":family,"authTime":auth_time});
        if let Some(scopes) = oauth_scopes {
            document["oauthScopes"] = json!(scopes);
        }
        save_session(
            db,
            &crypto::digest(&refresh),
            "refresh",
            pool_id,
            client_id,
            user_id,
            (now + duration(client, "RefreshToken")) as f64,
            &document,
        )?;
        result["RefreshToken"] = json!(refresh);
    }
    Ok(json!({"AuthenticationResult":result}))
}
fn readable(user: &Value, client: &Value) -> Value {
    json!(
        user["Attributes"]
            .as_array()
            .expect("attributes")
            .iter()
            .filter(|a| a["Name"] == "sub"
                || client["ReadAttributes"]
                    .as_array()
                    .filter(|names| !names.is_empty())
                    .is_none_or(|names| names.contains(&a["Name"])
                        || a["Name"] == "email_verified" && names.contains(&json!("email"))
                        || a["Name"] == "phone_number_verified"
                            && names.contains(&json!("phone_number"))))
            .cloned()
            .collect::<Vec<_>>()
    )
}
pub(super) fn oidc_attributes(
    user: &Value,
    client: &Value,
    scopes: Option<&str>,
) -> Result<serde_json::Map<String, Value>, Error> {
    let scopes = scopes
        .unwrap_or_default()
        .split_ascii_whitespace()
        .collect::<Vec<_>>();
    let restricted = scopes
        .iter()
        .any(|scope| matches!(*scope, "email" | "phone" | "profile"));
    let mut claims = serde_json::Map::new();
    for attribute in readable(user, client).as_array().expect("attributes") {
        let name = required(attribute, "Name")?;
        if restricted && name != "sub" {
            let allowed = match name {
                "email" | "email_verified" => scopes.contains(&"email"),
                "phone_number" | "phone_number_verified" => scopes.contains(&"phone"),
                "name" | "family_name" | "given_name" | "middle_name" | "nickname"
                | "preferred_username" | "profile" | "picture" | "website" | "gender"
                | "birthdate" | "zoneinfo" | "locale" | "updated_at" => scopes.contains(&"profile"),
                _ => name.starts_with("custom:") && scopes.contains(&"profile"),
            };
            if !allowed {
                continue;
            }
        }
        let value = match name {
            "email_verified" | "phone_number_verified" => json!(attribute["Value"] == "true"),
            "updated_at" => {
                let Some(timestamp) = attribute["Value"]
                    .as_str()
                    .and_then(|value| value.parse::<i64>().ok())
                else {
                    continue;
                };
                json!(timestamp)
            }
            _ => attribute["Value"].clone(),
        };
        claims.insert(name.to_owned(), value);
    }
    Ok(claims)
}
pub(super) struct Authenticated {
    pub(super) claims: Value,
    pub(super) ctx: Context,
    pub(super) pool: Value,
    pub(super) client: Value,
    pub(super) user: Value,
    pub(super) user_id: String,
}
pub(super) fn authenticate(
    db: &Connection,
    caller: &Context,
    token: &str,
    scope: &str,
) -> Result<Authenticated, Error> {
    let (header, claims, message, signature) = crypto::decode(token)?;
    if claims["token_use"] != "access"
        || claims["exp"].as_f64().is_none_or(|v| v <= now())
        || claims["iat"].as_f64().is_none_or(|v| v > now())
    {
        return Err(denied("Invalid or expired access token"));
    }
    let issuer = required(&claims, "iss").map_err(|_| denied("Invalid token issuer"))?;
    let pool_id = issuer
        .rsplit('/')
        .next()
        .ok_or_else(|| denied("Invalid token issuer"))?;
    let (ctx, pool) =
        public_resource(db, caller, "pool", pool_id).map_err(|_| denied("Invalid token issuer"))?;
    if crate::cognito_catalog::issuer(&ctx.region, pool_id) != issuer {
        return Err(denied("Invalid token issuer"));
    }
    let saved = private(db, &ctx, "pool", pool_id)?;
    let key = &saved["signingKeys"]["access"]["public"];
    if !key.is_object() {
        return Err(denied("Unknown signing key"));
    }
    crypto::verify(&header, &message, &signature, key)?;
    if !claims["scope"]
        .as_str()
        .is_some_and(|scopes| scopes.split_ascii_whitespace().any(|held| held == scope))
    {
        return Err(denied("Access token does not have the required scope"));
    }
    let client_id = required(&claims, "client_id").map_err(|_| denied("Invalid token client"))?;
    let client = load(db, &ctx, "client", client_id).map_err(|_| denied("Invalid token client"))?;
    if client["UserPoolId"] != pool_id {
        return Err(denied("Invalid token client"));
    }
    let (user_id, _) = session(
        db,
        &crypto::digest(required(&claims, "jti").map_err(|_| denied("Invalid token identifier"))?),
        "access",
        pool_id,
        client_id,
    )?
    .ok_or_else(|| denied("Access token has been revoked"))?;
    let user = load(db, &ctx, "user", &user_id).map_err(|_| denied("Invalid token user"))?;
    if user["Enabled"] != true
        || user["Username"] != claims["username"]
        || users::attribute(&user, "sub") != claims["sub"].as_str()
    {
        return Err(denied("Invalid token user"));
    }
    Ok(Authenticated {
        claims,
        ctx,
        pool,
        client,
        user,
        user_id,
    })
}
pub(super) fn session(
    db: &Connection,
    token: &str,
    kind: &str,
    pool: &str,
    client: &str,
) -> Result<Option<(String, Value)>, Error> {
    let row: Option<(String,String)> = db.query_row("SELECT user_id,document FROM cognito_sessions WHERE token=?1 AND kind=?2 AND pool_id=?3 AND client_id=?4 AND expires>?5",params![token,kind,pool,client,now()],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    row.map(|(user, document)| Ok((user, serde_json::from_str(&document)?)))
        .transpose()
}
#[allow(clippy::too_many_arguments)]
pub(super) fn save_session(
    db: &Connection,
    token: &str,
    kind: &str,
    pool: &str,
    client: &str,
    user: &str,
    expires: f64,
    document: &Value,
) -> Result<(), Error> {
    db.execute("INSERT INTO cognito_sessions(token,kind,pool_id,client_id,user_id,expires,document) VALUES (?1,?2,?3,?4,?5,?6,?7)",params![token,kind,pool,client,user,expires,document.to_string()])?;
    Ok(())
}

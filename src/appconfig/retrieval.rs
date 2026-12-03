use super::*;
fn content(profile: &Value, bytes: Vec<u8>) -> Vec<u8> {
    if profile["Type"] != "AWS.AppConfig.FeatureFlags" {
        return bytes;
    }
    let Ok(document) = serde_json::from_slice::<Value>(&bytes) else {
        return bytes;
    };
    let Some(values) = document["values"].as_object() else {
        return bytes;
    };
    let mut out = json!({});
    for (key, flag) in values {
        if !flag.is_object() || flag.get("_variants").is_some() || !flag["enabled"].is_boolean() {
            return bytes;
        }
        if flag["enabled"] == false {
            out[key] = json!({"enabled":false});
        } else {
            out[key] = flag.clone();
            out[key].as_object_mut().unwrap().remove("_createdAt");
            out[key].as_object_mut().unwrap().remove("_updatedAt");
        }
    }
    out.to_string().into_bytes()
}
pub(super) fn legacy(
    db: &Connection,
    ctx: &Context,
    app: &str,
    env: &str,
    profile: &str,
    q: &Query,
) -> Result<Response, Error> {
    let client = query(q, "client_id").ok_or_else(|| invalid("client_id is required"))?;
    for name in [app, env, profile, client] {
        if name.trim().is_empty() || name.chars().count() > 64 {
            return Err(invalid(
                "Configuration identifiers and client_id must have 1-64 characters",
            ));
        }
    }
    let cached = query(q, "client_configuration_version");
    if cached.is_some_and(|v| v.is_empty() || v.len() > 1024) {
        return Err(invalid("Invalid client_configuration_version"));
    }
    let app = resolve(db, ctx, "application", "", app)?;
    let app = path("application", "", id(&app));
    let env = resolve(db, ctx, "environment", &app, env).map_err(|e| {
        if e.code == "ResourceNotFoundException" {
            invalid("Environment not found")
        } else {
            e
        }
    })?;
    let profile = resolve(db, ctx, "configurationprofile", &app, profile)?;
    let env_path = path("environment", &app, id(&env));
    let profile_path = path("configurationprofile", &app, id(&profile));
    let version:Option<String>=db.query_row("SELECT version FROM appconfig_active WHERE account=?1 AND region=?2 AND environment=?3 AND profile=?4",params![ctx.account,ctx.region,env_path,profile_path],|r|r.get(0)).optional()?;
    let version = version.ok_or_else(|| invalid("No configuration is deployed"))?;
    let (metadata, bytes) = versions::read(db, ctx, &profile_path, &version)?;
    let mut response = if cached == Some(version.as_str()) {
        empty()
    } else {
        let mut response = content(&profile, bytes).into_response();
        response.headers_mut().insert(
            "content-type",
            required(&metadata, "ContentType")?
                .parse()
                .map_err(|_| Error::internal("Invalid stored ContentType"))?,
        );
        response
    };
    response.headers_mut().insert(
        "configuration-version",
        version
            .parse()
            .map_err(|_| Error::internal("Invalid stored version"))?,
    );
    Ok(response)
}

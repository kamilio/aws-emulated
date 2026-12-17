use super::*;
fn content(
    profile: &Value,
    bytes: Vec<u8>,
    content_type: &str,
    accept: Option<&str>,
    runs: &[Value],
) -> Result<(Vec<u8>, String), Error> {
    let unchanged = |bytes| Ok((bytes, content_type.to_owned()));
    if profile["Type"] != "AWS.AppConfig.FeatureFlags" {
        return unchanged(bytes);
    }
    let Ok(mut document) = serde_json::from_slice::<Value>(&bytes) else {
        return unchanged(bytes);
    };
    let extra = exposure::variants(runs)?;
    if !extra.is_empty() {
        if feature_flags::accepts(accept) {
            let ion = feature_flags::encode_experiments(&document, &extra).ok_or_else(|| {
                invalid("The deployed feature flag rules cannot be encoded for this experiment")
            })?;
            return Ok((ion, feature_flags::CONTENT_TYPE.to_owned()));
        }
        for (key, mut variants) in extra {
            let original = &document["values"][&key];
            if let Some(existing) = original["_variants"].as_array() {
                variants.extend(existing.clone());
            } else {
                let mut attrs = feature_flags::basic(original)
                    .ok_or_else(|| invalid("Experiment feature flag is unavailable"))?;
                let enabled = attrs
                    .as_object_mut()
                    .expect("flag")
                    .remove("enabled")
                    .expect("enabled");
                variants.push(json!({"name":"default","enabled":enabled,"attributeValues":attrs}));
            }
            document["values"][key] = json!({"_variants":variants});
        }
        return unchanged(document.to_string().into_bytes());
    }
    if feature_flags::accepts(accept) {
        if let Some(ion) = feature_flags::encode(&document) {
            return Ok((ion, feature_flags::CONTENT_TYPE.to_owned()));
        }
    }
    let Some(values) = document["values"].as_object() else {
        return unchanged(bytes);
    };
    let mut out = json!({});
    for (key, flag) in values {
        let Some(flag) = feature_flags::basic(flag) else {
            return unchanged(bytes);
        };
        out[key] = flag;
    }
    unchanged(out.to_string().into_bytes())
}
pub(super) fn legacy(
    db: &Connection,
    ctx: &Context,
    app: &str,
    env: &str,
    profile: &str,
    q: &Query,
    accept: Option<&str>,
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
    let runs = exposure::active(db, ctx, &env_path, &profile_path)?;
    let revision = exposure::revision(&version, &runs);
    let mut response = if cached == Some(revision.as_str()) {
        empty()
    } else {
        let (bytes, content_type) = content(
            &profile,
            bytes,
            required(&metadata, "ContentType")?,
            accept,
            &runs,
        )?;
        let mut response = bytes.into_response();
        response.headers_mut().insert(
            "content-type",
            content_type
                .parse()
                .map_err(|_| Error::internal("Invalid stored ContentType"))?,
        );
        response
    };
    response.headers_mut().insert(
        "configuration-version",
        revision
            .parse()
            .map_err(|_| Error::internal("Invalid stored version"))?,
    );
    settings::accessed(db, ctx, &env_path, &profile_path)?;
    Ok(response)
}

/// The management catalog stays authoritative for resource identity and active bytes.
/// Polling tokens live in AppConfigData; these operations never consume them.
pub(super) fn data(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let owner: String = db.query_row("SELECT owner FROM appconfig_owner WHERE id=1", [], |r| {
        r.get(0)
    })?;
    if let Some(expected) = input.get("Owner") {
        if expected.as_str() != Some(owner.as_str()) {
            return Err(conflict("AppConfig catalog identity changed"));
        }
    }
    if action == "AwsEmulatedAppConfig.ResolveConfiguration" {
        let app = resolve(
            db,
            ctx,
            "application",
            "",
            required(input, "ApplicationIdentifier")?,
        )?;
        let parent = path("application", "", id(&app));
        let env = resolve(
            db,
            ctx,
            "environment",
            &parent,
            required(input, "EnvironmentIdentifier")?,
        )?;
        let profile = resolve(
            db,
            ctx,
            "configurationprofile",
            &parent,
            required(input, "ConfigurationProfileIdentifier")?,
        )?;
        return Ok(
            json!({"Owner":owner,"ApplicationId":id(&app),"EnvironmentId":id(&env),"ConfigurationProfileId":id(&profile)}),
        );
    }
    if action != "AwsEmulatedAppConfig.ReadConfiguration" {
        return Err(Error::unsupported(action));
    }
    required(input, "Owner")?;
    let app = path("application", "", required(input, "ApplicationId")?);
    get(db, ctx, &app)?;
    let env = path("environment", &app, required(input, "EnvironmentId")?);
    get(db, ctx, &env)?;
    let profile_path = path(
        "configurationprofile",
        &app,
        required(input, "ConfigurationProfileId")?,
    );
    let profile = get(db, ctx, &profile_path)?;
    settings::accessed(db, ctx, &env, &profile_path)?;
    let version:Option<String>=db.query_row("SELECT version FROM appconfig_active WHERE account=?1 AND region=?2 AND environment=?3 AND profile=?4",params![ctx.account,ctx.region,env,profile_path],|r|r.get(0)).optional()?;
    let mut result = json!({"Owner":owner,"Version":null,"Content":"","ContentType":"application/octet-stream","VersionLabel":""});
    if let Some(version) = version {
        let runs = exposure::active(db, ctx, &env, &profile_path)?;
        let revision = exposure::revision(&version, &runs);
        if input["LastVersion"].as_str() == Some(revision.as_str()) {
            return Ok(result);
        }
        let (metadata, bytes) = match versions::read(db, ctx, &profile_path, &version) {
            Ok(v) => v,
            Err(e) if e.code == "ResourceNotFoundException" => return Ok(result),
            Err(e) => return Err(e),
        };
        result["Version"] = json!(revision);
        let (bytes, content_type) = content(
            &profile,
            bytes,
            required(&metadata, "ContentType")?,
            input["Accept"].as_str(),
            &runs,
        )?;
        result["ContentType"] = json!(content_type);
        result["VersionLabel"] = metadata
            .get("VersionLabel")
            .cloned()
            .unwrap_or_else(|| json!(metadata["VersionNumber"].to_string()));
        result["Content"] = json!(base64::engine::general_purpose::STANDARD.encode(bytes));
    }
    Ok(result)
}

use super::*;
fn timestamp() -> String {
    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}
fn refresh(v: &mut Value) -> Result<(), Error> {
    if v["State"] == "BAKING" {
        let started = chrono::DateTime::parse_from_rfc3339(
            v["StartedAt"]
                .as_str()
                .ok_or_else(|| Error::internal("Missing deployment time"))?,
        )
        .map_err(|_| Error::internal("Invalid deployment time"))?;
        let complete =
            started + chrono::Duration::minutes(v["FinalBakeTimeInMinutes"].as_i64().unwrap_or(0));
        if chrono::Utc::now() >= complete {
            v["State"] = json!("COMPLETE");
            v["CompletedAt"] = json!(complete.to_rfc3339_opts(chrono::SecondsFormat::Millis, true));
        }
    }
    Ok(())
}
fn list(db: &Connection, ctx: &Context, env: &str) -> Result<Vec<Value>, Error> {
    let mut statement=db.prepare("SELECT document FROM appconfig_deployments WHERE account=?1 AND region=?2 AND environment=?3 ORDER BY number")?;
    let mut rows = statement
        .query_map(params![ctx.account, ctx.region, env], |r| {
            r.get::<_, String>(0)
        })?
        .map(|v| Ok(serde_json::from_str(&v?)?))
        .collect::<Result<Vec<Value>, Error>>()?;
    for v in &mut rows { refresh_saved(db,ctx,env,v)?; }
    Ok(rows)
}
fn refresh_saved(db: &Connection, ctx: &Context, env: &str, v: &mut Value) -> Result<(), Error> {
    let baking = v["State"] == "BAKING";
    refresh(v)?;
    if baking && v["State"] == "COMPLETE" {
        extensions::notify(db,ctx,v,"ON_DEPLOYMENT_COMPLETE")?;
        db.execute("UPDATE appconfig_deployments SET document=?5 WHERE account=?1 AND region=?2 AND environment=?3 AND number=?4",params![ctx.account,ctx.region,env,v["DeploymentNumber"].as_i64(),v.to_string()])?;
    }
    Ok(())
}
pub(super) fn tick(db: &Connection) -> Result<(), Error> {
    let mut stmt=db.prepare("SELECT account,region,environment,document FROM appconfig_deployments WHERE json_extract(document,'$.State')='BAKING' AND julianday(json_extract(document,'$.StartedAt')) + COALESCE(json_extract(document,'$.FinalBakeTimeInMinutes'),0)/1440.0 <= julianday('now')")?;
    let rows=stmt.query_map([],|r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,String>(2)?,r.get::<_,String>(3)?)))?.collect::<Result<Vec<_>,_>>()?;
    for (account,region,env,raw) in rows {
        let ctx=Context { account,region,endpoint:String::new(),identity:None,access_key:String::new() };
        refresh_saved(db,&ctx,&env,&mut serde_json::from_str(&raw)?)?;
    }
    Ok(())
}
fn active(v: &Value) -> bool {
    matches!(
        v["State"].as_str(),
        Some("BAKING" | "COMPLETE" | "DEPLOYING")
    )
}
// Reject incompatible deployments before they can break an Agent's next poll.
pub(super) fn validate_exposure(
    db: &Connection, ctx: &Context, env: &str, profile: &str, version: &str,
) -> Result<(), Error> {
    let runs = exposure::active(db, ctx, env, profile)?;
    if runs.is_empty() {
        return Ok(());
    }
    let (_, bytes) = versions::read(db, ctx, profile, version)?;
    let hosted: Value = serde_json::from_slice(&bytes)
        .map_err(|_| invalid("Active experiments require a feature flag document"))?;
    for run in &runs {
        let snapshot = &run["ExperimentDefinitionSnapshot"];
        experiments::validate_flag(snapshot, &hosted)?;
        if !hosted["values"][required(snapshot, "FlagKey")?].is_object() {
            return Err(invalid("Missing deployed value for an active experiment"));
        }
    }
    let variants = exposure::variants(&runs)?;
    if !variants.is_empty() && feature_flags::encode_experiments(&hosted, &variants).is_none() {
        return Err(invalid("Cannot encode the active experiments with these feature flag rules"));
    }
    Ok(())
}
pub(super) fn validate_input(input: &Value) -> Result<Value, Error> {
    if input.get("DynamicExtensionParameters").is_some() { return Err(Error::unsupported("AppConfig dynamic extension parameters")); }
    if input.get("KmsKeyIdentifier").is_some() {
        return Err(Error::unsupported("AppConfig KMS encryption"));
    }
    if input.get("Description").is_some_and(|v| !v.as_str().is_some_and(|s| s.len() <= 1024)) {
        return Err(invalid("Invalid Description"));
    }
    resources::tag_map(input.get("Tags").unwrap_or(&json!({})))
}
pub(super) fn http(
    db: &Connection,
    ctx: &Context,
    method: &Method,
    app: &str,
    env: &Value,
    number: Option<&str>,
    q: &Query,
    headers: &HeaderMap,
    input: &Value,
) -> Result<Response, Error> {
    let env_path = path("environment", app, id(env));
    match (method.as_str(), number) {
        ("POST", None) => {
            let tags = validate_input(input)?;
            let profile = resolve(
                db,
                ctx,
                "configurationprofile",
                app,
                required(input, "ConfigurationProfileId")?,
            )?;
            let profile_path = path("configurationprofile", app, id(&profile));
            let requested = required(input, "ConfigurationVersion")?;
            let version = if profile["LocationUri"] == "hosted" {
                {
                    let metadata = versions::read(db, ctx, &profile_path, requested)?.0;
                    if requested.bytes().all(|c| c.is_ascii_digit()) {
                        requested.to_owned()
                    } else {
                        metadata["VersionNumber"].to_string()
                    }
                }
            } else {
                requested.to_owned()
            };
            if profile["Type"] == "AWS.AppConfig.FeatureFlags" {
                validate_exposure(db, ctx, &env_path, &profile_path, &version)?;
            }
            let strategy = resolve(
                db,
                ctx,
                "deploymentstrategy",
                "",
                required(input, "DeploymentStrategyId")?,
            )?;
            extensions::check(db,ctx,&[app,&env_path,&profile_path],false)?;
            let number:i64=db.query_row("UPDATE appconfig_resources SET sequence=sequence+1 WHERE account=?1 AND region=?2 AND path=?3 RETURNING sequence",params![ctx.account,ctx.region,env_path],|r|r.get(0))?;
            let mut v = json!({"ApplicationId":env["ApplicationId"],"EnvironmentId":id(env),"ConfigurationProfileId":id(&profile),"ConfigurationName":profile["Name"],"ConfigurationLocationUri":profile["LocationUri"],"ConfigurationVersion":version,"DeploymentNumber":number,"DeploymentStrategyId":id(&strategy),"PercentageComplete":100.0,"StartedAt":timestamp(),"EventLog":[]});
            for key in [
                "DeploymentDurationInMinutes",
                "FinalBakeTimeInMinutes",
                "GrowthFactor",
                "GrowthType",
            ] {
                v[key] = strategy[key].clone();
            }
            if let Some(d) = input.get("Description") {
                v["Description"] = d.clone();
            }
            if strategy["FinalBakeTimeInMinutes"].as_u64().unwrap_or(0) > 0 {
                v["State"] = json!("BAKING");
            } else {
                v["State"] = json!("COMPLETE");
                v["CompletedAt"] = v["StartedAt"].clone();
            }
            db.execute("INSERT INTO appconfig_deployments(account,region,environment,number,profile,document,tags) VALUES(?1,?2,?3,?4,?5,?6,?7)",params![ctx.account,ctx.region,env_path,number,profile_path,v.to_string(),tags.to_string()])?;
            db.execute("INSERT INTO appconfig_active(account,region,environment,profile,version) VALUES(?1,?2,?3,?4,?5) ON CONFLICT(account,region,environment,profile) DO UPDATE SET version=excluded.version",params![ctx.account,ctx.region,env_path,profile_path,version])?;
            extensions::notify(db,ctx,&v,"ON_DEPLOYMENT_START")?;
            extensions::notify(db,ctx,&v,"ON_DEPLOYMENT_STEP")?;
            extensions::notify(db,ctx,&v,if v["State"] == "BAKING" {"ON_DEPLOYMENT_BAKING"} else {"ON_DEPLOYMENT_COMPLETE"})?;
            Ok(json_response(201, v))
        }
        ("GET", None) => Ok(json_response(
            200,
            page(
                list(db, ctx, &env_path)?,
                ctx,
                &format!("{env_path}/deployments"),
                "DeploymentNumber",
                q,
            )?,
        )),
        ("GET" | "DELETE", Some(number)) => {
            let number = number
                .parse::<i64>()
                .map_err(|_| invalid("Invalid deployment number"))?;
            let rows = list(db, ctx, &env_path)?;
            let mut v = rows
                .iter()
                .find(|v| v["DeploymentNumber"].as_i64() == Some(number))
                .cloned()
                .ok_or_else(missing)?;
            if *method == Method::DELETE {
                let completed = v["State"] == "COMPLETE";
                if header(headers, "allow-revert") != Some("true") || !active(&v) {
                    return Err(invalid(
                        "Deployment cannot be stopped in its current state; use AllowRevert",
                    ));
                }
                if completed {
                    let at =
                        chrono::DateTime::parse_from_rfc3339(v["CompletedAt"].as_str().unwrap())
                            .map_err(|_| Error::internal("Invalid completion time"))?;
                    if chrono::Utc::now() > at + chrono::Duration::hours(72) {
                        return Err(invalid(
                            "Completed deployments can only be reverted within 72 hours",
                        ));
                    }
                }
                let available: Vec<_> = rows
                    .iter()
                    .filter(|r| {
                        r["ConfigurationProfileId"] == v["ConfigurationProfileId"] && active(r)
                    })
                    .collect();
                if available
                    .last()
                    .is_none_or(|r| r["DeploymentNumber"].as_i64() != Some(number))
                {
                    return Err(invalid(
                        "A newer deployment is active for this configuration",
                    ));
                }
                let profile_path = path(
                    "configurationprofile",
                    app,
                    v["ConfigurationProfileId"].as_str().unwrap(),
                );
                extensions::check(db,ctx,&[app,&env_path,&profile_path],false)?;
                if !exposure::active(db, ctx, &env_path, &profile_path)?.is_empty() {
                    return Err(conflict("Stop active experiments before reverting this deployment"));
                }
                if let Some(previous) = available.iter().rev().nth(1) {
                    let version = required(previous, "ConfigurationVersion")?;
                    if previous["ConfigurationLocationUri"] == "hosted" {
                        versions::read(db,ctx,&profile_path,version).map_err(|e|if e.code=="ResourceNotFoundException"{invalid("The previous hosted configuration version is no longer available")}else{e})?;
                    }
                    db.execute("UPDATE appconfig_active SET version=?5 WHERE account=?1 AND region=?2 AND environment=?3 AND profile=?4",params![ctx.account,ctx.region,env_path,profile_path,version])?;
                } else {
                    db.execute("DELETE FROM appconfig_active WHERE account=?1 AND region=?2 AND environment=?3 AND profile=?4",params![ctx.account,ctx.region,env_path,profile_path])?;
                }
                v["State"] = json!(if completed { "REVERTED" } else { "ROLLED_BACK" });
                v["CompletedAt"] = json!(timestamp());
                v["PercentageComplete"] = json!(0.0);
                extensions::notify(db,ctx,&v,"ON_DEPLOYMENT_ROLLED_BACK")?;
            }
            db.execute("UPDATE appconfig_deployments SET document=?5 WHERE account=?1 AND region=?2 AND environment=?3 AND number=?4",params![ctx.account,ctx.region,env_path,number,v.to_string()])?;
            Ok(json_response(
                if *method == Method::DELETE { 202 } else { 200 },
                v,
            ))
        }
        _ => Err(Error::unsupported("AppConfig deployment method")),
    }
}

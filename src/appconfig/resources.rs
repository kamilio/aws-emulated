use super::*;

pub(super) fn builtin(name: &str) -> Option<Value> {
    let (duration, growth, bake, kind, description) = match name {
        "AppConfig.AllAtOnce" => (0, 100, 10, "LINEAR", "Quick"),
        "AppConfig.Linear50PercentEvery30Seconds" => (1, 50, 1, "LINEAR", "Test/Demo"),
        "AppConfig.Canary10Percent20Minutes" => (20, 10, 10, "EXPONENTIAL", "AWS Recommended"),
        _ => return None,
    };
    Some(
        json!({"Id":name,"Name":name,"Description":description,"DeploymentDurationInMinutes":duration,"GrowthFactor":growth,"FinalBakeTimeInMinutes":bake,"GrowthType":kind,"ReplicateTo":"NONE"}),
    )
}
pub(super) fn tag_map(value: &Value) -> Result<Value, Error> {
    let map = value
        .as_object()
        .ok_or_else(|| invalid("Tags must be an object"))?;
    if map.len() > 50
        || map.iter().any(|(k, v)| {
            k.is_empty() || k.len() > 128 || !v.as_str().is_some_and(|v| v.len() <= 256)
        })
    {
        return Err(invalid("Invalid tags"));
    }
    Ok(value.clone())
}
fn validate(kind: &str, v: &Value) -> Result<(), Error> {
    let name = required(v, "Name")?;
    if name.chars().count() > 64 {
        return Err(invalid("Name exceeds 64 characters"));
    }
    if let Some(d) = v.get("Description") {
        if !d.as_str().is_some_and(|s| s.chars().count() <= 1024) {
            return Err(invalid("Invalid Description"));
        }
    }
    if kind == "environment" {
        let monitors = v["Monitors"]
            .as_array()
            .filter(|v| v.len() <= 5)
            .ok_or_else(|| invalid("Monitors must contain at most five entries"))?;
        for m in monitors {
            let alarm = required(m, "AlarmArn")?;
            if alarm.len() > 2048 {
                return Err(invalid("AlarmArn is too long"));
            }
            if let Some(role) = m.get("AlarmRoleArn") {
                let s = role
                    .as_str()
                    .ok_or_else(|| invalid("Invalid AlarmRoleArn"))?;
                let p: Vec<_> = s.splitn(6, ':').collect();
                if p.len() != 6
                    || p[0] != "arn"
                    || !p[1].starts_with("aws")
                    || p[2] != "iam"
                    || !p[3].is_empty()
                    || p[4].len() != 12
                    || !p[4].bytes().all(|c| c.is_ascii_digit())
                    || !p[5].starts_with("role/")
                    || p[5].len() <= 5
                    || s.len() > 2048
                {
                    return Err(invalid("AlarmRoleArn must be an IAM role ARN"));
                }
            }
        }
    }
    if kind == "configurationprofile" {
        required(v, "LocationUri")?;
        if !matches!(
            v["Type"].as_str(),
            Some("AWS.Freeform" | "AWS.AppConfig.FeatureFlags")
        ) {
            return Err(invalid("Invalid configuration profile Type"));
        }
        super::validators::definition(v)?;
        if v.get("RetrievalRoleArn").is_some_and(|v| !v.is_string()) {
            return Err(invalid("Invalid RetrievalRoleArn"));
        }
    }
    if kind == "deploymentstrategy" {
        for key in ["DeploymentDurationInMinutes", "FinalBakeTimeInMinutes"] {
            if !v[key].as_u64().is_some_and(|v| v <= 1440) {
                return Err(invalid(format!("Invalid {key}")));
            }
        }
        if !v["GrowthFactor"]
            .as_f64()
            .is_some_and(|n| n > 0.0 && n <= 100.0)
        {
            return Err(invalid(
                "GrowthFactor must be greater than zero and at most 100",
            ));
        }
        if !matches!(v["GrowthType"].as_str(), Some("LINEAR" | "EXPONENTIAL"))
            || !matches!(v["ReplicateTo"].as_str(), Some("NONE" | "SSM_DOCUMENT"))
        {
            return Err(invalid("Invalid deployment strategy"));
        }
    }
    Ok(())
}
fn copy_fields(v: &mut Value, input: &Value, fields: &[&str]) {
    for field in fields {
        if let Some(value) = input.get(field) {
            v[*field] = value.clone();
        }
    }
}
pub(super) fn http(
    db: &Connection,
    ctx: &Context,
    method: &Method,
    kind: &str,
    parent: &str,
    identifier: Option<&str>,
    q: &Query,
    input: &Value,
) -> Result<Response, Error> {
    if input
        .get("KmsKeyIdentifier")
        .is_some_and(|v| v.as_str() != Some(""))
    {
        return Err(Error::unsupported("AppConfig KMS encryption"));
    }
    let fields: &[&str] = match kind {
        "application" => &["Name", "Description"],
        "environment" => &["Name", "Description", "Monitors"],
        "configurationprofile" => &["Name", "Description", "RetrievalRoleArn", "Validators"],
        "deploymentstrategy" => &[
            "Description",
            "DeploymentDurationInMinutes",
            "FinalBakeTimeInMinutes",
            "GrowthFactor",
            "GrowthType",
        ],
        _ => unreachable!(),
    };
    match (method.as_str(), identifier) {
        ("POST", None) => {
            let id = uuid::Uuid::new_v4().simple().to_string()[..7].to_owned();
            let mut v = json!({"Id":id,"Name":required(input,"Name")?});
            if !parent.is_empty() {
                v["ApplicationId"] = json!(parent.strip_prefix("application/").unwrap());
            }
            match kind {
                "environment" => {
                    v["State"] = json!("READY");
                    v["Monitors"] = json!([]);
                }
                "configurationprofile" => {
                    v["LocationUri"] = json!(required(input, "LocationUri")?);
                    v["Type"] = input.get("Type").cloned().unwrap_or(json!("AWS.Freeform"));
                }
                "deploymentstrategy" => {
                    v["DeploymentDurationInMinutes"] = json!(0);
                    v["FinalBakeTimeInMinutes"] = json!(0);
                    v["GrowthFactor"] = json!(100);
                    v["GrowthType"] = json!("LINEAR");
                    v["ReplicateTo"] = input.get("ReplicateTo").cloned().unwrap_or(json!("NONE"));
                }
                _ => {}
            }
            copy_fields(&mut v, input, fields);
            validate(kind, &v)?;
            let tags = tag_map(input.get("Tags").unwrap_or(&json!({})))?;
            db.execute("INSERT INTO appconfig_resources(account,region,path,parent,kind,document,tags) VALUES(?1,?2,?3,?4,?5,?6,?7)",params![ctx.account,ctx.region,path(kind,parent,&id),if parent.is_empty(){None}else{Some(parent)},kind,v.to_string(),tags.to_string()])?;
            if matches!(kind,"configurationprofile"|"environment") { settings::created(db,ctx,&path(kind,parent,&id))?; }
            if kind == "configurationprofile" { super::validators::bind(db, ctx, &path(kind, parent, &id), &v)?; }
            Ok(json_response(201, v))
        }
        ("GET", None) => {
            let mut all = rows(db, ctx, kind, parent)?;
            if kind == "deploymentstrategy" {
                for name in [
                    "AppConfig.AllAtOnce",
                    "AppConfig.Linear50PercentEvery30Seconds",
                    "AppConfig.Canary10Percent20Minutes",
                ] {
                    all.push(builtin(name).unwrap());
                }
            }
            Ok(json_response(
                200,
                page(all, ctx, &format!("{parent}/{kind}"), "Id", q)?,
            ))
        }
        ("GET", Some(name)) => Ok(json_response(200, resolve(db, ctx, kind, parent, name)?)),
        ("PATCH", Some(name)) => {
            let mut v = resolve(db, ctx, kind, parent, name)?;
            if kind == "deploymentstrategy" && builtin(id(&v)).is_some() {
                return Err(invalid("Predefined strategies cannot be updated"));
            }
            copy_fields(&mut v, input, fields);
            validate(kind, &v)?;
            save(db, ctx, &path(kind, parent, id(&v)), &v)?;
            if kind == "configurationprofile" { super::validators::bind(db, ctx, &path(kind, parent, id(&v)), &v)?; }
            Ok(json_response(200, v))
        }
        ("DELETE", Some(name)) => {
            if kind == "deploymentstrategy" && builtin(name).is_some() {
                return Err(invalid("Predefined strategies cannot be deleted"));
            }
            let v = match resolve(db, ctx, kind, parent, name) {
                Ok(v) => v,
                Err(e) if e.code == "ResourceNotFoundException" => return Ok(empty()),
                Err(e) => return Err(e),
            };
            if matches!(kind, "application" | "environment" | "configurationprofile") {
                let app = v["ApplicationId"].as_str().unwrap_or_else(|| id(&v));
                let active: bool = db.query_row(
                    "SELECT EXISTS(SELECT 1 FROM appconfig_runs
                     WHERE account=?1 AND region=?2 AND json_extract(document,'$.Status')='RUNNING'
                     AND json_extract(document,'$.ExperimentDefinitionSnapshot.ApplicationId')=?3
                     AND (?4 IS NULL OR json_extract(document,'$.ExperimentDefinitionSnapshot.EnvironmentId')=?4)
                     AND (?5 IS NULL OR json_extract(document,'$.ExperimentDefinitionSnapshot.ConfigurationProfileId')=?5))",
                    params![ctx.account, ctx.region, app, (kind == "environment").then(|| id(&v)),
                        (kind == "configurationprofile").then(|| id(&v))], |row| row.get(0))?;
                if active {
                    return Err(conflict("Stop the active experiment before deleting its resources"));
                }
            }
            db.execute(
                "DELETE FROM appconfig_resources WHERE account=?1 AND region=?2 AND path=?3",
                params![ctx.account, ctx.region, path(kind, parent, id(&v))],
            )?;
            Ok(empty())
        }
        _ => Err(Error::unsupported("AppConfig resource method")),
    }
}
pub(super) fn tags(
    db: &Connection,
    ctx: &Context,
    method: &Method,
    p: &[&str],
    q: &Query,
    input: &Value,
) -> Result<Response, Error> {
    let arn = p.get(1).ok_or_else(missing)?;
    let prefix = format!(
        "arn:{}:appconfig:{}:{}:",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    let key = arn.strip_prefix(&prefix).ok_or_else(missing)?;
    let deployment = key.rsplit_once("/deployment/");
    let run = key.rsplit_once("/experimentrun/");
    let extension = key.strip_prefix("extension/").and_then(|_| key.rsplit_once('/'));
    let raw: String = if let Some((extension, number)) = extension {
        db.query_row("SELECT tags FROM appconfig_extension_versions WHERE account=?1 AND region=?2 AND extension=?3 AND number=?4",params![ctx.account,ctx.region,extension,number],|r|r.get(0)).optional()?.ok_or_else(missing)?
    } else if let Some((environment, number)) = deployment {
        db.query_row("SELECT tags FROM appconfig_deployments WHERE account=?1 AND region=?2 AND environment=?3 AND number=?4",params![ctx.account,ctx.region,environment,number],|r|r.get(0)).optional()?.ok_or_else(missing)?
    } else if let Some((definition, number)) = run {
        db.query_row("SELECT tags FROM appconfig_runs WHERE account=?1 AND region=?2 AND definition=?3 AND run=?4",
            params![ctx.account,ctx.region,definition,number],|r|r.get(0)).optional()?.ok_or_else(missing)?
    } else {
        get(db, ctx, key)?;
        db.query_row(
            "SELECT tags FROM appconfig_resources WHERE account=?1 AND region=?2 AND path=?3",
            params![ctx.account, ctx.region, key],
            |r| r.get(0),
        )?
    };
    let mut tags: Value = serde_json::from_str(&raw)?;
    match method.as_str() {
        "GET" => return Ok(json_response(200, json!({"Tags":tags}))),
        "POST" => {
            let additions = tag_map(&input["Tags"])?;
            for (k, v) in additions.as_object().unwrap() {
                tags[k] = v.clone();
            }
            tag_map(&tags)?;
        }
        "DELETE" => {
            let keys: Vec<_> = q
                .iter()
                .filter(|(key, _)| key == "tagKeys")
                .map(|(_, v)| v)
                .collect();
            if keys.is_empty() {
                return Err(invalid("tagKeys is required"));
            }
            for key in keys {
                tags.as_object_mut().unwrap().remove(key);
            }
        }
        _ => return Err(Error::unsupported("AppConfig tags method")),
    }
    if let Some((extension, number)) = extension {
        db.execute("UPDATE appconfig_extension_versions SET tags=?5 WHERE account=?1 AND region=?2 AND extension=?3 AND number=?4",params![ctx.account,ctx.region,extension,number,tags.to_string()])?;
    } else if let Some((environment, number)) = deployment {
        db.execute("UPDATE appconfig_deployments SET tags=?5 WHERE account=?1 AND region=?2 AND environment=?3 AND number=?4",params![ctx.account,ctx.region,environment,number,tags.to_string()])?;
    } else if let Some((definition, number)) = run {
        db.execute("UPDATE appconfig_runs SET tags=?5 WHERE account=?1 AND region=?2 AND definition=?3 AND run=?4",
            params![ctx.account,ctx.region,definition,number,tags.to_string()])?;
    } else {
        db.execute(
            "UPDATE appconfig_resources SET tags=?4 WHERE account=?1 AND region=?2 AND path=?3",
            params![ctx.account, ctx.region, key, tags.to_string()],
        )?;
    }
    Ok(empty())
}

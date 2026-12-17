use super::*;
pub(super) fn read(
    db: &Connection,
    ctx: &Context,
    profile: &str,
    number: &str,
) -> Result<(Value, Vec<u8>), Error> {
    let found:Option<(String,Vec<u8>)>=db.query_row("SELECT document,content FROM appconfig_versions WHERE account=?1 AND region=?2 AND profile=?3 AND (number=?4 OR json_extract(document,'$.VersionLabel')=?5) ORDER BY number=?4 DESC LIMIT 1",params![ctx.account,ctx.region,profile,number.parse::<i64>().ok(),number],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    let (raw, content) = found.ok_or_else(missing)?;
    Ok((serde_json::from_str(&raw)?, content))
}
fn response(status: u16, v: &Value, content: Vec<u8>) -> Result<Response, Error> {
    let mut r = (StatusCode::from_u16(status).unwrap(), content).into_response();
    for (key, header) in [
        ("ApplicationId", "application-id"),
        ("ConfigurationProfileId", "configuration-profile-id"),
        ("VersionNumber", "version-number"),
        ("ContentType", "content-type"),
        ("Description", "description"),
        ("VersionLabel", "versionlabel"),
    ] {
        if let Some(value) = v.get(key) {
            let s = value
                .as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| value.to_string());
            r.headers_mut().insert(
                header,
                s.parse()
                    .map_err(|_| invalid(format!("Invalid {key} header")))?,
            );
        }
    }
    Ok(r)
}
pub(super) fn http(
    db: &Connection,
    ctx: &Context,
    method: &Method,
    app: &str,
    profile: &Value,
    number: Option<&str>,
    q: &Query,
    headers: &HeaderMap,
    body: &[u8],
) -> Result<Response, Error> {
    let profile_path = path("configurationprofile", app, id(profile));
    match (method.as_str(), number) {
        ("POST", None) => {
            if profile["LocationUri"] != "hosted" {
                return Err(invalid(
                    "Hosted versions require a hosted configuration profile",
                ));
            }
            if body.len() > 2 * 1024 * 1024 {
                return Err(invalid("Hosted configuration exceeds 2 MiB"));
            }
            let content_type = header(headers, "content-type")
                .filter(|v| !v.is_empty())
                .ok_or_else(|| invalid("Content-Type is required"))?;
            let latest:i64=db.query_row("SELECT sequence FROM appconfig_resources WHERE account=?1 AND region=?2 AND path=?3",params![ctx.account,ctx.region,profile_path],|r|r.get(0))?;
            if let Some(value) = header(headers, "latest-version-number") {
                if value
                    .parse::<i64>()
                    .map_err(|_| invalid("Invalid Latest-Version-Number"))?
                    != latest
                {
                    return Err(conflict(
                        "LatestVersionNumber does not match the latest version",
                    ));
                }
            }
            let number = latest + 1;
            let mut v = json!({"ApplicationId":profile["ApplicationId"],"ConfigurationProfileId":id(profile),"VersionNumber":number,"ContentType":content_type});
            if let Some(d) = header(headers, "description") {
                if d.len() > 1024 {
                    return Err(invalid("Description is too long"));
                }
                v["Description"] = json!(d);
            }
            if let Some(label) = header(headers, "versionlabel") {
                if label.is_empty() || label.len() > 64 || label.bytes().all(|c| c.is_ascii_digit())
                {
                    return Err(invalid(
                        "VersionLabel must have 1-64 characters and cannot contain only digits",
                    ));
                }
                if db.query_row("SELECT EXISTS(SELECT 1 FROM appconfig_versions WHERE account=?1 AND region=?2 AND profile=?3 AND json_extract(document,'$.VersionLabel')=?4)",params![ctx.account,ctx.region,profile_path,label],|r|r.get::<_,bool>(0))? {return Err(conflict("VersionLabel already exists"));}
                v["VersionLabel"] = json!(label);
            }
            extensions::check(db,ctx,&[app,&profile_path],true)?;
            let response = response(201, &v, body.to_vec())?;
            db.execute("INSERT INTO appconfig_versions(account,region,profile,number,document,content) VALUES(?1,?2,?3,?4,?5,?6)",params![ctx.account,ctx.region,profile_path,number,v.to_string(),body])?;
            db.execute("UPDATE appconfig_resources SET sequence=?4 WHERE account=?1 AND region=?2 AND path=?3",params![ctx.account,ctx.region,profile_path,number])?;
            Ok(response)
        }
        ("GET", Some(number)) => {
            let (v, body) = read(db, ctx, &profile_path, number)?;
            response(200, &v, body)
        }
        ("GET", None) => {
            let mut statement=db.prepare("SELECT document FROM appconfig_versions WHERE account=?1 AND region=?2 AND profile=?3 ORDER BY number")?;
            let mut rows = statement
                .query_map(params![ctx.account, ctx.region, profile_path], |r| {
                    r.get::<_, String>(0)
                })?
                .map(|v| Ok(serde_json::from_str(&v?)?))
                .collect::<Result<Vec<Value>, Error>>()?;
            if let Some(label) = query(q, "version_label") {
                rows.retain(|v| v["VersionLabel"].as_str() == Some(label));
            }
            Ok(json_response(
                200,
                page(
                    rows,
                    ctx,
                    &format!("{profile_path}/versions/{:?}", query(q, "version_label")),
                    "VersionNumber",
                    q,
                )?,
            ))
        }
        ("DELETE", Some(number)) => {
            let n = number
                .parse::<i64>()
                .map_err(|_| invalid("Invalid version number"))?;
            let in_use: bool = db.query_row(
                "SELECT EXISTS(SELECT 1 FROM appconfig_active a JOIN appconfig_runs r
                 ON r.account=a.account AND r.region=a.region
                 AND json_extract(r.document,'$.Status')='RUNNING'
                 AND json_extract(r.document,'$.ExperimentDefinitionSnapshot.ApplicationId')=?5
                 AND json_extract(r.document,'$.ExperimentDefinitionSnapshot.ConfigurationProfileId')=?6
                 AND a.environment=?7 || '/environment/' || json_extract(r.document,'$.ExperimentDefinitionSnapshot.EnvironmentId')
                 WHERE a.account=?1 AND a.region=?2 AND a.profile=?3 AND a.version=?4)",
                params![ctx.account, ctx.region, profile_path, n.to_string(), profile["ApplicationId"].as_str(), id(profile), app],
                |row| row.get(0),
            )?;
            if in_use {
                return Err(conflict("Stop active experiments before deleting the deployed version"));
            }
            db.execute("DELETE FROM appconfig_versions WHERE account=?1 AND region=?2 AND profile=?3 AND number=?4",params![ctx.account,ctx.region,profile_path,n])?;
            Ok(empty())
        }
        _ => Err(Error::unsupported("AppConfig hosted configuration method")),
    }
}

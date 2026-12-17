//! Colocated staging traffic selection with durable viewer sessions.
//! AWS propagation delays and edge response caching are not implemented.
use super::*;

pub(super) fn load(db: &Connection, ctx: &Context, id: &str) -> Result<(Value, String), Error> {
    let row:Option<(String,String)>=db.query_row("SELECT document,etag FROM cloudfront_continuous_deployment_policies WHERE partition=?1 AND account=?2 AND id=?3",params![ctx.partition(),ctx.account,id],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    let (raw, version) = row.ok_or_else(|| {
        error(
            "NoSuchContinuousDeploymentPolicy",
            "Policy does not exist",
            StatusCode::NOT_FOUND,
        )
    })?;
    Ok((serde_json::from_str(&raw)?, version))
}
fn staging(db: &Connection, ctx: &Context, config: &Value) -> Result<Value, Error> {
    let names = items(&config["StagingDistributionDnsNames"]);
    if names.len() != 1 {
        return Err(invalid("Exactly one staging distribution is required"));
    }
    let domain = names[0]
        .as_str()
        .ok_or_else(|| invalid("Invalid staging domain"))?;
    let id = domain
        .split('.')
        .next()
        .unwrap_or_default()
        .to_ascii_uppercase();
    let (doc, _) = control::load(db, ctx, &id)?;
    if doc["DomainName"] != names[0] || !boolean(&doc["DistributionConfig"]["Staging"])? {
        return Err(invalid("Invalid staging distribution"));
    }
    Ok(doc)
}
fn validate(db: &Connection, ctx: &Context, config: &Value, id: &str) -> Result<(), Error> {
    control::quantity(config)?;
    boolean(&config["Enabled"])?;
    staging(db, ctx, config)?;
    let used:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM cloudfront_continuous_deployment_policies WHERE partition=?1 AND account=?2 AND id!=?3 AND json_extract(document,'$.ContinuousDeploymentPolicyConfig.StagingDistributionDnsNames.Items[0]')=?4)",params![ctx.partition(),ctx.account,id,items(&config["StagingDistributionDnsNames"])[0].as_str()],|r|r.get(0))?;
    if used {
        return Err(error(
            "StagingDistributionInUse",
            "A policy already references this staging distribution",
            StatusCode::CONFLICT,
        ));
    }
    let traffic = &config["TrafficConfig"];
    match text(traffic, "Type") {
        "SingleHeader" => {
            if traffic.get("SingleWeightConfig").is_some() {
                return Err(invalid("Conflicting traffic configuration"));
            }
            let header = required(&traffic["SingleHeaderConfig"], "Header")?;
            if !header.starts_with("aws-cf-cd-")
                || header.parse::<axum::http::HeaderName>().is_err()
            {
                return Err(invalid("Header must start with aws-cf-cd-"));
            }
            required(&traffic["SingleHeaderConfig"], "Value")?
                .parse::<axum::http::HeaderValue>()
                .map_err(|_| invalid("Invalid header value"))?;
        }
        "SingleWeight" => {
            if traffic.get("SingleHeaderConfig").is_some() {
                return Err(invalid("Conflicting traffic configuration"));
            }
            let config = &traffic["SingleWeightConfig"];
            let weight = config["Weight"]
                .as_f64()
                .or_else(|| config["Weight"].as_str().and_then(|s| s.parse().ok()))
                .ok_or_else(|| invalid("Invalid weight"))?;
            if !(0.0..=0.15).contains(&weight) {
                return Err(invalid("Weight must be between 0 and 0.15"));
            }
            if let Some(sticky) = config.get("SessionStickinessConfig") {
                let idle = number(&sticky["IdleTTL"])
                    .filter(|n| (300..=3600).contains(n))
                    .ok_or_else(|| invalid("IdleTTL must be between 300 and 3600"))?;
                let maximum = number(&sticky["MaximumTTL"])
                    .filter(|n| (300..=3600).contains(n))
                    .ok_or_else(|| invalid("MaximumTTL must be between 300 and 3600"))?;
                if idle > maximum {
                    return Err(invalid("IdleTTL must not exceed MaximumTTL"));
                }
            }
        }
        _ => return Err(invalid("Invalid traffic Type")),
    }
    Ok(())
}
pub(super) fn association(
    db: &Connection,
    ctx: &Context,
    id: Option<&str>,
    config: &Value,
) -> Result<(), Error> {
    let policy = text(config, "ContinuousDeploymentPolicyId");
    let is_staging = config
        .get("Staging")
        .map(boolean)
        .transpose()?
        .unwrap_or(false);
    if is_staging && (!policy.is_empty() || !items(&config["Aliases"]).is_empty()) {
        return Err(invalid(
            "Staging distributions cannot have aliases or a deployment policy",
        ));
    }
    if policy.is_empty() {
        return Ok(());
    }
    let (doc, _) = load(db, ctx, policy)?;
    let stage = staging(db, ctx, &doc["ContinuousDeploymentPolicyConfig"])?;
    if id != Some(text(&stage, "_PrimaryDistributionId")) {
        return Err(invalid(
            "Policy staging distribution must be copied from this primary",
        ));
    }
    for other in control::all(db, ctx)? {
        if Some(text(&other, "Id")) != id
            && text(&other["DistributionConfig"], "ContinuousDeploymentPolicyId") == policy
        {
            return Err(error(
                "ContinuousDeploymentPolicyInUse",
                "Policy is already associated",
                StatusCode::CONFLICT,
            ));
        }
    }
    Ok(())
}
pub(super) fn disable(db: &Connection, ctx: &Context, id: &str) -> Result<(), Error> {
    let (mut doc, _) = load(db, ctx, id)?;
    doc["ContinuousDeploymentPolicyConfig"]["Enabled"] = json!(false);
    doc["LastModifiedTime"] = json!(now());
    db.execute("UPDATE cloudfront_continuous_deployment_policies SET document=?1,etag=?2 WHERE partition=?3 AND account=?4 AND id=?5",params![doc.to_string(),etag(),ctx.partition(),ctx.account,id])?;
    db.execute("DELETE FROM cloudfront_deployment_sessions WHERE partition=?1 AND account=?2 AND policy=?3",params![ctx.partition(),ctx.account,id])?;
    Ok(())
}
pub(super) fn deletion(db: &Connection, ctx: &Context, doc: &Value) -> Result<(), Error> {
    let used:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM cloudfront_continuous_deployment_policies WHERE partition=?1 AND account=?2 AND EXISTS(SELECT 1 FROM json_each(document,'$.ContinuousDeploymentPolicyConfig.StagingDistributionDnsNames.Items') WHERE value=?3))",params![ctx.partition(),ctx.account,text(doc,"DomainName")],|r|r.get(0))?;
    if used || !text(&doc["DistributionConfig"], "ContinuousDeploymentPolicyId").is_empty() {
        return Err(error(
            "ResourceInUse",
            "Remove continuous deployment associations before deleting",
            StatusCode::CONFLICT,
        ));
    }
    Ok(())
}
pub(super) fn select(
    db: &Connection,
    ctx: &Context,
    doc: &mut Value,
    headers: &HeaderMap,
) -> Result<(), Error> {
    if boolean(&doc["DistributionConfig"]["Staging"])? {
        return Err(error(
            "AccessDenied",
            "Staging distributions require routing through their primary",
            StatusCode::FORBIDDEN,
        ));
    }
    let id = text(&doc["DistributionConfig"], "ContinuousDeploymentPolicyId");
    if id.is_empty() || !boolean(&doc["DistributionConfig"]["Enabled"])? {
        return Ok(());
    }
    let (policy, _) = load(db, ctx, id)?;
    let config = &policy["ContinuousDeploymentPolicyConfig"];
    if !boolean(&config["Enabled"])? {
        return Ok(());
    }
    let traffic = &config["TrafficConfig"];
    let mut cookie = None;
    let selected = if text(traffic, "Type") == "SingleHeader" {
        headers
            .get(text(&traffic["SingleHeaderConfig"], "Header"))
            .and_then(|h| h.to_str().ok())
            == Some(text(&traffic["SingleHeaderConfig"], "Value"))
    } else {
        let weight = traffic["SingleWeightConfig"]["Weight"]
            .as_f64()
            .or_else(|| text(&traffic["SingleWeightConfig"], "Weight").parse().ok())
            .unwrap_or(0.0);
        let mut selected = ((uuid::Uuid::new_v4().as_u128() >> 96) as u32) as f64
            / (u32::MAX as f64 + 1.0)
            < weight;
        if let Some(sticky) = traffic["SingleWeightConfig"].get("SessionStickinessConfig") {
            let idle = number(&sticky["IdleTTL"]).unwrap_or(300) as i64;
            let maximum = number(&sticky["MaximumTTL"]).unwrap_or(300) as i64;
            let now = chrono::Utc::now().timestamp();
            db.execute("DELETE FROM cloudfront_deployment_sessions WHERE rowid IN (SELECT rowid FROM cloudfront_deployment_sessions WHERE partition=?1 AND account=?2 AND policy=?3 AND last_seen<=?4 ORDER BY last_seen LIMIT 100)",params![ctx.partition(),ctx.account,id,now-idle])?;
            let tokens: Vec<_> = headers
                .get_all("cookie")
                .iter()
                .filter_map(|v| v.to_str().ok())
                .flat_map(|v| v.split(';'))
                .filter_map(|v| v.trim().strip_prefix("aws-cf-cd-id="))
                .collect();
            let token = if tokens.len() == 1 { tokens[0] } else { "" };
            let session:Option<(i64,i64,bool)>=db.query_row("SELECT created,last_seen,staging FROM cloudfront_deployment_sessions WHERE partition=?1 AND account=?2 AND policy=?3 AND token=?4",params![ctx.partition(),ctx.account,id,token],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
            let (token, created) = if let Some((created, last_seen, choice)) =
                session.filter(|(created, last_seen, _)| {
                    now >= *created && now - *created < maximum && now - *last_seen < idle
                }) {
                selected = choice;
                if last_seen != now {
                    db.execute("UPDATE cloudfront_deployment_sessions SET last_seen=?5 WHERE partition=?1 AND account=?2 AND policy=?3 AND token=?4",params![ctx.partition(),ctx.account,id,token,now])?;
                }
                (token.to_owned(), created)
            } else {
                if session.is_some() {
                    db.execute("DELETE FROM cloudfront_deployment_sessions WHERE partition=?1 AND account=?2 AND policy=?3 AND token=?4",params![ctx.partition(),ctx.account,id,token])?;
                }
                let token = uuid::Uuid::new_v4().simple().to_string();
                db.execute("INSERT INTO cloudfront_deployment_sessions(partition,account,policy,token,created,last_seen,staging) VALUES(?1,?2,?3,?4,?5,?5,?6)",params![ctx.partition(),ctx.account,id,token,now,selected])?;
                (token, now)
            };
            cookie = Some(format!(
                "aws-cf-cd-id={token}; Path=/; Max-Age={}; HttpOnly; SameSite=Lax",
                idle.min(maximum - (now - created))
            ));
        }
        selected
    };
    if selected {
        let stage = staging(db, ctx, config)?;
        if boolean(&stage["DistributionConfig"]["Enabled"])? {
            *doc = stage;
        }
    }
    if let Some(cookie) = cookie {
        doc["_DeploymentCookie"] = json!(cookie);
    }
    Ok(())
}
pub(super) fn response(cookie: &str, https: bool, response: &mut Response) {
    if cookie.is_empty() {
        return;
    }
    let values: Vec<_> = response
        .headers()
        .get_all("set-cookie")
        .iter()
        .filter(|v| {
            !v.to_str()
                .unwrap_or_default()
                .trim_start()
                .starts_with("aws-cf-cd-id=")
        })
        .cloned()
        .collect();
    response.headers_mut().remove("set-cookie");
    for value in values {
        response.headers_mut().append("set-cookie", value);
    }
    let cookie = if https {
        format!("{cookie}; Secure")
    } else {
        cookie.to_owned()
    };
    response.headers_mut().append(
        "set-cookie",
        cookie.parse().expect("generated session cookie"),
    );
    response.headers_mut().insert(
        "cache-control",
        axum::http::HeaderValue::from_static("private, no-store"),
    );
}
pub(super) fn dispatch(
    db: &Connection,
    ctx: &Context,
    method: &Method,
    parts: &[&str],
    query: &Value,
    headers: &HeaderMap,
    input: Value,
) -> Result<Output, Error> {
    if parts.len() == 1 && method == Method::GET {
        let mut statement=db.prepare("SELECT document FROM cloudfront_continuous_deployment_policies WHERE partition=?1 AND account=?2 ORDER BY id")?;
        let rows = statement
            .query_map(params![ctx.partition(), ctx.account], |r| {
                r.get::<_, String>(0)
            })?
            .map(|r| Ok(serde_json::from_str::<Value>(&r?)?))
            .collect::<Result<Vec<_>, Error>>()?;
        let total = rows.len();
        let mut page = control::page(rows, query)?;
        page["Quantity"] = json!(total);
        if let Some(rows) = page["Items"].as_array_mut() {
            for row in rows {
                *row = json!({"ContinuousDeploymentPolicy":row.clone()});
            }
        }
        return Ok(Output::new("ContinuousDeploymentPolicyList", page));
    }
    if parts.len() == 1 && method == Method::POST {
        validate(db, ctx, &input, "")?;
        let id = identifier("P");
        let version = etag();
        let doc =
            json!({"Id":id,"LastModifiedTime":now(),"ContinuousDeploymentPolicyConfig":input});
        db.execute("INSERT INTO cloudfront_continuous_deployment_policies(partition,account,id,document,etag) VALUES(?1,?2,?3,?4,?5)",params![ctx.partition(),ctx.account,id,doc.to_string(),version])?;
        return Ok(Output::new("ContinuousDeploymentPolicy", doc)
            .version(version)
            .created(format!("/2020-05-31/continuous-deployment-policy/{id}")));
    }
    if parts.len() < 2 {
        return Err(Error::unsupported("Continuous deployment operation"));
    }
    let id = parts[1];
    let (mut doc, version) = load(db, ctx, id)?;
    match (method.as_str(), parts.len()) {
        ("GET", 2) => Ok(Output::new("ContinuousDeploymentPolicy", doc).version(version)),
        ("GET", 3) if parts[2] == "config" => Ok(Output::new(
            "ContinuousDeploymentPolicyConfig",
            doc["ContinuousDeploymentPolicyConfig"].clone(),
        )
        .version(version)),
        ("PUT", 2) => {
            control::check_match(headers, &version)?;
            validate(db, ctx, &input, id)?;
            doc["ContinuousDeploymentPolicyConfig"] = input;
            doc["LastModifiedTime"] = json!(now());
            // Associations cannot silently move to another primary's staging distribution.
            for primary in control::all(db, ctx)? {
                if text(
                    &primary["DistributionConfig"],
                    "ContinuousDeploymentPolicyId",
                ) == id
                    && text(
                        &staging(db, ctx, &doc["ContinuousDeploymentPolicyConfig"])?,
                        "_PrimaryDistributionId",
                    ) != text(&primary, "Id")
                {
                    return Err(invalid("Staging distribution belongs to another primary"));
                }
            }
            let version = etag();
            db.execute("UPDATE cloudfront_continuous_deployment_policies SET document=?1,etag=?2 WHERE partition=?3 AND account=?4 AND id=?5",params![doc.to_string(),version,ctx.partition(),ctx.account,id])?;
            db.execute("DELETE FROM cloudfront_deployment_sessions WHERE partition=?1 AND account=?2 AND policy=?3",params![ctx.partition(),ctx.account,id])?;
            Ok(Output::new("ContinuousDeploymentPolicy", doc).version(version))
        }
        ("DELETE", 2) => {
            control::check_match(headers, &version)?;
            if control::all(db, ctx)?
                .iter()
                .any(|d| text(&d["DistributionConfig"], "ContinuousDeploymentPolicyId") == id)
            {
                return Err(error(
                    "ContinuousDeploymentPolicyInUse",
                    "Policy is associated with a distribution",
                    StatusCode::CONFLICT,
                ));
            }
            db.execute("DELETE FROM cloudfront_continuous_deployment_policies WHERE partition=?1 AND account=?2 AND id=?3",params![ctx.partition(),ctx.account,id])?;
            let mut out = Output::new("", json!({}));
            out.status = StatusCode::NO_CONTENT;
            Ok(out)
        }
        _ => Err(Error::unsupported("Continuous deployment operation")),
    }
}

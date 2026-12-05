use super::*;
use crate::discovery::Discovery;
use base64::engine::general_purpose::STANDARD;
use std::time::Duration;

struct NoExternalSchemas;
impl jsonschema::Retrieve for NoExternalSchemas {
    fn retrieve(
        &self,
        _: &jsonschema::Uri<String>,
    ) -> Result<Value, Box<dyn std::error::Error + Send + Sync>> {
        Err("External schema references are not supported".into())
    }
}
fn schema(content: &str) -> Result<jsonschema::Validator, Error> {
    let document: Value =
        serde_json::from_str(content).map_err(|_| invalid("Invalid JSON Schema"))?;
    if !document.is_object()
        || document.get("$schema").is_some_and(|v| {
            !matches!(
                v.as_str(),
                Some(
                    "http://json-schema.org/draft-04/schema#"
                        | "https://json-schema.org/draft-04/schema#"
                )
            )
        })
    {
        return Err(invalid(
            "AppConfig inline validators require JSON Schema draft 4",
        ));
    }
    jsonschema::options()
        .with_draft(jsonschema::Draft::Draft4)
        .should_validate_formats(false)
        .with_retriever(NoExternalSchemas)
        .build(&document)
        .map_err(|_| invalid("Invalid or unresolved JSON Schema draft 4 validator"))
}
fn entries(profile: &Value) -> impl Iterator<Item = &Value> {
    profile["Validators"].as_array().into_iter().flatten()
}
pub(super) fn definition(profile: &Value) -> Result<(), Error> {
    if let Some(values) = profile.get("Validators") {
        let values = values
            .as_array()
            .filter(|v| v.len() <= 2)
            .ok_or_else(|| invalid("Validators must contain at most two entries"))?;
        for v in values {
            let content = required(v, "Content")?;
            if content.len() > 32768 {
                return Err(invalid("Validator Content exceeds 32768 bytes"));
            }
            match v["Type"].as_str() {
                Some("JSON_SCHEMA") => {
                    if profile["Type"] == "AWS.AppConfig.FeatureFlags" {
                        return Err(invalid(
                            "Feature flags do not accept JSON_SCHEMA validators",
                        ));
                    }
                    schema(content)?;
                }
                Some("LAMBDA") => {
                    let p: Vec<_> = content.split(':').collect();
                    if !matches!(p.len(), 7 | 8)
                        || p[0] != "arn"
                        || !p[1].starts_with("aws")
                        || p[2] != "lambda"
                        || p[3].is_empty()
                        || p[4].len() != 12
                        || !p[4].bytes().all(|c| c.is_ascii_digit())
                        || p[5] != "function"
                        || p[6].is_empty()
                        || p[6].len() > 64
                        || !p[6]
                            .bytes()
                            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_'))
                        || p.get(7).is_some_and(|q| {
                            q.is_empty()
                                || !q.bytes().all(|c| {
                                    c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_' | b'$')
                                })
                        })
                    {
                        return Err(invalid(
                            "LAMBDA validator Content must be a function ARN, optionally qualified",
                        ));
                    }
                }
                _ => return Err(invalid("Invalid validator Type")),
            }
        }
    }
    Ok(())
}
// Retain ownership for unchanged ARNs. Removing then adding a validator binds it anew.
pub(super) fn bind(
    db: &Connection,
    ctx: &Context,
    path: &str,
    profile: &Value,
) -> Result<(), Error> {
    let arns: Vec<_> = entries(profile)
        .filter(|v| v["Type"] == "LAMBDA")
        .map(|v| v["Content"].clone())
        .collect();
    db.execute("DELETE FROM appconfig_validator_owners WHERE account=?1 AND region=?2 AND profile=?3 AND arn NOT IN (SELECT value FROM json_each(?4))", params![ctx.account,ctx.region,path,json!(arns).to_string()])?;
    for arn in arns {
        db.execute("INSERT OR IGNORE INTO appconfig_validator_owners(account,region,profile,arn,local) VALUES(?1,?2,?3,?4,?5)", params![ctx.account,ctx.region,path,arn.as_str().unwrap(),cfg!(feature="lambda")])?;
    }
    Ok(())
}

#[derive(PartialEq)]
pub(super) struct Snapshot {
    profile: Value,
    version: Value,
    content: Vec<u8>,
    resources: Value,
    local: Vec<bool>,
}
impl Snapshot {
    pub(super) fn schemas(&self) -> Result<(), Error> {
        for validator in entries(&self.profile).filter(|v| v["Type"] == "JSON_SCHEMA") {
            let document: Value = serde_json::from_slice(&self.content)
                .map_err(|_| invalid("Configuration content is not valid JSON"))?;
            if !schema(required(validator, "Content")?)?.is_valid(&document) {
                return Err(invalid(
                    "Configuration does not satisfy its JSON_SCHEMA validator",
                ));
            }
        }
        Ok(())
    }
    pub(super) fn synchronous(&self) -> Result<(), Error> {
        self.schemas()?;
        if entries(&self.profile).any(|v| v["Type"] == "LAMBDA") {
            return Err(Error::unsupported(
                "Lambda validators require AppConfig http_discovered",
            ));
        }
        Ok(())
    }
    pub(super) async fn run(
        &self,
        store: &Store,
        ctx: &Context,
        services: Option<&Discovery>,
        #[cfg(feature = "lambda")] runtimes: Option<&std::sync::Arc<crate::lambda::Runtimes>>,
    ) -> Result<(), Error> {
        self.schemas()?;
        for (validator, local) in entries(&self.profile)
            .filter(|v| v["Type"] == "LAMBDA")
            .zip(&self.local)
        {
            let arn = required(validator, "Content")?;
            let prefix = format!(
                "arn:{}:lambda:{}:{}:function:",
                ctx.partition(),
                ctx.region,
                ctx.account
            );
            if !arn.starts_with(&prefix) {
                return Err(invalid(
                    "Lambda validators must belong to the same account and region",
                ));
            }
            let payload = json!({"applicationId":self.profile["ApplicationId"],"configurationProfileId":self.profile["Id"],"configurationVersion":self.version["VersionNumber"].to_string(),"content":STANDARD.encode(&self.content),"uri":self.profile["LocationUri"]});
            let invocation = async {
                if *local {
                    #[cfg(feature = "lambda")]
                    {
                        let runtimes = runtimes.ok_or_else(|| {
                            Error::new(
                                "ServiceDisabled",
                                "Local Lambda validator runtime is unavailable",
                            )
                        })?;
                        let prepared = crate::lambda::ServiceInvocation::prepare(
                            &*store.lock()?,
                            ctx,
                            &json!({"FunctionName":arn,"Payload":payload}),
                            None,
                        )
                        .map_err(|_| invalid("Lambda validator function is unavailable"))?;
                        let runtimes = runtimes.clone();
                        // A timed-out validation must not cancel an already accepted Lambda execution.
                        let result = tokio::spawn(async move {
                            prepared
                                .invoke_response(&runtimes, &uuid::Uuid::new_v4().to_string())
                                .await
                        })
                        .await
                        .map_err(|_| invalid("Lambda validator invocation failed"))?
                        .map_err(|_| invalid("Lambda validator invocation failed"))?;
                        if result.get("FunctionError").is_some() {
                            return Err(invalid("Lambda validator rejected the configuration"));
                        }
                        return Ok(());
                    }
                    #[cfg(not(feature = "lambda"))]
                    {
                        let _ = store;
                        return Err(Error::new(
                            "ServiceDisabled",
                            "The profile's local Lambda module is unavailable",
                        ));
                    }
                }
                let services = services.ok_or_else(|| {
                    Error::new(
                        "ServiceDisabled",
                        "Lambda validator discovery is unavailable",
                    )
                })?;
                let mut url = services.endpoint("lambda")?;
                url.path_segments_mut()
                    .map_err(|_| Error::internal("Invalid Lambda endpoint"))?
                    .clear()
                    .extend(["2015-03-31", "functions", arn, "invocations"]);
                let response = reqwest::Client::builder().no_proxy().redirect(reqwest::redirect::Policy::none())
                    .connect_timeout(Duration::from_secs(2)).timeout(Duration::from_secs(15)).build()
                    .map_err(|e| Error::internal(e.to_string()))?
                    .post(url).header("authorization",format!("AWS4-HMAC-SHA256 Credential={}/19700101/{}/lambda/aws4_request, SignedHeaders=host, Signature=local",ctx.account,ctx.region))
                    .header("x-amz-invocation-type","RequestResponse").json(&payload).send().await
                    .map_err(|_| invalid("Lambda validator invocation failed"))?;
                if response.status() != StatusCode::OK
                    || response.headers().contains_key("x-amz-function-error")
                {
                    return Err(invalid(
                        "Lambda validator rejected the configuration or could not be invoked",
                    ));
                }
                Ok(())
            };
            tokio::time::timeout(Duration::from_secs(15), invocation)
                .await
                .map_err(|_| {
                    invalid("Lambda validator exceeded the 15 second validation limit")
                })??;
        }
        Ok(())
    }
}

pub(super) fn prepare(
    db: &Connection,
    ctx: &Context,
    method: &Method,
    p: &[&str],
    q: &Query,
    body: &[u8],
) -> Result<Option<Snapshot>, Error> {
    if *method != Method::POST
        || p.len() != 5
        || p[0] != "applications"
        || !matches!(
            (p[2], p[4]),
            ("configurationprofiles", "validators") | ("environments", "deployments")
        )
    {
        return Ok(None);
    }
    let application = resolve(db, ctx, "application", "", p[1])?;
    let app = path("application", "", id(&application));
    let (profile, requested, resources) = if p[2] == "configurationprofiles" {
        let profile = resolve(db, ctx, "configurationprofile", &app, p[3])?;
        let version = query(q, "configuration_version")
            .filter(|v| !v.is_empty() && v.len() <= 1024)
            .ok_or_else(|| {
                invalid("configuration_version is required and must not exceed 1024 bytes")
            })?;
        (profile, version.to_owned(), json!([application]))
    } else {
        let input = input(body)?;
        deployments::validate_input(&input)?;
        let environment = resolve(db, ctx, "environment", &app, p[3])?;
        let strategy = resolve(
            db,
            ctx,
            "deploymentstrategy",
            "",
            required(&input, "DeploymentStrategyId")?,
        )?;
        let profile = resolve(
            db,
            ctx,
            "configurationprofile",
            &app,
            required(&input, "ConfigurationProfileId")?,
        )?;
        (
            profile,
            required(&input, "ConfigurationVersion")?.to_owned(),
            json!([application, environment, strategy]),
        )
    };
    if profile["LocationUri"] != "hosted" {
        if p[2] == "configurationprofiles" || entries(&profile).next().is_some() {
            return Err(Error::unsupported("AppConfig external-source validation"));
        }
        // Preserve existing external-profile metadata deployments when no validators are set.
        return Ok(Some(Snapshot {
            profile,
            version: json!(requested),
            content: vec![],
            resources,
            local: vec![],
        }));
    }
    let profile_path = path("configurationprofile", &app, id(&profile));
    let (version, content) = versions::read(db, ctx, &profile_path, &requested)?;
    let local = entries(&profile).filter(|v|v["Type"] == "LAMBDA").map(|v| {
        db.query_row("SELECT local FROM appconfig_validator_owners WHERE account=?1 AND region=?2 AND profile=?3 AND arn=?4",params![ctx.account,ctx.region,profile_path,required(v,"Content")?],|r|r.get::<_,bool>(0)).map_err(Error::from)
    }).collect::<Result<Vec<_>,_>>()?;
    Ok(Some(Snapshot {
        profile,
        version,
        content,
        resources,
        local,
    }))
}

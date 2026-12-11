use super::*;
use std::collections::BTreeSet;

/// Dropping a runtime makes its durable STS ownership record eligible for release.
pub(super) struct Lease {
    token: String,
    active: Arc<StdMutex<BTreeSet<String>>>,
    pub expires: i64,
}
impl Drop for Lease {
    fn drop(&mut self) {
        self.active
            .lock()
            .expect("Lambda credential leases")
            .remove(&self.token);
    }
}

fn disabled(message: &str) -> Error {
    Error::new("ServiceDisabled", message)
}
fn denied() -> Error {
    Error::new(
        "AccessDeniedException",
        "Lambda execution-role credentials are unavailable",
    )
}
fn table(db: &Connection, name: &str) -> Result<bool, Error> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name=?1)",
        [name],
        |r| r.get(0),
    )?)
}
pub(in crate::lambda) fn current(db: &Connection, ctx: &Context, config: &Value) -> Result<(), Error> {
    let found: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM lambda_functions WHERE account=?1 AND region=?2 AND name=?3 AND version=?4 AND json_extract(configuration,'$.RevisionId')=?5)", params![ctx.account,ctx.region,config["FunctionName"].as_str(),config["Version"].as_str(),config["RevisionId"].as_str()], |r|r.get(0))?;
    if !found {
        return Err(conflict(
            "Function changed while preparing execution credentials",
        ));
    }
    Ok(())
}
fn local_role(db: &Connection, ctx: &Context, arn: &str) -> Result<Option<Value>, Error> {
    if !table(db, "iam_resources")? {
        return Ok(None);
    }
    let raw: Option<String> = db.query_row("SELECT document FROM iam_resources WHERE account=?1 AND partition=?2 AND kind='Role' AND json_extract(document,'$.Arn')=?3",params![ctx.account,ctx.partition(),arn],|r|r.get(0)).optional()?;
    raw.map(|v| serde_json::from_str(&v).map_err(Error::from))
        .transpose()
}

impl Runtimes {
    async fn issuer(
        &self,
        ctx: &Context,
        source: &str,
        action: &str,
        input: &Value,
    ) -> Result<Value, Error> {
        if source == "local" {
            #[cfg(feature = "sts")]
            return crate::sts::lambda_credentials(
                &self.store,
                ctx,
                action,
                input,
                #[cfg(feature = "discovery")]
                self.services.as_ref(),
            )
            .await;
            #[cfg(not(feature = "sts"))]
            return Err(disabled(
                "Restore the local STS module for this execution role",
            ));
        }
        if source != "sts" {
            return Err(Error::internal("Invalid Lambda credential issuer"));
        }
        #[cfg(feature = "discovery")]
        return self
            .services
            .as_ref()
            .ok_or_else(|| disabled("Execution role requires STS discovery"))?
            .json(ctx, "sts", &format!("AwsEmulatedSts.{action}"), input)
            .await;
        #[cfg(not(feature = "discovery"))]
        {
            let _ = (ctx, action, input);
            Err(disabled("Execution role requires STS discovery"))
        }
    }

    pub(super) async fn execution_credentials(
        &self,
        ctx: &Context,
        config: &Value,
        token: &str,
        env: &mut BTreeMap<String, String>,
    ) -> Result<Option<Lease>, Error> {
        let arn = required(config, "Role")?;
        let name = required(config, "FunctionName")?;
        let version = required(config, "Version")?;
        let source = {
            let db = self.store.lock()?;
            current(&db, ctx, config)?;
            let saved:Option<(String,String)>=db.query_row("SELECT role,source FROM lambda_execution_roles WHERE account=?1 AND region=?2 AND name=?3 AND version=?4",params![ctx.account,ctx.region,name,version],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
            if let Some((_, source)) = saved.filter(|(role, _)| role == arn) {
                source
            } else {
                let source = if table(&db, "iam_resources")? {
                    "local"
                } else {
                    #[cfg(feature = "discovery")]
                    {
                        let Some(services) = &self.services else {
                            return Ok(None);
                        };
                        match services.endpoint("iam") {
                            Ok(_) => "iam",
                            Err(e) if e.code == "ServiceDisabled" => return Ok(None),
                            Err(e) => return Err(e),
                        }
                    }
                    #[cfg(not(feature = "discovery"))]
                    return Ok(None);
                };
                db.execute("INSERT INTO lambda_execution_roles(account,region,name,version,role,source) VALUES(?1,?2,?3,?4,?5,?6) ON CONFLICT(account,region,name,version) DO UPDATE SET role=excluded.role,source=excluded.source,issuer=NULL,role_id=NULL",params![ctx.account,ctx.region,name,version,arn,source])?;
                source.to_owned()
            }
        };
        let remote_role = if source == "iam" {
            #[cfg(feature = "discovery")]
            {
                let services = self
                    .services
                    .as_ref()
                    .ok_or_else(|| disabled("Execution role requires IAM discovery"))?;
                match services
                    .query(
                        ctx,
                        "iam",
                        &[
                            ("Action", "GetRole"),
                            ("Version", "2010-05-08"),
                            ("RoleName", arn.rsplit('/').next().expect("role name")),
                        ],
                    )
                    .await
                {
                    Ok(raw) => {
                        let document = roxmltree::Document::parse(&raw)
                            .map_err(|_| Error::internal("Invalid execution-role response"))?;
                        let role = document
                            .descendants()
                            .find(|n| n.has_tag_name("Role"))
                            .ok_or_else(denied)?;
                        let field = |name| {
                            role.children()
                                .find(|n| n.has_tag_name(name))
                                .and_then(|n| n.text())
                                .ok_or_else(denied)
                        };
                        if field("Arn")? != arn {
                            return Err(denied());
                        }
                        Some(json!({"Arn":arn,"RoleId":field("RoleId")?}))
                    }
                    Err(e) if e.code == "NoSuchEntity" => None,
                    Err(e) => return Err(e),
                }
            }
            #[cfg(not(feature = "discovery"))]
            return Err(disabled("Execution role requires IAM discovery"));
        } else if source == "local" {
            None
        } else {
            return Err(Error::internal("Invalid execution-role owner"));
        };
        let (issuer, role_id) = {
            let mut db = self.store.lock()?;
            let tx = db.transaction()?;
            current(&tx, ctx, config)?;
            let (saved_role,saved_source,saved_id,saved_issuer):(String,String,Option<String>,Option<String>)=tx.query_row("SELECT role,source,role_id,issuer FROM lambda_execution_roles WHERE account=?1 AND region=?2 AND name=?3 AND version=?4",params![ctx.account,ctx.region,name,version],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?)))?;
            if saved_role != arn || saved_source != source {
                return Err(conflict("Execution role changed"));
            }
            let role = if source == "local" {
                local_role(&tx, ctx, arn)?
            } else {
                remote_role
            };
            let Some(role) = role else {
                if saved_id.is_some() {
                    return Err(denied());
                }
                // Floci keeps placeholder credentials for unknown development roles.
                return Ok(None);
            };
            let id = required(&role, "RoleId")?;
            if id.is_empty()
                || id.len() > 128
                || !id.bytes().all(|c| c.is_ascii_alphanumeric())
                || saved_id.as_deref().is_some_and(|saved| saved != id)
            {
                return Err(denied());
            }
            let issuer = match saved_issuer {
                Some(value) => value,
                None => {
                    if table(&tx, "sts_remote_roles")? {
                        "local".into()
                    } else {
                        "sts".into()
                    }
                }
            };
            tx.execute("UPDATE lambda_execution_roles SET role_id=?5,issuer=?6 WHERE account=?1 AND region=?2 AND name=?3 AND version=?4",params![ctx.account,ctx.region,name,version,id,issuer])?;
            tx.commit()?;
            (issuer, id.to_owned())
        };
        let mut lease = Lease {
            token: token.into(),
            active: self.credential_leases.clone(),
            expires: 0,
        };
        lease
            .active
            .lock()
            .expect("Lambda credential leases")
            .insert(token.into());
        let request = json!({"FunctionArn":function_arn(ctx,name,version),"RuntimeId":token,"RoleArn":arn,"RoleId":role_id,"RemoteRole":source=="iam" || issuer=="sts"});
        self.store.lock()?.execute("INSERT INTO lambda_runtime_credentials(token,account,region,endpoint,source,request) VALUES(?1,?2,?3,?4,?5,?6)",params![token,ctx.account,ctx.region,ctx.endpoint,issuer,request.to_string()])?;
        let response = self
            .issuer(ctx, &issuer, "GetLambdaRuntimeCredentials", &request)
            .await?;
        if ["FunctionArn", "RuntimeId", "RoleArn", "RoleId"]
            .iter()
            .any(|field| response[*field] != request[*field])
        {
            return Err(denied());
        }
        let creds = &response["Credentials"];
        let expiry = chrono::DateTime::parse_from_rfc3339(required(creds, "Expiration")?)
            .map_err(|_| denied())?
            .timestamp();
        let now = chrono::Utc::now().timestamp();
        if expiry <= now + config["Timeout"].as_i64().unwrap_or(900) + 60 || expiry > now + 21660 {
            return Err(denied());
        }
        for field in ["AccessKeyId", "SecretAccessKey", "SessionToken"] {
            required(creds, field)?;
        }
        if !required(creds, "AccessKeyId")?.starts_with("ASIA") {
            return Err(denied());
        }
        current(&*self.store.lock()?, ctx, config)?;
        for (key, field) in [
            ("AWS_ACCESS_KEY_ID", "AccessKeyId"),
            ("AWS_SECRET_ACCESS_KEY", "SecretAccessKey"),
            ("AWS_SESSION_TOKEN", "SessionToken"),
        ] {
            env.insert(key.into(), required(creds, field)?.into());
        }
        lease.expires = expiry;
        Ok(Some(lease))
    }

    /// Revoke credentials for stopped, failed or interrupted runtimes; retry after owner outages.
    pub async fn release_runtime_credentials(&self) -> Result<(), Error> {
        let pending = {
            let active = self
                .credential_leases
                .lock()
                .expect("Lambda credential leases");
            let db = self.store.lock()?;
            let mut query=db.prepare("SELECT token,account,region,endpoint,source,request FROM lambda_runtime_credentials")?;
            query
                .query_map([], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, String>(3)?,
                        r.get::<_, String>(4)?,
                        r.get::<_, String>(5)?,
                    ))
                })?
                .filter_map(|row| match row {
                    Ok(row) if active.contains(&row.0) => None,
                    other => Some(other),
                })
                .collect::<Result<Vec<_>, _>>()?
        };
        let mut failure = None;
        for (token, account, region, endpoint, source, raw) in pending {
            let result: Result<(), Error> = async {
                let ctx = Context {
                    account,
                    region,
                    endpoint,
                    identity: None,
                    access_key: String::new(),
                };
                let request: Value = serde_json::from_str(&raw)?;
                self.issuer(
                    &ctx,
                    &source,
                    "ReleaseLambdaRuntimeCredentials",
                    &json!({"FunctionArn":request["FunctionArn"],"RuntimeId":token}),
                )
                .await?;
                self.store.lock()?.execute(
                    "DELETE FROM lambda_runtime_credentials WHERE token=?1",
                    [token],
                )?;
                Ok(())
            }
            .await;
            if let Err(error) = result {
                failure.get_or_insert(error);
            }
        }
        failure.map_or(Ok(()), Err)
    }
}

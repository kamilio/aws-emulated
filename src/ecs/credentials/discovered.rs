use super::*;

impl Tasks {
    /// Validate role ownership and reserve networks before task admission.
    pub(crate) async fn prepare_run(
        &self,
        ctx: &Context,
        input: &Value,
    ) -> Result<Option<PreparedRun>, Error> {
        if !input.is_object() {
            return Err(invalid("Expected a JSON object"));
        }
        let mut plan = {
            let db = self.store.lock()?;
            let cluster = cluster(
                &db,
                ctx,
                input
                    .get("cluster")
                    .map_or(Ok("default"), |_| required(input, "cluster"))?,
            )?;
            let cluster_arn = required(&cluster, "clusterArn")?;
            // Admission itself validates the token and returns the original tasks.
            // Replays never depend on IAM, STS or the original definition surviving.
            if let Some(token) = input["clientToken"].as_str() {
                if db.query_row("SELECT EXISTS(SELECT 1 FROM ecs_requests WHERE account=?1 AND region=?2 AND cluster=?3 AND token=?4 AND expires>?5)", params![ctx.account,ctx.region,cluster_arn,token,now()], |r| r.get::<_,bool>(0))? {
                    return Ok(None);
                }
            }
            let definition = definitions::load(&db, ctx, required(input, "taskDefinition")?)?;
            let role = definition["taskRoleArn"].as_str().unwrap_or("");
            let source = if role.is_empty() {
                "local".to_owned()
            } else {
                source(&db, &definition)?
            };
            let remote_network = definition["networkMode"] == "awsvpc"
                && network::source(&db, &definition)? == "ec2";
            if source == "local" && !remote_network {
                return Ok(None);
            }
            let count = input
                .get("count")
                .map_or(Some(1), Value::as_u64)
                .filter(|v| (1..=10).contains(v))
                .ok_or_else(|| invalid("count must be between 1 and 10"))?;
            let tasks = (0..count)
                .map(|_| {
                    arn(
                        ctx,
                        "task",
                        &format!(
                            "{}/{}",
                            cluster["clusterName"].as_str().expect("cluster name"),
                            uuid::Uuid::new_v4().simple()
                        ),
                    )
                })
                .collect();
            PreparedRun {
                definition: required(&definition, "taskDefinitionArn")?.into(),
                cluster: cluster_arn.into(),
                tasks,
                networks: remote_network.then_some(Value::Null),
                network_guard: None,
                source,
                role: role.into(),
                role_id: String::new(),
            }
        };
        if plan.source != "local" {
            let role = issuer(
                self,
                ctx,
                &plan.source,
                "ValidateEcsTaskRole",
                &json!({"RoleArn":plan.role,"TaskArns":plan.tasks}),
            )
            .await?;
            plan.role_id = required(&role, "RoleId")?.into();
        }
        if plan.networks.is_some() {
            let guard = self.network_operations.clone().lock_owned().await;
            // Another request with this token may have committed while waiting
            // for network preparation. Let admission replay/conflict handling decide.
            if let Some(token) = input["clientToken"].as_str() {
                if self.store.lock()?.query_row("SELECT EXISTS(SELECT 1 FROM ecs_requests WHERE account=?1 AND region=?2 AND cluster=?3 AND token=?4 AND expires>?5)",params![ctx.account,ctx.region,plan.cluster,token,now()],|r|r.get::<_,bool>(0))? { return Ok(None); }
            }
            plan.networks = Some(network::acquire(self, ctx, input, &plan.tasks).await?);
            plan.network_guard = Some(guard);
        }
        Ok(Some(plan))
    }

    /// Serve both local and independently issued SDK container credentials.
    pub async fn credentials_request_discovered(
        &self,
        method: &Method,
        uri: &Uri,
        headers: &HeaderMap,
    ) -> Option<Response> {
        let id = uri.path().strip_prefix(PREFIX)?;
        let result = if method == Method::GET {
            self.discovered_credentials(
                id,
                headers
                    .get("authorization")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or_default(),
            )
            .await
        } else {
            Err(Error::new(
                "InvalidRequest",
                "Credential requests must use GET",
            ))
        };
        Some(response(result))
    }

    pub(super) async fn discovered_credentials(
        &self,
        id: &str,
        token: &str,
    ) -> Result<Value, Error> {
        let (ctx, task, internal) = lookup(&*self.store.lock()?, id, token)?;
        let saved = &internal["credentials"];
        let Some(source) = saved["source"].as_str() else {
            return self.credentials(id, token);
        };
        let output = issuer(
            self,
            &ctx,
            source,
            "GetEcsTaskCredentials",
            &json!({"RoleArn":saved["role"],"RoleId":saved["roleId"],"TaskArn":task["taskArn"]}),
        )
        .await?;
        if output["RoleArn"] != saved["role"] || output["RoleId"] != saved["roleId"] {
            return Err(denied());
        }
        // StopTask can finish while IAM/STS is responding. Never hand credentials
        // back to a stopped task; the durable release worker revokes the session.
        let (_, _, fresh) = lookup(&*self.store.lock()?, id, token)?;
        for field in ["source", "role", "roleId"] {
            if fresh["credentials"][field] != saved[field] {
                return Err(denied());
            }
        }
        let value = &output["Credentials"];
        for field in [
            "AccessKeyId",
            "SecretAccessKey",
            "SessionToken",
            "Expiration",
        ] {
            required(value, field)?;
        }
        Ok(
            json!({"RoleArn":saved["role"],"AccessKeyId":value["AccessKeyId"],"SecretAccessKey":value["SecretAccessKey"],"Token":value["SessionToken"],"Expiration":value["Expiration"]}),
        )
    }
}

async fn issuer(
    tasks: &Tasks,
    ctx: &Context,
    source: &str,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if source == "sts-local" {
        #[cfg(feature = "sts")]
        return crate::sts::ecs_credentials(
            &tasks.store,
            ctx,
            action,
            input,
            tasks.discovered.as_ref(),
        )
        .await;
        #[cfg(not(feature = "sts"))]
        return Err(Error::new(
            "ServiceDisabled",
            "Restore the local STS module for this task role",
        ));
    }
    if source != "sts" {
        return Err(Error::internal("Invalid ECS credential issuer"));
    }
    let services = tasks.discovered.as_ref().ok_or_else(|| {
        Error::new(
            "ServiceDisabled",
            "This task role requires STS service discovery",
        )
    })?;
    services
        .json(ctx, "sts", &format!("AwsEmulatedSts.{action}"), input)
        .await
}

pub(in crate::ecs) async fn release_stopped(tasks: &Tasks) -> Result<(), Error> {
    let rows = {
        let db = tasks.store.lock()?;
        let mut stmt = db.prepare("SELECT account,region,arn,json_extract(internal,'$.credentials.source') FROM ecs_tasks WHERE json_extract(document,'$.lastStatus')='STOPPED' AND json_type(internal,'$.credentials.source')='text' AND coalesce(json_extract(internal,'$.credentials.released'),0)=0")?;
        stmt.query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    for (account, region, arn, source) in rows {
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        let result = async {
            issuer(tasks,&ctx,&source,"ReleaseEcsTaskCredentials",&json!({"TaskArn":arn})).await?;
            tasks.store.lock()?.execute("UPDATE ecs_tasks SET internal=json_set(internal,'$.credentials.released',json('true')) WHERE arn=?1",[&arn])?;
            Ok::<_,Error>(())
        }.await;
        if let Err(error) = result {
            tracing::warn!(%arn,%error,"ECS credential revocation will retry");
        }
    }
    Ok(())
}

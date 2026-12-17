use super::*;

pub(super) fn validate(container: &Value) -> Result<(), Error> {
    let Some(values) = container.get("secrets") else {
        return Ok(());
    };
    for secret in values
        .as_array()
        .ok_or_else(|| invalid("secrets must be a list"))?
    {
        let name = required(secret, "name")?;
        if name.contains(['=', '\0']) {
            return Err(invalid("Invalid secret environment variable name"));
        }
        if required(secret, "valueFrom")?.contains('\0') {
            return Err(invalid("Invalid secret reference"));
        }
    }
    Ok(())
}

fn service(reference: &str) -> &'static str {
    if reference.starts_with("arn:") && reference.split(':').nth(2) == Some("secretsmanager") {
        "secretsmanager"
    } else {
        "ssm"
    }
}

pub(super) fn bind(db: &Connection, definition: &Value) -> Result<(), Error> {
    let mut owners = json!({});
    for container in definition["containerDefinitions"]
        .as_array()
        .into_iter()
        .flatten()
    {
        for secret in container["secrets"].as_array().into_iter().flatten() {
            let service = service(required(secret, "valueFrom")?);
            let table = if service == "ssm" {
                "ssm_parameters"
            } else {
                "secrets"
            };
            let local: bool = db.query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name=?1)",
                [table],
                |r| r.get(0),
            )?;
            owners[service] = json!(!local);
        }
    }
    db.execute(
        "UPDATE ecs_task_definitions SET secret_sources=?1 WHERE arn=?2",
        params![
            owners.to_string(),
            required(definition, "taskDefinitionArn")?
        ],
    )?;
    Ok(())
}

fn owners(db: &Connection, arn: &str) -> Result<Value, Error> {
    let saved: String = db.query_row(
        "SELECT secret_sources FROM ecs_task_definitions WHERE arn=?1",
        [arn],
        |r| r.get(0),
    )?;
    Ok(serde_json::from_str(&saved)?)
}

fn available(reference: &str, remote: bool, discovery: bool) -> Result<(), Error> {
    let service = service(reference);
    if remote {
        if discovery {
            return Ok(());
        }
        return Err(Error::new(
            "TaskSecretModuleUnavailable",
            format!("Independent ECS {service} secrets require service discovery"),
        ));
    }
    if (service == "secretsmanager" && !cfg!(feature = "secretsmanager"))
        || (service == "ssm" && !cfg!(feature = "ssm"))
    {
        return Err(Error::new(
            "TaskSecretModuleUnavailable",
            format!("ECS secret injection requires the {service} module"),
        ));
    }
    if reference.starts_with("/aws/reference/secretsmanager/")
        && !cfg!(feature = "secretsmanager")
        && !discovery
    {
        return Err(Error::new(
            "TaskSecretModuleUnavailable",
            "ECS SSM secret references require the secretsmanager module",
        ));
    }
    Ok(())
}

pub(super) fn validate_sources(
    db: &Connection,
    definition: &Value,
    discovery: bool,
) -> Result<(), Error> {
    let owners = owners(db, required(definition, "taskDefinitionArn")?)?;
    for container in definition["containerDefinitions"]
        .as_array()
        .into_iter()
        .flatten()
    {
        for secret in container["secrets"].as_array().into_iter().flatten() {
            let reference = required(secret, "valueFrom")?;
            available(reference, owners[service(reference)] == true, discovery)?;
        }
    }
    Ok(())
}

pub(super) async fn resolve(
    tasks: &Tasks,
    task: &Value,
    container: &Value,
    cache: &mut std::collections::BTreeMap<String, String>,
) -> Result<Vec<(String, String)>, Error> {
    if container["secrets"].as_array().is_none_or(Vec::is_empty) { return Ok(Vec::new()); }
    let arn = required(task, "taskArn")?;
    let owners = owners(&*tasks.store.lock()?, required(task, "taskDefinitionArn")?)?;
    let mut values = Vec::new();
    for secret in container["secrets"].as_array().into_iter().flatten() {
        let reference = required(secret, "valueFrom")?;
        let remote = owners[service(reference)] == true;
        available(reference, remote, tasks.discovery_enabled())?;
        let value = if let Some(value) = cache.get(reference) {
            value.clone()
        } else {
            let value = read(tasks, arn, reference, remote).await.map_err(|error| {
                if !remote && !cfg!(feature = "kms") && error.code == "NotImplemented" {
                    return Error::new("TaskSecretModuleUnavailable", "Encrypted ECS secrets require the kms module");
                }
                if error.code == "InternalError" || error.status.is_server_error() {
                    return Error::internal("ECS secret store read failed");
                }
                if matches!(error.code.as_str(), "ServiceDisabled" | "ThrottlingException" | "TooManyRequestsException") {
                    return Error::new("TaskSecretModuleUnavailable", "ECS secret dependency is temporarily unavailable");
                }
                // The store or JSON parser may include source data in its diagnostic.
                Error::new("ResourceInitializationError", format!("ResourceInitializationError: unable to retrieve ECS secret {reference}: {}", error.code))
            })?;
            if value.contains('\0') {
                return Err(Error::new(
                    "ResourceInitializationError",
                    "ResourceInitializationError: secret values cannot contain a NUL byte",
                ));
            }
            cache.insert(reference.into(), value.clone());
            value
        };
        values.push((required(secret, "name")?.into(), value));
    }
    Ok(values)
}

async fn read(tasks: &Tasks, task: &str, reference: &str, remote: bool) -> Result<String, Error> {
    let task_parts: Vec<_> = task.split(':').collect();
    let mut ctx = Context {
        account: task_parts[4].into(),
        region: task_parts[3].into(),
        endpoint: String::new(),
        identity: None,
        access_key: String::new(),
    };
    if reference.starts_with("arn:") {
        let parts: Vec<_> = reference.splitn(6, ':').collect();
        if parts.len() != 6
            || parts[1] != task_parts[1]
            || parts[3].is_empty()
            || (parts[4] != ctx.account
                && !(parts[4].is_empty()
                    && parts[2] == "ssm"
                    && parts[5].starts_with("parameter/aws/service/")))
        {
            return Err(invalid(
                "Secret ARN must belong to the task's account and partition",
            ));
        }
        ctx.region = parts[3].into();
        if ctx.partition() != task_parts[1] {
            return Err(invalid("Secret region must belong to the task's partition"));
        }
        match parts[2] {
            "secretsmanager" => {
                let selector: Vec<_> = parts[5].split(':').collect();
                if !matches!(selector.len(), 2 | 5)
                    || selector[0] != "secret"
                    || selector[1].is_empty()
                {
                    return Err(invalid("Invalid Secrets Manager reference"));
                }
                let mut input =
                    json!({"SecretId":format!("{}:secret:{}",parts[..5].join(":"),selector[1])});
                let mut key = "";
                if selector.len() == 5 {
                    key = selector[2];
                    for (field, value) in
                        [("VersionStage", selector[3]), ("VersionId", selector[4])]
                    {
                        if !value.is_empty() {
                            input[field] = json!(value);
                        }
                    }
                }
                let result = request(
                    tasks,
                    &ctx,
                    "secretsmanager",
                    "GetSecretValue",
                    &input,
                    remote,
                )
                .await?;
                let value = result["SecretString"]
                    .as_str()
                    .ok_or_else(|| invalid("Secret must have a string value"))?;
                if key.is_empty() {
                    return Ok(value.into());
                }
                let value: Value =
                    serde_json::from_str(value).map_err(|_| invalid("Secret is not valid JSON"))?;
                let selected = value
                    .as_object()
                    .and_then(|object| object.get(key))
                    .ok_or_else(|| invalid("Secret JSON key does not exist"))?;
                return json_value(selected);
            }
            "ssm" if parts[5].starts_with("parameter/") => {}
            _ => return Err(invalid("Invalid ECS secret ARN")),
        }
    }
    let result = request(
        tasks,
        &ctx,
        "ssm",
        "GetParameter",
        &json!({"Name":reference,"WithDecryption":true}),
        remote,
    )
    .await?;
    Ok(result["Parameter"]["Value"]
        .as_str()
        .ok_or_else(|| invalid("Parameter must have a string value"))?
        .into())
}

async fn request(
    tasks: &Tasks,
    ctx: &Context,
    service: &str,
    action: &str,
    input: &Value,
    remote: bool,
) -> Result<Value, Error> {
    #[cfg(feature = "discovery")]
    {
        if remote {
            let services = tasks.discovered.as_ref().ok_or_else(|| {
                Error::new("ServiceDisabled", "ECS secret discovery is unavailable")
            })?;
            let prefix = if service == "ssm" {
                "AmazonSSM"
            } else {
                "secretsmanager"
            };
            return services
                .json(ctx, service, &format!("{prefix}.{action}"), input)
                .await;
        }
        #[cfg(feature = "secretsmanager")]
        if service == "secretsmanager" {
            return crate::secretsmanager::handle_discovered(
                &tasks.store,
                ctx,
                action,
                input,
                tasks.discovered.as_ref(),
            )
            .await;
        }
        #[cfg(feature = "ssm")]
        if service == "ssm" {
            return crate::ssm::handle_discovered(
                &tasks.store,
                ctx,
                action,
                input,
                tasks.discovered.as_ref(),
            )
            .await;
        }
    }
    #[cfg(not(feature = "discovery"))]
    if !remote {
        #[cfg(feature = "secretsmanager")]
        if service == "secretsmanager" {
            return crate::secretsmanager::handle(&tasks.store, ctx, action, input);
        }
        #[cfg(feature = "ssm")]
        if service == "ssm" {
            return crate::ssm::handle(&tasks.store, ctx, action, input);
        }
    }
    let _ = (tasks, ctx, action, input, remote);
    Err(Error::new(
        "TaskSecretModuleUnavailable",
        format!("ECS secret injection requires the {service} module"),
    ))
}

fn json_value(value: &Value) -> Result<String, Error> {
    // ECS's Go agent decodes JSON into interface{} and renders the selected value with %v.
    Ok(match value {
        Value::String(value) => value.clone(),
        Value::Null => "<nil>".into(),
        Value::Bool(value) => value.to_string(),
        Value::Number(value) => {
            let value = value
                .as_f64()
                .filter(|v| v.is_finite())
                .ok_or_else(|| invalid("Invalid secret JSON number"))?;
            let scientific = format!("{value:e}");
            let (digits, exponent) = scientific.split_once('e').expect("scientific float");
            let exponent: i32 = exponent.parse().expect("float exponent");
            if !(-4..6).contains(&exponent) {
                format!("{digits}e{exponent:+03}")
            } else {
                value.to_string()
            }
        }
        Value::Array(values) => format!(
            "[{}]",
            values
                .iter()
                .map(json_value)
                .collect::<Result<Vec<_>, _>>()?
                .join(" ")
        ),
        Value::Object(values) => format!(
            "map[{}]",
            values
                .iter()
                .map(|(key, value)| Ok(format!("{key}:{}", json_value(value)?)))
                .collect::<Result<Vec<_>, Error>>()?
                .join(" ")
        ),
    })
}

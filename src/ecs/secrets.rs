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

pub(super) fn validate_run(container: &Value) -> Result<(), Error> {
    validate(container)?;
    for secret in container["secrets"].as_array().into_iter().flatten() {
        available(required(secret, "valueFrom")?)?;
    }
    Ok(())
}

fn available(reference: &str) -> Result<(), Error> {
    if reference.starts_with("/aws/reference/secretsmanager/") && !cfg!(feature = "secretsmanager")
    {
        return Err(Error::new(
            "TaskSecretModuleUnavailable",
            "ECS SSM secret references require the secretsmanager module",
        ));
    }
    let service =
        if reference.starts_with("arn:") && reference.split(':').nth(2) == Some("secretsmanager") {
            "secretsmanager"
        } else {
            "ssm"
        };
    if (service == "secretsmanager" && !cfg!(feature = "secretsmanager"))
        || (service == "ssm" && !cfg!(feature = "ssm"))
    {
        return Err(Error::new(
            "TaskSecretModuleUnavailable",
            format!("ECS secret injection requires the {service} module"),
        ));
    }
    Ok(())
}

pub(super) fn resolve(
    store: &Store,
    task: &Value,
    container: &Value,
    cache: &mut std::collections::BTreeMap<String, String>,
) -> Result<Vec<(String, String)>, Error> {
    let arn = required(task, "taskArn")?;
    let mut values = Vec::new();
    for secret in container["secrets"].as_array().into_iter().flatten() {
        let reference = required(secret, "valueFrom")?;
        available(reference)?;
        let value = if let Some(value) = cache.get(reference) {
            value.clone()
        } else {
            let value = read(store, arn, reference).map_err(|error| {
                if error.code == "InternalError" {
                    return Error::internal("ECS secret store read failed");
                }
                if !cfg!(feature = "kms") && error.code == "NotImplemented" {
                    return Error::new("TaskSecretModuleUnavailable", "Encrypted ECS secrets require the kms module");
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

fn read(store: &Store, task: &str, reference: &str) -> Result<String, Error> {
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
                #[cfg(feature = "secretsmanager")]
                {
                    let selector: Vec<_> = parts[5].split(':').collect();
                    if !matches!(selector.len(), 2 | 5)
                        || selector[0] != "secret"
                        || selector[1].is_empty()
                    {
                        return Err(invalid("Invalid Secrets Manager reference"));
                    }
                    let mut input = json!({"SecretId":format!("{}:secret:{}",parts[..5].join(":"),selector[1])});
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
                    let result =
                        crate::secretsmanager::handle(store, &ctx, "GetSecretValue", &input)?;
                    let value = result["SecretString"]
                        .as_str()
                        .ok_or_else(|| invalid("Secret must have a string value"))?;
                    if key.is_empty() {
                        return Ok(value.into());
                    }
                    let value: Value = serde_json::from_str(value)
                        .map_err(|_| invalid("Secret is not valid JSON"))?;
                    let selected = value
                        .as_object()
                        .and_then(|object| object.get(key))
                        .ok_or_else(|| invalid("Secret JSON key does not exist"))?;
                    return json_value(selected);
                }
                #[cfg(not(feature = "secretsmanager"))]
                return Err(Error::unsupported("Secrets Manager module"));
            }
            "ssm" if parts[5].starts_with("parameter/") => {}
            _ => return Err(invalid("Invalid ECS secret ARN")),
        }
    }
    #[cfg(feature = "ssm")]
    {
        let result = crate::ssm::handle(
            store,
            &ctx,
            "GetParameter",
            &json!({"Name":reference,"WithDecryption":true}),
        )?;
        Ok(result["Parameter"]["Value"]
            .as_str()
            .ok_or_else(|| invalid("Parameter must have a string value"))?
            .into())
    }
    #[cfg(not(feature = "ssm"))]
    {
        let _ = store;
        Err(Error::unsupported("SSM module"))
    }
}

#[cfg(feature = "secretsmanager")]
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

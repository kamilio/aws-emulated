use super::*;

pub(super) fn validate(
    ctx: &Context,
    doc: &Value,
    brokers: &[Value],
    remote: bool,
) -> Result<(), Error> {
    let access = match doc.get("SourceAccessConfigurations") {
        None => &[][..],
        Some(value) => value
            .as_array()
            .ok_or_else(|| invalid("SourceAccessConfigurations must be an array"))?
            .as_slice(),
    };
    if access.len() > 1 || access.iter().any(|v| v["Type"] != "SASL_SCRAM_512_AUTH") {
        return Err(Error::unsupported(
            "MSK source authentication other than one SASL_SCRAM_512_AUTH secret",
        ));
    }
    if let Some(access) = access.first() {
        if !remote && !cfg!(feature = "secretsmanager") {
            return Err(Error::unsupported(
                "MSK SCRAM source authentication requires Secrets Manager",
            ));
        }
        let secret = required(access, "URI")?;
        let prefix = format!(
            "arn:{}:secretsmanager:{}:{}:secret:",
            ctx.partition(),
            ctx.region,
            ctx.account
        );
        if secret.strip_prefix(&prefix).is_none_or(str::is_empty) {
            return Err(invalid(
                "SCRAM credentials must be a secret ARN in the function account and region",
            ));
        }
    }
    let fields: &[&str] = if access.is_empty() {
        &["backend", "backend_tls", "backend_iam"]
    } else {
        &["backend_scram"]
    };
    if brokers
        .iter()
        .any(|v| fields.iter().all(|k| v[*k].is_null()))
    {
        return Err(invalid(
            "MSK cluster has no listener for the mapping authentication",
        ));
    }
    Ok(())
}

pub(super) fn remote(
    db: &Connection,
    id: &str,
    doc: &Value,
    previous: Option<&Value>,
    discovery: bool,
) -> Result<bool, Error> {
    let secret = &doc["SourceAccessConfigurations"][0]["URI"];
    if secret.is_null() {
        return Ok(false);
    }
    if previous.is_some_and(|old| old["SourceAccessConfigurations"][0]["URI"] == *secret) {
        return Ok(db.query_row(
            "SELECT remote_secret FROM lambda_kafka_sources WHERE mapping=?1",
            [id],
            |r| r.get(0),
        )?);
    }
    let local: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='secrets')",
        [],
        |r| r.get(0),
    )?;
    Ok(!local && discovery)
}

pub(super) async fn credentials(
    store: &Store,
    ctx: &Context,
    id: &str,
    doc: &Value,
    runtimes: &Runtimes,
) -> Result<Option<(String, String)>, Error> {
    let Some(secret) = doc["SourceAccessConfigurations"][0]["URI"].as_str() else {
        return Ok(None);
    };
    #[cfg(not(any(feature = "discovery", feature = "secretsmanager")))]
    {
        let _ = (store, ctx, id, runtimes, secret);
        Err(Error::unsupported(
            "MSK SCRAM source authentication requires Secrets Manager or discovery",
        ))
    }
    #[cfg(any(feature = "discovery", feature = "secretsmanager"))]
    {
        let remote: bool = store.lock()?.query_row(
            "SELECT remote_secret FROM lambda_kafka_sources WHERE mapping=?1",
            [id],
            |r| r.get(0),
        )?;
        let input = json!({"SecretId":secret});
        let value = if remote {
            #[cfg(feature = "discovery")]
            {
                runtimes
                    .services
                    .as_ref()
                    .ok_or_else(|| {
                        Error::new(
                            "ServiceUnavailableException",
                            "Independent SCRAM secret requires discovery",
                        )
                    })?
                    .json(
                        ctx,
                        "secretsmanager",
                        "secretsmanager.GetSecretValue",
                        &input,
                    )
                    .await?
            }
            #[cfg(not(feature = "discovery"))]
            {
                let _ = runtimes;
                return Err(Error::unsupported(
                    "Independent SCRAM secret requires discovery",
                ));
            }
        } else {
            #[cfg(all(feature = "secretsmanager", feature = "discovery"))]
            {
                crate::secretsmanager::handle_discovered(
                    store,
                    ctx,
                    "GetSecretValue",
                    &input,
                    runtimes.services.as_ref(),
                )
                .await?
            }
            #[cfg(all(feature = "secretsmanager", not(feature = "discovery")))]
            {
                crate::secretsmanager::handle(store, ctx, "GetSecretValue", &input)?
            }
            #[cfg(not(feature = "secretsmanager"))]
            {
                let _ = (ctx, input);
                return Err(Error::unsupported(
                    "Locally bound SCRAM secret requires Secrets Manager",
                ));
            }
        };
        let invalid_secret =
            || invalid("SCRAM secret must contain nonempty username and password fields");
        let data: Value =
            serde_json::from_str(value["SecretString"].as_str().ok_or_else(invalid_secret)?)
                .map_err(|_| invalid_secret())?;
        let username = match &data["username"] {
            Value::String(v) => v.clone(),
            Value::Number(v) => v.to_string(),
            _ => return Err(invalid_secret()),
        };
        let password = match &data["password"] {
            Value::String(v) => v.clone(),
            Value::Bool(v) => v.to_string(),
            _ => return Err(invalid_secret()),
        };
        if username.trim().is_empty()
            || password.trim().is_empty()
            || username.chars().any(char::is_control)
        {
            return Err(invalid_secret());
        }
        Ok(Some((username, password)))
    }
}

use super::*;

pub(super) fn validate(ctx: &Context, doc: &Value, brokers: &[Value]) -> Result<(), Error> {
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
        if !cfg!(feature = "secretsmanager") {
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

pub(super) fn credentials(
    store: &Store,
    ctx: &Context,
    doc: &Value,
) -> Result<Option<(String, String)>, Error> {
    let Some(secret) = doc["SourceAccessConfigurations"][0]["URI"].as_str() else {
        return Ok(None);
    };
    #[cfg(feature = "secretsmanager")]
    {
        let value = crate::secretsmanager::handle(
            store,
            ctx,
            "GetSecretValue",
            &json!({"SecretId":secret}),
        )?;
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
    #[cfg(not(feature = "secretsmanager"))]
    {
        let _ = (store, ctx, secret);
        Err(Error::unsupported(
            "MSK SCRAM source authentication requires Secrets Manager",
        ))
    }
}

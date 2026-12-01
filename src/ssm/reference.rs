use super::*;

pub(super) const PREFIX: &str = "/aws/reference/secretsmanager/";
pub(super) const DEPENDENCY_FAILURE: &str =
    "An error occurred while calling one AWS dependency service.";

#[cfg_attr(not(feature = "secretsmanager"), allow(unused_variables))]
pub(super) fn read(
    db: &Connection,
    ctx: &Context,
    reference: &str,
    decrypt: bool,
) -> Result<Value, Error> {
    let (name, selector) = parse(reference, decrypt)?;
    #[cfg(not(feature = "secretsmanager"))]
    return Err(Error::unsupported(
        "SSM secret references require the secretsmanager feature",
    ));
    #[cfg(feature = "secretsmanager")]
    {
        let mut input = json!({"SecretId":name});
        if let Some(selector) = selector {
            input["VersionId"] = json!(selector);
        }
        let mut resolved = crate::secretsmanager::get_secret_value(db, ctx, &input);
        // IDs win over identically named stages, including stages shaped like UUIDs.
        if selector.is_some()
            && resolved
                .as_ref()
                .is_err_and(|e| e.code == "ResourceNotFoundException")
        {
            input.as_object_mut().expect("input").remove("VersionId");
            input["VersionStage"] = json!(selector);
            resolved = crate::secretsmanager::get_secret_value(db, ctx, &input);
        }
        format(
            reference,
            resolved.map_err(|error| map_error(reference, selector, error))?,
        )
    }
}

pub(super) fn parse(reference: &str, decrypt: bool) -> Result<(&str, Option<&str>), Error> {
    let (name, selector) = reference
        .split_once(':')
        .map(|(name, selector)| (name, Some(selector)))
        .unwrap_or((reference, None));
    if selector.is_some_and(|s| {
        s.is_empty()
            || s.len() > 256
            || !s
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
    }) {
        return Err(invalid(
            "Invalid parameter name. Please use correct syntax for referencing a version/label  <name>:<version/label>",
        ));
    }
    if !decrypt {
        return Err(invalid(
            "WithDecryption flag must be True for retrieving a Secret Manager secret.",
        ));
    }
    Ok((name, selector))
}

#[cfg(any(feature = "secretsmanager", feature = "discovery"))]
pub(super) fn map_error(reference: &str, selector: Option<&str>, error: Error) -> Error {
    match error.code.as_str() {
        "ResourceNotFoundException" => Error::new(
            "ParameterNotFound",
            format!(
                "An error occurred (ParameterNotFound) when referencing Secrets Manager: Secret aws/reference/secretsmanager/{reference}{} not found.",
                if selector.is_none() { "null" } else { "" }
            ),
        ),
        "InvalidRequestException" | "InvalidParameterException" => {
            invalid("Invalid Request to Secrets Manager")
        }
        "DecryptionFailure" | "AccessDeniedException" => invalid(DEPENDENCY_FAILURE),
        _ => error,
    }
}

#[cfg(any(feature = "secretsmanager", feature = "discovery"))]
pub(super) fn format(reference: &str, secret: Value) -> Result<Value, Error> {
    let (name, selector) = parse(reference, true)?;
    let created = secret["CreatedDate"]
        .as_f64()
        .ok_or_else(|| Error::internal("Invalid secret timestamp"))?;
    let date = chrono::DateTime::from_timestamp(created as i64, 0)
        .ok_or_else(|| Error::internal("Invalid secret timestamp"))?
        .format("%b %-d, %Y, %-I:%M:%S %p")
        .to_string();
    // SSM's SourceResult uses the source SDK's lower-camel fields and UTC date string.
    // Binary references expose metadata, not a string value or ByteBuffer internals.
    let value = secret
        .get("SecretString")
        .map(|value| format!(",\"secretString\":{value}"))
        .unwrap_or_default();
    let source = format!(
        "{{\"ARN\":{},\"name\":{},\"versionId\":{}{value},\"versionStages\":{},\"createdDate\":{}}}",
        secret["ARN"],
        secret["Name"],
        secret["VersionId"],
        secret["VersionStages"],
        json!(date)
    );
    let mut parameter = json!({"Name":format!("{PREFIX}{name}"),"Type":"SecureString","Version":0,"ARN":secret["ARN"],"LastModifiedDate":secret["CreatedDate"],"SourceResult":source});
    if let Some(value) = secret.get("SecretString") {
        parameter["Value"] = value.clone();
    }
    if let Some(selector) = selector {
        parameter["Selector"] = json!(format!(":{selector}"));
    }
    Ok(parameter)
}

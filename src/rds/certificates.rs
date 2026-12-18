use super::*;

const DEFAULT: &str = "rds-ca-rsa2048-g1";
pub(super) const IDS: [&str; 3] = [DEFAULT, "rds-ca-rsa4096-g1", "rds-ca-ecc384-g1"];

fn identifier(value: &str) -> Result<&'static str, Error> {
    IDS.into_iter()
        .find(|id| id.eq_ignore_ascii_case(value))
        .ok_or_else(|| {
            let mut error = Error::new("CertificateNotFound", "RDS certificate does not exist");
            error.status = StatusCode::NOT_FOUND;
            error
        })
}

fn customer_override(db: &Connection, ctx: &Context) -> Result<Option<String>, Error> {
    Ok(list(db, ctx, "certificate-default")?
        .first()
        .and_then(|document| text(document, "CertificateIdentifier"))
        .map(str::to_owned))
}

fn certificate(ctx: &Context, id: &str, overridden: bool) -> Value {
    // These are stable catalog metadata, not certificates used by the local database.
    let (thumbprint, valid_till) = match id {
        "rds-ca-rsa4096-g1" => (
            "2222222222222222222222222222222222222222",
            "2121-05-25T23:59:59Z",
        ),
        "rds-ca-ecc384-g1" => (
            "3333333333333333333333333333333333333333",
            "2121-05-25T23:59:59Z",
        ),
        _ => (
            "1111111111111111111111111111111111111111",
            "2061-05-25T23:59:59Z",
        ),
    };
    let mut document = json!({
        "CertificateIdentifier":id,
        "CertificateType":"CA",
        "Thumbprint":thumbprint,
        "ValidFrom":"2021-05-25T00:00:00Z",
        "ValidTill":valid_till,
        "CertificateArn":format!("arn:{}:rds:{}::cert:{id}", ctx.partition(), ctx.region),
        "CustomerOverride":overridden
    });
    if overridden {
        document["CustomerOverrideValidTill"] = json!(valid_till);
    }
    document
}

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    match action {
        "DescribeCertificates" => {
            no_filters(input)?;
            let selected = text(input, "CertificateIdentifier")
                .map(identifier)
                .transpose()?;
            let overridden = customer_override(db, ctx)?;
            let certificates = IDS
                .into_iter()
                .filter(|id| selected.is_none_or(|selected| selected == *id))
                .map(|id| certificate(ctx, id, overridden.as_deref() == Some(id)))
                .collect();
            let mut result = page(ctx, action, input, "Certificates", certificates)?;
            result["DefaultCertificateForNewLaunches"] =
                json!(overridden.as_deref().unwrap_or(DEFAULT));
            Ok(result)
        }
        "ModifyCertificates" => {
            let remove = match text(input, "RemoveCustomerOverride") {
                Some("true") => true,
                Some("false") | None => false,
                _ => return Err(invalid("RemoveCustomerOverride must be true or false")),
            };
            if remove {
                if input.get("CertificateIdentifier").is_some() {
                    return Err(Error::new(
                        "InvalidParameterCombination",
                        "CertificateIdentifier cannot be supplied with RemoveCustomerOverride",
                    ));
                }
                db.execute("DELETE FROM rds_resources WHERE account=?1 AND region=?2 AND kind='certificate-default'", params![ctx.account, ctx.region])?;
                Ok(json!({"Certificate":certificate(ctx, DEFAULT, false)}))
            } else {
                if input.get("CertificateIdentifier").is_none() {
                    return Err(Error::new(
                        "InvalidParameterCombination",
                        "Specify CertificateIdentifier or set RemoveCustomerOverride to true",
                    ));
                }
                let id = identifier(required(input, "CertificateIdentifier")?)?;
                save(
                    db,
                    ctx,
                    "certificate-default",
                    "default",
                    &json!({"CertificateIdentifier":id}),
                )?;
                Ok(json!({"Certificate":certificate(ctx, id, true)}))
            }
        }
        _ => Err(Error::unsupported(action)),
    }
}

pub(super) fn apply(
    db: &Connection,
    ctx: &Context,
    input: &Value,
    document: &mut Value,
) -> Result<(), Error> {
    let id = match text(input, "CACertificateIdentifier") {
        Some(explicit) => identifier(explicit)?,
        None => identifier(customer_override(db, ctx)?.as_deref().unwrap_or(DEFAULT))?,
    };
    if document["CACertificateIdentifier"] != id {
        // Model a one-year server certificate separately from the long-lived CA.
        let expires = chrono::Utc::now() + chrono::Duration::days(365);
        document["CACertificateIdentifier"] = json!(id);
        document["CertificateDetails"] =
            json!({"CAIdentifier":id,"ValidTill":expires.to_rfc3339()});
    }
    Ok(())
}

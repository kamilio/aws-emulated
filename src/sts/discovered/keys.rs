use crate::{Context, Error, Store, discovery::Discovery};
use serde_json::{Value, json};

pub(in crate::sts) async fn signing_keys(
    store: &Store,
    services: &Discovery,
    ctx: &Context,
    issuer: &str,
    bound: Option<&str>,
) -> Result<Option<(Value, String)>, Error> {
    let service = if let Some(service) = bound {
        service
    } else if crate::cognito_catalog::native_issuer(issuer) {
        "cognito-idp"
    } else if crate::eks_catalog::native_issuer(issuer) {
        "eks"
    } else {
        return Ok(None);
    };
    let (table, target) = match service {
        "cognito-idp" => ("cognito_issuers", "AwsEmulatedCognito.GetSigningKeys"),
        "eks" => ("eks_clusters", "AwsEmulatedEks.GetSigningKeys"),
        _ => return Err(Error::internal("Invalid stored signing-key authority")),
    };
    if bound.is_none() {
        let local: bool = store.lock()?.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name=?1)",
            [table],
            |row| row.get(0),
        )?;
        if local {
            // A missing/deleted local issuer cannot be replaced by a remote one.
            return Err(Error::new(
                "InvalidIdentityToken",
                "The local signing-key issuer does not exist",
            ));
        }
    }
    let keys = services
        .json(ctx, service, target, &json!({"Issuer":issuer}))
        .await?;
    if keys.is_null() {
        return Err(Error::new(
            "InvalidIdentityToken",
            "The discovered signing-key issuer does not exist",
        ));
    }
    Ok(Some((keys, service.into())))
}

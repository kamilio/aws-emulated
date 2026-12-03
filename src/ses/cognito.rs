use super::*;
use sha2::{Digest, Sha256};

/// Local IPC admits a Cognito message once, even after a lost acknowledgement.
pub fn deliver(store: &Store, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let id = required(input, "DeliveryId")?;
    uuid::Uuid::parse_str(id).map_err(|_| invalid("Invalid delivery ID"))?;
    let digest = format!("{:x}", Sha256::digest(serde_json::to_vec(input)?));
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let saved: Option<(String,String)> = tx.query_row("SELECT digest,response FROM ses_cognito_receipts WHERE account=?1 AND region=?2 AND id=?3",params![ctx.account,ctx.region,id],|r| Ok((r.get(0)?,r.get(1)?))).optional()?;
    if let Some((previous, response)) = saved {
        if previous != digest {
            return Err(invalid(
                "Delivery ID was already used with different content",
            ));
        }
        return Ok(serde_json::from_str(&response)?);
    }
    if let Some(identity) = input["Identity"].as_str() {
        dispatch(
            &tx,
            ctx,
            "GetEmailIdentity",
            &json!({"EmailIdentity":identity}),
        )?;
    } else if input["Identity"].is_null() {
        dispatch(
            &tx,
            ctx,
            "VerifyEmailIdentity",
            &json!({"EmailAddress":"no-reply@verificationemail.com"}),
        )?;
    } else {
        return Err(invalid("Invalid source identity"));
    }
    let mut response = dispatch(&tx, ctx, "SendEmail", &input["Message"])?;
    response["DeliveryId"] = json!(id);
    tx.execute("INSERT INTO ses_cognito_receipts(account,region,id,digest,response) VALUES(?1,?2,?3,?4,?5)",params![ctx.account,ctx.region,id,digest,response.to_string()])?;
    tx.commit()?;
    Ok(response)
}

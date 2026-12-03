use super::*;

// A pool keeps its mail owner across module changes and restarts.
#[allow(clippy::too_many_arguments)]
pub(super) fn send(
    db: &Connection,
    source: &Context,
    destination: &Context,
    pool: &Value,
    client: &Value,
    user: &Value,
    purpose: &str,
    message: &Value,
    discovered: bool,
) -> Result<(), Error> {
    let pool_id = required(pool, "Id")?;
    let remote: Option<bool> = db
        .query_row(
            "SELECT remote FROM cognito_email_backends WHERE pool_id=?1",
            [pool_id],
            |r| r.get(0),
        )
        .optional()?;
    let remote = match remote {
        Some(remote) => remote,
        None => {
            let local: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='ses_resources')", [], |r| r.get(0))?;
            if !local && !discovered {
                return Err(Error::unsupported(
                    "Cognito email delivery requires SES or service discovery",
                ));
            }
            db.execute(
                "INSERT INTO cognito_email_backends(pool_id,remote) VALUES(?1,?2)",
                params![pool_id, !local],
            )?;
            !local
        }
    };
    let identity = pool["EmailConfiguration"]["SourceArn"]
        .as_str()
        .and_then(|arn| arn.split_once(":identity/").map(|(_, name)| name));
    if !remote {
        #[cfg(feature = "ses")]
        {
            if let Some(identity) = identity {
                crate::ses::dispatch(
                    db,
                    destination,
                    "GetEmailIdentity",
                    &json!({"EmailIdentity":identity}),
                )?;
            } else {
                crate::ses::dispatch(
                    db,
                    destination,
                    "VerifyEmailIdentity",
                    &json!({"EmailAddress":"no-reply@verificationemail.com"}),
                )?;
            }
            crate::ses::dispatch(db, destination, "SendEmail", message)?;
            return Ok(());
        }
        #[cfg(not(feature = "ses"))]
        return Err(Error::unsupported("The pool's SES module is disabled"));
    }
    let user_id = users::id(pool, required(user, "Username")?)?;
    let saved = private(db, source, "user", &user_id)?;
    let guard = json!({"passwordVersion":saved["passwordVersion"],"proof":saved["verification"][purpose]["hash"],"email":users::attribute(user,"email"),"clientId":client["ClientId"]});
    let delivery_id = uuid::Uuid::new_v4().to_string();
    let document = json!({"DeliveryId":delivery_id,"Identity":identity,"Message":message,"Region":destination.region});
    db.execute("DELETE FROM cognito_email_outbox WHERE account=?1 AND region=?2 AND user_id=?3 AND purpose=?4",params![source.account,source.region,user_id,purpose])?;
    db.execute("INSERT INTO cognito_email_outbox(delivery_id,account,region,pool_id,user_id,purpose,guard,document) VALUES(?1,?2,?3,?4,?5,?6,?7,?8)",params![delivery_id,source.account,source.region,pool_id,user_id,purpose,guard.to_string(),document.to_string()])?;
    Ok(())
}

#[cfg(feature = "discovery")]
pub(super) async fn deliver_one(
    store: &Store,
    services: Option<&crate::discovery::Discovery>,
    id: i64,
) -> Result<(), Error> {
    let prepared = {
        let db = store.lock()?;
        let row: Option<(String,String,String,String,String,String,String)> = db.query_row(
            "SELECT account,region,pool_id,user_id,purpose,guard,document FROM cognito_email_outbox WHERE id=?1", [id],
            |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?,r.get(6)?)),
        ).optional()?;
        let Some((account, region, pool_id, user_id, purpose, guard, document)) = row else {
            return Ok(());
        };
        let mut ctx = Context {
            account,
            region,
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        let guard: Value = serde_json::from_str(&guard)?;
        let document: Value = serde_json::from_str(&document)?;
        let current = match load(&db, &ctx, "pool", &pool_id)
            .and_then(|_| load(&db, &ctx, "user", &user_id))
        {
            Ok(user) => {
                let client_exists = match guard["clientId"].as_str() {
                    Some(id) => match load(&db, &ctx, "client", id) {
                        Ok(client) => client["UserPoolId"] == pool_id,
                        Err(error) if error.code == "ResourceNotFoundException" => false,
                        Err(error) => return Err(error),
                    },
                    None => purpose == "invitation",
                };
                let saved = private(&db, &ctx, "user", &user_id)?;
                client_exists
                    && user["Enabled"] == true
                    && users::attribute(&user, "email") == guard["email"].as_str()
                    && saved["passwordVersion"] == guard["passwordVersion"]
                    && if purpose == "invitation" {
                        user["UserStatus"] == "FORCE_CHANGE_PASSWORD"
                            && saved["passwordExpires"]
                                .as_f64()
                                .is_some_and(|expires| expires > now())
                    } else {
                        let proof = &saved["verification"][&purpose];
                        proof["hash"].is_string()
                            && proof["hash"] == guard["proof"]
                            && proof["expires"]
                                .as_f64()
                                .is_some_and(|expires| expires > now())
                            && proof["passwordVersion"] == saved["passwordVersion"]
                            && if purpose == "signup" {
                                user["UserStatus"] == "UNCONFIRMED"
                            } else {
                                user["UserStatus"] != "UNCONFIRMED"
                            }
                    }
            }
            Err(error) if error.code == "ResourceNotFoundException" => false,
            Err(error) => return Err(error),
        };
        if !current {
            db.execute("DELETE FROM cognito_email_outbox WHERE id=?1", [id])?;
            return Ok(());
        }
        ctx.region = required(&document, "Region")?.to_owned();
        (ctx, document)
    };
    let result = match services {
        Some(services) => {
            services
                .json(
                    &prepared.0,
                    "ses",
                    "AwsEmulatedSes.DeliverCognitoEmail",
                    &prepared.1,
                )
                .await
        }
        None => Err(Error::internal("SES service discovery is unavailable")),
    };
    let result = result.and_then(|response| {
        if response["DeliveryId"] != prepared.1["DeliveryId"]
            || response["MessageId"].as_str().is_none_or(str::is_empty)
        {
            return Err(Error::internal("SES did not acknowledge the queued email"));
        }
        Ok(())
    });
    match result {
        Ok(()) => {
            store
                .lock()?
                .execute("DELETE FROM cognito_email_outbox WHERE id=?1", [id])?;
            Ok(())
        }
        Err(error) => {
            let db = store.lock()?;
            let attempts: Option<u32> = db
                .query_row(
                    "SELECT attempts FROM cognito_email_outbox WHERE id=?1",
                    [id],
                    |r| r.get(0),
                )
                .optional()?;
            if let Some(attempts) = attempts {
                let delay = (1u64 << attempts.min(6)).min(60);
                db.execute("UPDATE cognito_email_outbox SET attempts=attempts+1,next_attempt=?2 WHERE id=?1",params![id,now()+delay as f64])?;
            }
            Err(error)
        }
    }
}

/// Retry pending native email while its code or invitation is still valid.
#[cfg(feature = "discovery")]
pub async fn deliver(
    store: &Store,
    services: Option<&crate::discovery::Discovery>,
) -> Result<(), Error> {
    let ids = store
        .lock()?
        .prepare(
            "SELECT id FROM cognito_email_outbox WHERE next_attempt<=?1 ORDER BY id LIMIT 100",
        )?
        .query_map([now()], |r| r.get::<_, i64>(0))?
        .collect::<Result<Vec<_>, _>>()?;
    for id in ids {
        if let Err(error) = deliver_one(store, services, id).await {
            tracing::warn!(code=%error.code,"Cognito email delivery will retry");
        }
    }
    Ok(())
}

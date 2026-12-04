//! Durable webhook source management with separately owned encrypted credentials.
mod config;
mod keys;
pub(super) use config::key_scope;
mod auth;
mod json;
pub(super) mod ingest;
use super::*;
use config::WEBHOOK;
use rand::{
    RngCore, SeedableRng,
    rngs::{OsRng, StdRng},
};
use sha2::{Digest, Sha256};
fn now() -> f64 {
    chrono::Utc::now().timestamp_millis() as f64 / 1000.0
}
pub(super) fn cover_domain(db: &Connection, url: &str) -> Result<(), Error> {
    let url = reqwest::Url::parse(url).map_err(|_| invalid("Invalid saved webhook URL"))?;
    let domain = url.host_str().and_then(|host| host.split_once('.')).map(|(_,suffix)|suffix)
        .ok_or_else(|| invalid("Invalid webhook hostname"))?;
    db.execute("INSERT OR IGNORE INTO eventbridgev2_webhook_domains(domain) VALUES(?1)", [domain])?;
    Ok(())
}
fn fingerprint(input: &Value) -> String {
    let mut input = input.clone();
    input.as_object_mut().unwrap().remove("ClientToken");
    format!("{:x}", Sha256::digest(input.to_string()))
}
fn url(ctx: &Context) -> Result<(String, String, String), Error> {
    let endpoint = reqwest::Url::parse(&ctx.endpoint)
        .map_err(|_| invalid("A public endpoint is required for webhook sources"))?;
    let host = endpoint
        .host_str()
        .ok_or_else(|| invalid("Webhook endpoint has no host"))?;
    // A hostname can be routed through local DNS or an explicit HTTP Host header.
    // Numeric loopback binds use localhost for the advertised webhook hostname.
    let host = if host.parse::<std::net::IpAddr>().is_ok() || host.starts_with('[') {
        "localhost"
    } else {
        host
    };
    let mut rng =
        StdRng::from_rng(OsRng).map_err(|_| Error::internal("Webhook randomness unavailable"))?;
    let mut random = [0; 37];
    rng.fill_bytes(&mut random);
    let alphabet = b"abcdefghijklmnopqrstuvwxyz234567";
    let host_id = format!(
        "a{}",
        random
            .iter()
            .map(|b| alphabet[(b & 31) as usize] as char)
            .collect::<String>()
    );
    let mut random = [0; 32];
    rng.fill_bytes(&mut random);
    let mut hasher = Sha256::new();
    hasher.update(host_id.as_bytes());
    hasher.update(random);
    let mut bytes = random.to_vec();
    bytes.extend_from_slice(&hasher.finalize()[..16]);
    let token = format!("k1{}", URL_SAFE_NO_PAD.encode(bytes));
    let port = endpoint.port().map(|v| format!(":{v}")).unwrap_or_default();
    let url = format!(
        "{}://{host_id}.c01.events-webhook.{}.{host}{port}/{token}/",
        endpoint.scheme(),
        ctx.region
    );
    Ok((host_id, token, url))
}
fn mismatch() -> Error {
    error(
        "IdempotentParameterMismatchException",
        "ClientToken was used by a previous request with different parameters",
        StatusCode::CONFLICT,
    )
}
fn intent(
    db: &Connection,
    ctx: &Context,
    arn: &str,
    owner: &str,
    revision: i64,
    value: &Value,
) -> Result<(), Error> {
    db.execute("INSERT INTO eventbridgev2_source_changes(arn,account,region,owner,revision,document) VALUES(?1,?2,?3,?4,?5,?6) ON CONFLICT(arn) DO UPDATE SET revision=excluded.revision,document=excluded.document", params![arn, ctx.account, ctx.region, owner, revision, value.to_string()])?;
    Ok(())
}
async fn secret(
    store: &Store,
    ctx: &Context,
    owner: &str,
    action: &str,
    input: &Value,
    services: Option<&Discovery>,
) -> Result<Value, Error> {
    if owner == "local" {
        #[cfg(feature = "secretsmanager")]
        {
            return crate::secretsmanager::handle_webhook(store, ctx, action, input, services)
                .await;
        }
        #[cfg(not(feature = "secretsmanager"))]
        {
            return Err(Error::new(
                "ServiceDisabled",
                "The local Secrets Manager owner is disabled",
            ));
        }
    }
    let _ = store;
    services
        .ok_or_else(|| {
            Error::new(
                "ServiceDisabled",
                "Webhook credentials require Secrets Manager discovery",
            )
        })?
        .json(
            ctx,
            "secretsmanager",
            &format!("AwsEmulatedSecretsManager.{action}"),
            input,
        )
        .await
}
fn definitive(error: &Error) -> bool {
    matches!(
        error.code.as_str(),
        "InvalidParameterException"
            | "InvalidRequestException"
            | "NotFoundException"
            | "ResourceNotFoundException"
            | "AccessDeniedException"
    )
}
pub(super) async fn handle(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
    services: Option<&Discovery>,
) -> Result<Value, Error> {
    let key_check = keys::check(store, ctx, action, input, services).await?;
    let mut acquire = None;
    let arn;
    {
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        if let Some(check) = &key_check { check.current(&tx, ctx, action, input)?; }
        match action {
            "CreateEventSource" => {
                let source_name = required(input, "Name")?;
                name(source_name, "Name")?;
                if source_name.starts_with("aws.") {
                    return Err(invalid("Event source names cannot start with aws."));
                }
                let token = required(input, "ClientToken")?;
                if token.len() > 64 || !token.bytes().all(|b| (33..=126).contains(&b)) {
                    return Err(invalid("Invalid ClientToken"));
                }
                let bus = required(input, "EventBusArn")?;
                let (configuration, credentials) =
                    config::validate(ctx, &input["Configuration"], None)?;
                let tags = input
                    .get("Tags")
                    .filter(|v| !v.is_null())
                    .and_then(Value::as_object)
                    .cloned()
                    .unwrap_or_default();
                reserved(tags.keys())?;
                sources::require_bus(&tx, ctx, bus)?;
                let hash = fingerprint(input);
                let previous: Option<(String,String)> = tx.query_row("SELECT arn,request FROM eventbridgev2_sources WHERE account=?1 AND region=?2 AND token=?3",params![ctx.account,ctx.region,token],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
                if let Some((previous, saved)) = previous {
                    if saved != hash {
                        return Err(mismatch());
                    }
                    arn = previous;
                } else {
                    if tx.query_row("SELECT EXISTS(SELECT 1 FROM eventbridgev2_sources WHERE account=?1 AND region=?2 AND name=?3)",params![ctx.account,ctx.region,source_name],|r|r.get::<_,bool>(0))? { return Err(error("ResourceAlreadyExistsException", "Resource already exists", StatusCode::CONFLICT)); }
                    if let Some(check) = &key_check { check.customer_managed(ctx)?; }
                    tag_limit(tags.len())?;
                    arn = format!(
                        "arn:{}:events:{}:{}:event-sourcev2/webhook/{source_name}/{}",
                        ctx.partition(),
                        ctx.region,
                        ctx.account,
                        &uuid::Uuid::new_v4().simple().to_string()[..25]
                    );
                    let (host, path, url) = url(ctx)?;
                    cover_domain(&tx, &url)?;
                    let owner = if cfg!(feature = "secretsmanager") {
                        "local"
                    } else {
                        "remote"
                    };
                    let owner_token = uuid::Uuid::new_v4().to_string();
                    let mut doc = json!({"EventSourceArn":arn,"Name":source_name,"EventBusArn":bus,"Configuration":configuration,"State":"CREATING","CreationTime":now(),"LastModifiedTime":now(),"EventSourceDetails":{"WebhookDetails":{"WebhookUrl":url}}});
                    sources::description(input, &mut doc)?;
                    tx.execute("INSERT INTO eventbridgev2_sources(account,region,name,arn,bus,document,tags,token,request,owner,revision) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,1)",params![ctx.account,ctx.region,source_name,arn,bus,doc.to_string(),Value::Object(tags).to_string(),token,hash,owner])?;
                    tx.execute("INSERT INTO eventbridgev2_webhooks(arn,token,host,path) VALUES(?1,?2,?3,?4)", params![arn,owner_token,host,path])?;
                    let mut safe = credentials.clone();
                    let generated = safe.get("SecretValue").is_none();
                    safe.as_object_mut().unwrap().remove("SecretValue");
                    safe.as_object_mut().unwrap().remove("Username");
                    safe["Token"] = json!(owner_token);
                    safe["Owner"] = json!(arn);
                    intent(
                        &tx,
                        ctx,
                        &arn,
                        owner,
                        1,
                        &json!({"Kind":"webhook","Phase":"create","Token":owner_token,"Generated":generated,"Acquire":safe}),
                    )?;
                }
                acquire = Some(credentials);
            }
            "UpdateEventSource" => {
                arn = required(input, "EventSourceArn")?.to_owned();
                let mut doc = sources::read(&tx, ctx, &arn)?;
                let previous = &doc["Configuration"][WEBHOOK];
                let replacement = input
                    .get("Configuration")
                    .filter(|v| !v.is_null())
                    .map(|c| config::validate(ctx, c, Some(previous)))
                    .transpose()?;
                if doc["Revoked"] == true {
                    return Err(error(
                        "InvalidStateException",
                        "EventSource is revoked and cannot be updated",
                        StatusCode::CONFLICT,
                    ));
                }
                sources::not_busy(&tx, &arn)?;
                if let Some(check) = &key_check { check.customer_managed(ctx)?; }
                let old_key = text(previous, "KmsKeyIdentifier")?.unwrap_or("").to_owned();
                sources::description(input, &mut doc)?;
                doc["LastModifiedTime"] = json!(now());
                let mut changed_key = false;
                if let Some((configuration, _)) = replacement {
                    let key = text(&configuration[WEBHOOK], "KmsKeyIdentifier")?.unwrap_or("");
                    changed_key = key != old_key;
                    doc["Configuration"] = configuration;
                }
                if changed_key {
                    let (owner,revision,token):(String,i64,String) = tx.query_row("SELECT s.owner,s.revision,w.token FROM eventbridgev2_sources s JOIN eventbridgev2_webhooks w USING(arn) WHERE arn=?1",[&arn],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?;
                    let revision = revision
                        .checked_add(1)
                        .ok_or_else(|| Error::internal("Source revision exhausted"))?;
                    let mut request =
                        json!({"Token":token,"OperationToken":uuid::Uuid::new_v4().to_string()});
                    if let Some(key) = text(&doc["Configuration"][WEBHOOK], "KmsKeyIdentifier")?
                        .filter(|s| !s.is_empty())
                    {
                        request["KmsKeyIdentifier"] = json!(key);
                    }
                    tx.execute(
                        "UPDATE eventbridgev2_sources SET revision=?2 WHERE arn=?1",
                        params![arn, revision],
                    )?;
                    intent(
                        &tx,
                        ctx,
                        &arn,
                        &owner,
                        revision,
                        &json!({"Kind":"webhook","Phase":"update","Token":token,"Request":request,"Next":doc}),
                    )?;
                } else {
                    sources::save(&tx, &doc)?;
                }
            }
            "RotateWebhookCredentials" => {
                arn = required(input, "EventSourceArn")?.to_owned();
                sources::check_arn(ctx, &arn, "EventSourceArn")?;
                let client = text(input, "ClientToken")?.ok_or_else(|| invalid("ClientToken is required"))?;
                let credential = config::rotation_member(input)?;
                let doc = sources::read(&tx, ctx, &arn)?;
                let value = config::rotation(&doc["Configuration"][WEBHOOK], credential)?;
                let hash = fingerprint(input);
                tx.execute("DELETE FROM eventbridgev2_rotations WHERE arn=?1 AND expires>0 AND expires<=?2",params![arn,now()])?;
                let previous:Option<(String,f64)>=tx.query_row("SELECT request,expires FROM eventbridgev2_rotations WHERE arn=?1 AND token=?2",params![arn,client],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
                if let Some((request, expires)) = &previous {
                    if *request != hash {
                        return Err(mismatch());
                    }
                    if *expires > now() {
                        return Ok(
                            json!({"SecretArn":doc["EventSourceDetails"]["WebhookDetails"]["SecretArn"]}),
                        );
                    }
                }
                if doc["Revoked"] == true {
                    return Err(error(
                        "InvalidStateException",
                        "EventSource is revoked and its credentials cannot be rotated",
                        StatusCode::CONFLICT,
                    ));
                }
                if previous.is_none() {
                    sources::not_busy(&tx, &arn)?;
                    let (owner,revision,token):(String,i64,String)=tx.query_row("SELECT s.owner,s.revision,w.token FROM eventbridgev2_sources s JOIN eventbridgev2_webhooks w USING(arn) WHERE arn=?1",[&arn],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?;
                    let revision = revision
                        .checked_add(1)
                        .ok_or_else(|| Error::internal("Source revision exhausted"))?;
                    tx.execute(
                        "UPDATE eventbridgev2_sources SET revision=?2 WHERE arn=?1",
                        params![arn, revision],
                    )?;
                    tx.execute("INSERT INTO eventbridgev2_rotations(arn,token,request,expires) VALUES(?1,?2,?3,0)",params![arn,client,hash])?;
                    intent(
                        &tx,
                        ctx,
                        &arn,
                        &owner,
                        revision,
                        &json!({"Kind":"webhook","Phase":"rotate","Token":token,"ClientToken":client,"Generated":value.is_none(),"Request":{"Token":token,"OperationToken":uuid::Uuid::new_v4().to_string()}}),
                    )?;
                }
                acquire = Some(
                    value
                        .map(|value| json!({"SecretValue":value}))
                        .unwrap_or_else(|| json!({})),
                );
            }
            "DeleteEventSource" => {
                arn = required(input, "EventSourceArn")?.to_owned();
                sources::read(&tx, ctx, &arn)?;
                let (owner,revision,token):(String,i64,String) = tx.query_row("SELECT s.owner,s.revision,w.token FROM eventbridgev2_sources s JOIN eventbridgev2_webhooks w USING(arn) WHERE arn=?1",[&arn],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?;
                intent(
                    &tx,
                    ctx,
                    &arn,
                    &owner,
                    revision + 1,
                    &json!({"Kind":"webhook","Phase":"delete","Token":token}),
                )?;
                tx.execute("DELETE FROM eventbridgev2_rotations WHERE arn=?1", [&arn])?;
                tx.execute("DELETE FROM eventbridgev2_webhooks WHERE arn=?1", [&arn])?;
                tx.execute("DELETE FROM eventbridgev2_sources WHERE arn=?1", [&arn])?;
            }
            _ => return Err(Error::unsupported(action)),
        }
        tx.commit()?;
    }
    let result = reconcile(
        store,
        &arn,
        services,
        acquire.as_ref().map(|value| (action, input, value)),
    )
    .await;
    if action == "DeleteEventSource" {
        if let Err(e) = result {
            tracing::debug!(error=%e,"Webhook secret cleanup will retry");
        }
        return Ok(json!({}));
    }
    result.map_err(|e| {
        if e.code == "NotFoundException" {
            return error(
                "AccessDeniedException",
                "KMS_KEY_NOT_FOUND: The event bus's KMS key does not exist.",
                StatusCode::FORBIDDEN,
            );
        }
        if action == "RotateWebhookCredentials"
            && (e.code == "ResourceNotFoundException"
                || (e.code == "InvalidRequestException"
                    && e.message.contains("scheduled for deletion")))
        {
            return error(
                "InvalidStateException",
                "The secret of the EventSource is scheduled for deletion or has been deleted",
                StatusCode::CONFLICT,
            );
        }
        if e.code == "InvalidParameterException" {
            return invalid(e.message);
        }
        e
    })?;
    let doc = sources::read(&*store.lock()?, ctx, &arn)?;
    if action == "RotateWebhookCredentials" {
        return Ok(json!({"SecretArn":doc["EventSourceDetails"]["WebhookDetails"]["SecretArn"]}));
    }
    let mut output = sources::identity(
        &doc,
        if action == "CreateEventSource" {
            "CreationTime"
        } else {
            "LastModifiedTime"
        },
    );
    if action == "CreateEventSource" {
        output["EventSourceDetails"] = doc["EventSourceDetails"].clone();
    }
    Ok(output)
}
/// Reconcile a secret operation without keeping the source database locked.
pub(super) async fn reconcile(
    store: &Store,
    arn: &str,
    services: Option<&Discovery>,
    supplied: Option<(&str, &Value, &Value)>,
) -> Result<(), Error> {
    let row:Option<(String,String,String,i64,String)>=store.lock()?.query_row("SELECT account,region,owner,revision,document FROM eventbridgev2_source_changes WHERE arn=?1",[arn],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?))).optional()?;
    let Some((account, region, owner, revision, document)) = row else {
        return Ok(());
    };
    let ctx = Context {
        account,
        region,
        endpoint: String::new(),
        identity: None,
        access_key: String::new(),
    };
    let change: Value = serde_json::from_str(&document)?;
    let phase = required(&change, "Phase")?;
    let token = required(&change, "Token")?;
    // A worker can finish this operation before the original caller gets here.
    // Never apply its credentials to a newer operation on the same source.
    if let Some((action, input, _)) = supplied {
        if (action == "CreateEventSource" && phase != "create")
            || (action == "RotateWebhookCredentials"
                && (phase != "rotate" || input["ClientToken"] != change["ClientToken"]))
        {
            return Ok(());
        }
    }
    let credentials = supplied.map(|(_, _, value)| value);
    let result = match phase {
        "create" => {
            // A previous call may have committed at the owner before losing its reply.
            match secret(
                store,
                &ctx,
                &owner,
                "DescribeWebhookSecret",
                &json!({"Token":token}),
                services,
            )
            .await
            {
                Ok(metadata) => Ok(metadata),
                Err(e) if e.code == "ResourceNotFoundException" => {
                    let mut input = change["Acquire"].clone();
                    if let Some(credentials) = credentials {
                        for (key, value) in credentials.as_object().unwrap() {
                            input[key] = value.clone();
                        }
                    } else if change["Generated"] != true {
                        return Err(Error::new(
                            "ServiceUnavailableException",
                            "Source provisioning needs the original credential-bearing create request to be retried",
                        ));
                    }
                    secret(
                        store,
                        &ctx,
                        &owner,
                        "AcquireWebhookSecret",
                        &input,
                        services,
                    )
                    .await
                }
                Err(e) => Err(e),
            }
        }
        "rotate" => {
            let mut input = change["Request"].clone();
            match secret(
                store,
                &ctx,
                &owner,
                "DescribeWebhookSecretChange",
                &input,
                services,
            )
            .await
            {
                Ok(result) => Ok(result),
                Err(e) if e.code == "ResourceNotFoundException" => {
                    if let Some(credentials) = credentials {
                        if let Some(value) = credentials.get("SecretValue") {
                            input["SecretValue"] = value.clone();
                        }
                    } else if change["Generated"] != true {
                        return Err(Error::new(
                            "ServiceUnavailableException",
                            "Credential rotation needs the original credential-bearing request to be retried",
                        ));
                    }
                    secret(store, &ctx, &owner, "RotateWebhookSecret", &input, services).await
                }
                Err(e) => Err(e),
            }
        }
        "update" => {
            secret(
                store,
                &ctx,
                &owner,
                "UpdateWebhookSecretKey",
                &change["Request"],
                services,
            )
            .await
        }
        "delete" => {
            secret(
                store,
                &ctx,
                &owner,
                "ReleaseWebhookSecret",
                &json!({"Token":token,"ForceDelete":change["ForceDelete"]==true}),
                services,
            )
            .await
        }
        _ => return Err(Error::internal("Unknown webhook source operation")),
    };
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    if !tx.query_row("SELECT EXISTS(SELECT 1 FROM eventbridgev2_source_changes WHERE arn=?1 AND revision=?2 AND document=?3)",params![arn,revision,document],|r|r.get::<_,bool>(0))? { return Ok(()); }
    let result = match result {
        Ok(result) => result,
        Err(e) => {
            if definitive(&e) && phase != "delete" {
                if phase == "create" {
                    tx.execute("DELETE FROM eventbridgev2_webhooks WHERE arn=?1", [arn])?;
                    tx.execute("DELETE FROM eventbridgev2_sources WHERE arn=?1", [arn])?;
                    intent(
                        &tx,
                        &ctx,
                        arn,
                        &owner,
                        revision + 1,
                        &json!({"Kind":"webhook","Phase":"delete","Token":token,"ForceDelete":true}),
                    )?;
                } else {
                    if phase == "rotate" {
                        tx.execute(
                            "DELETE FROM eventbridgev2_rotations WHERE arn=?1 AND token=?2",
                            params![arn, change["ClientToken"].as_str()],
                        )?;
                    }
                    tx.execute(
                        "DELETE FROM eventbridgev2_source_changes WHERE arn=?1",
                        [arn],
                    )?;
                }
                tx.commit()?;
            }
            return Err(e);
        }
    };
    if phase == "delete" {
        if result["Token"] != token || result["Released"] != true {
            return Err(Error::internal(
                "Invalid webhook secret release acknowledgement",
            ));
        }
    } else {
        let expected = if phase == "create" {
            format!(
                "arn:{}:secretsmanager:{}:{}:secret:events-webhook!{}-{}",
                ctx.partition(),
                ctx.region,
                ctx.account,
                token,
                &token.replace('-', "")[..6]
            )
        } else {
            required(
                &sources::read(&tx, &ctx, arn)?["EventSourceDetails"]["WebhookDetails"],
                "SecretArn",
            )?
            .to_owned()
        };
        if result["ARN"] != expected {
            return Err(Error::internal(
                "Invalid webhook secret ownership acknowledgement",
            ));
        }
        if phase != "create" {
            required(&result, "VersionId")?;
        }
    }
    if phase == "create" {
        let mut doc = sources::read(&tx, &ctx, arn)?;
        if result.get("DeletedDate").is_some_and(|v| !v.is_null()) {
            return Err(invalid("Webhook secret is scheduled for deletion"));
        }
        doc["EventSourceDetails"]["WebhookDetails"]["SecretArn"] = json!(required(&result, "ARN")?);
        doc["State"] = json!("ACTIVE");
        sources::save(&tx, &doc)?;
    } else if phase == "rotate" {
        tx.execute(
            "UPDATE eventbridgev2_rotations SET expires=?3 WHERE arn=?1 AND token=?2",
            params![arn, change["ClientToken"].as_str(), now() + 8.0 * 3600.0],
        )?;
    } else if phase == "update" {
        let current = sources::read(&tx, &ctx, arn)?;
        let mut next = change["Next"].clone();
        // A concurrent revoke is permanent and owns its modification timestamp.
        if current["Revoked"] == true {
            next["Revoked"] = json!(true);
            next["LastModifiedTime"] = current["LastModifiedTime"].clone();
        }
        sources::save(&tx, &next)?;
    }
    tx.execute(
        "DELETE FROM eventbridgev2_source_changes WHERE arn=?1 AND revision=?2",
        params![arn, revision],
    )?;
    tx.commit()?;
    Ok(())
}

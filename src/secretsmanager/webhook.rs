//! Credentials owned by EventBridge V2 webhooks, including independent KMS.
use super::*;
use crate::discovery::Discovery;
use rand::{
    RngCore, SeedableRng,
    rngs::{OsRng, StdRng},
};
use sha2::{Digest, Sha256};

fn fingerprint(input: &Value) -> String {
    format!("{:x}", Sha256::digest(input.to_string()))
}
fn generated() -> Result<String, Error> {
    let mut rng = StdRng::from_rng(OsRng)
        .map_err(|_| Error::internal("Credential randomness is unavailable"))?;
    let mut bytes = [0; 32];
    rng.fill_bytes(&mut bytes);
    Ok(STANDARD.encode(bytes))
}
fn services(discovery: Option<&Discovery>) -> Result<&Discovery, Error> {
    discovery.ok_or_else(|| {
        Error::new(
            "ServiceDisabled",
            "Webhook secret requires its independent KMS owner",
        )
    })
}
fn receipt(
    db: &Connection,
    ctx: &Context,
    token: &str,
) -> Result<Option<(String, String, String, bool, bool)>, Error> {
    Ok(db.query_row("SELECT request,arn,auth,remote_kms,released FROM secret_webhook_owners WHERE account=?1 AND region=?2 AND token=?3",
        params![ctx.account,ctx.region,token],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?))).optional()?)
}
pub(super) fn key_source(db: &Connection, ctx: &Context, arn: &str) -> Result<Option<bool>, Error> {
    // Scheduled deletion and restoration do not change the key owner.
    Ok(db.query_row("SELECT remote_kms FROM secret_webhook_owners WHERE account=?1 AND region=?2 AND arn=?3",
        params![ctx.account,ctx.region,arn],|r|r.get(0)).optional()?)
}
fn owned(db: &Connection, ctx: &Context, token: &str) -> Result<(Value, String, bool), Error> {
    let (_, arn, auth, remote, released) = receipt(db, ctx, token)?
        .ok_or_else(|| not_found("Webhook secret ownership does not exist"))?;
    if released {
        return Err(not_found("Webhook secret ownership was released"));
    }
    let secret = load(db, ctx, &arn)?;
    if secret["OwningService"] != "events-webhook" {
        return Err(Error::internal("Webhook secret ownership changed"));
    }
    Ok((secret, auth, remote))
}
fn metadata(secret: &Value) -> Value {
    json!({"ARN":secret["ARN"],"Name":secret["Name"],"KmsKeyId":secret["KmsKeyId"]})
}
fn supplied(input: &Value, field: &str) -> Result<Option<String>, Error> {
    input
        .get(field)
        .filter(|v| !v.is_null())
        .map(|v| {
            v.as_str()
                .filter(|v| !v.is_empty() && v.len() <= 4096)
                .map(str::to_owned)
                .ok_or_else(|| invalid(format!("Invalid {field}")))
        })
        .transpose()
}
fn basic(username: &str, password: &str) -> String {
    format!(
        "{{\"username\":{},\"password\":{}}}",
        json!(username),
        json!(password)
    )
}
fn initial(input: &Value, auth: &str) -> Result<String, Error> {
    let value = supplied(input, "SecretValue")?;
    let username = supplied(input, "Username")?;
    if auth == "BASIC" {
        if username.is_some() != value.is_some() {
            return Err(invalid(
                "Basic credentials require both username and password",
            ));
        }
        Ok(basic(
            &username.map(Ok).unwrap_or_else(generated)?,
            &value.map(Ok).unwrap_or_else(generated)?,
        ))
    } else {
        if username.is_some() {
            return Err(invalid("Username is only valid for Basic credentials"));
        }
        value.map(Ok).unwrap_or_else(generated)
    }
}
async fn describe_key(
    store: &Store,
    ctx: &Context,
    id: &str,
    remote: bool,
    discovery: Option<&Discovery>,
) -> Result<Value, Error> {
    if remote {
        services(discovery)?
            .json(ctx, "kms", "TrentService.DescribeKey", &json!({"KeyId":id}))
            .await
    } else {
        #[cfg(feature = "kms")]
        {
            crate::kms::handle(store, ctx, "DescribeKey", &json!({"KeyId":id}))
        }
        #[cfg(not(feature = "kms"))]
        {
            let _ = store;
            return Err(Error::new(
                "ServiceDisabled",
                "The local KMS owner is disabled",
            ));
        }
    }
}
async fn key(
    store: &Store,
    ctx: &Context,
    input: Option<&str>,
    remote: bool,
    discovery: Option<&Discovery>,
) -> Result<String, Error> {
    let id = input
        .filter(|s| !s.is_empty())
        .unwrap_or("alias/aws/secretsmanager");
    let result = describe_key(store, ctx, id, remote, discovery).await?;
    let key = &result["KeyMetadata"];
    if key["KeySpec"] != "SYMMETRIC_DEFAULT"
        || key["KeyUsage"] != "ENCRYPT_DECRYPT"
        || key["KeyState"] != "Enabled"
    {
        return Err(invalid("An enabled symmetric encryption key is required"));
    }
    let arn = required(key, "Arn")?;
    if !arn.starts_with(&format!(
        "arn:{}:kms:{}:{}:key/",
        ctx.partition(),
        ctx.region,
        ctx.account
    )) {
        return Err(invalid(
            "Webhook key must belong to the source account and region",
        ));
    }
    if input.is_some_and(|s| !s.is_empty()) && key["KeyManager"] == "AWS" {
        let supplied = input.unwrap();
        let shown = if supplied.starts_with("alias/") {
            format!(
                "arn:{}:kms:{}:{}:{supplied}",
                ctx.partition(),
                ctx.region,
                ctx.account
            )
        } else if supplied.contains(":alias/") {
            supplied.to_owned()
        } else {
            arn.to_owned()
        };
        return Err(invalid(format!(
            "The KMS key {shown} can't be used for a webhook EventSource because it is an AWS managed key. Supply a customer managed key, or omit KmsKeyIdentifier to use the AWS managed key aws/secretsmanager"
        )));
    }
    Ok(arn.into())
}
async fn encrypt(
    store: &Store,
    ctx: &Context,
    secret: &Value,
    id: &str,
    value: &Value,
    remote: bool,
    discovery: Option<&Discovery>,
) -> Result<Value, Error> {
    if remote {
        discovered::encrypted_value(ctx, secret, id, value, services(discovery)?).await
    } else {
        let mut value = value.clone();
        encrypt_value(&*store.lock()?, ctx, secret, id, &mut value)?;
        Ok(value)
    }
}
async fn decrypt(
    store: &Store,
    ctx: &Context,
    arn: &str,
    id: &str,
    value: &Value,
    remote: bool,
    discovery: Option<&Discovery>,
) -> Result<Value, Error> {
    if remote {
        discovered::read_value(ctx, arn, id, value, services(discovery)?).await
    } else {
        read_value(&*store.lock()?, ctx, arn, id, value)
    }
}
fn replay(
    db: &Connection,
    ctx: &Context,
    token: &str,
    operation: &str,
    request: &str,
) -> Result<Option<Value>, Error> {
    let found:Option<(String,String)>=db.query_row("SELECT request,result FROM secret_webhook_changes WHERE account=?1 AND region=?2 AND token=?3 AND operation=?4",
        params![ctx.account,ctx.region,token,operation],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    match found {
        Some((old, result)) if old == request => Ok(Some(serde_json::from_str(&result)?)),
        Some(_) => Err(Error::new(
            "IdempotentParameterMismatchException",
            "Webhook operation token was reused with different contents",
        )),
        None => Ok(None),
    }
}

/// Private service protocol. Credential bytes persist only as KMS ciphertext;
/// request receipts contain hashes. No database lock crosses a KMS request.
pub async fn handle(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
    discovery: Option<&Discovery>,
) -> Result<Value, Error> {
    if action == "DescribeWebhookKey" {
        let key = required(input, "KmsKeyIdentifier")?;
        let remote = if let Some(token) = supplied(input, "Token")? {
            uuid::Uuid::parse_str(&token).map_err(|_| invalid("Invalid webhook ownership token"))?;
            match receipt(&*store.lock()?, ctx, &token)? {
                Some((_, _, _, _, true)) => return Err(not_found("Webhook secret ownership was released")),
                Some((_, _, _, remote, false)) => remote,
                None => !cfg!(feature = "kms"),
            }
        } else { !cfg!(feature = "kms") };
        return describe_key(store, ctx, key, remote, discovery).await;
    }
    let token = required(input, "Token")?;
    uuid::Uuid::parse_str(token).map_err(|_| invalid("Invalid webhook ownership token"))?;
    if action == "ReleaseWebhookSecret" {
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        if let Some((_, arn, _, _, false)) = receipt(&tx, ctx, token)? {
            match load(&tx, ctx, &arn) {
                Ok(mut secret) if secret["OwningService"] == "events-webhook" => {
                    if input["ForceDelete"] == true {
                        tx.execute("DELETE FROM secrets WHERE arn=?1", [&arn])?;
                    } else if secret.get("DeletedDate").is_none_or(Value::is_null) {
                        secret["DeletedDate"] = json!(now() + 30.0 * 86400.0);
                        save(&tx, &secret)?;
                    }
                }
                Ok(_) => return Err(Error::internal("Webhook secret ownership changed")),
                Err(e) if e.code == "ResourceNotFoundException" => {}
                Err(e) => return Err(e),
            }
        }
        tx.execute("INSERT INTO secret_webhook_owners(account,region,token,request,arn,auth,remote_kms,released) VALUES(?1,?2,?3,'','','',0,1) ON CONFLICT(account,region,token) DO UPDATE SET released=1",params![ctx.account,ctx.region,token])?;
        tx.commit()?;
        return Ok(json!({"Token":token,"Released":true}));
    }
    if action == "DescribeWebhookSecretChange" {
        let operation = required(input, "OperationToken")?;
        let db = store.lock()?;
        owned(&db, ctx, token)?;
        let result: Option<String> = db.query_row("SELECT result FROM secret_webhook_changes WHERE account=?1 AND region=?2 AND token=?3 AND operation=?4", params![ctx.account,ctx.region,token,operation], |r|r.get(0)).optional()?;
        return serde_json::from_str(
            &result.ok_or_else(|| not_found("Webhook credential operation has not committed"))?,
        )
        .map_err(Into::into);
    }
    if action == "DescribeWebhookSecret" {
        let db = store.lock()?;
        let (secret, _, _) = owned(&db, ctx, token)?;
        let mut result = metadata(&secret);
        result["Token"] = json!(token);
        result["DeletedDate"] = secret["DeletedDate"].clone();
        return Ok(result);
    }
    if action == "AcquireWebhookSecret" {
        let owner = required(input, "Owner")?;
        let prefix = format!(
            "arn:{}:events:{}:{}:event-sourcev2/webhook/",
            ctx.partition(),
            ctx.region,
            ctx.account
        );
        let tail = owner
            .strip_prefix(&prefix)
            .ok_or_else(|| invalid("Invalid webhook source owner"))?;
        let (name, id) = tail
            .split_once('/')
            .ok_or_else(|| invalid("Invalid webhook source owner"))?;
        if name.is_empty()
            || id.len() != 25
            || !id
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
        {
            return Err(invalid("Invalid webhook source owner"));
        }
        let auth = required(input, "AuthType")?;
        if !matches!(auth, "STATIC_TOKEN" | "BASIC" | "HMAC") {
            return Err(invalid("Invalid webhook authentication type"));
        }
        let request = fingerprint(input);
        let previous = receipt(&*store.lock()?, ctx, token)?;
        if let Some((old, _, _, _, released)) = previous {
            if released {
                return Err(not_found("Webhook secret ownership was released"));
            }
            if old != request {
                return Err(Error::new(
                    "IdempotentParameterMismatchException",
                    "Webhook ownership token was reused",
                ));
            }
            return Ok(metadata(&owned(&*store.lock()?, ctx, token)?.0));
        }
        let value = initial(input, auth)?;
        let remote = !cfg!(feature = "kms");
        let key_input = supplied(input, "KmsKeyIdentifier")?;
        let key = key(store, ctx, key_input.as_deref(), remote, discovery).await?;
        let name = format!("events-webhook!{token}");
        let arn = format!(
            "arn:{}:secretsmanager:{}:{}:secret:{name}-{}",
            ctx.partition(),
            ctx.region,
            ctx.account,
            &token.replace('-', "")[..6]
        );
        let mut secret = json!({"ARN":arn,"Name":name,"OwningService":"events-webhook","CreatedDate":now(),"LastChangedDate":now(),"KmsKeyId":key,"Tags":[{"Key":"aws:secretsmanager:owningService","Value":"events-webhook"}]});
        let mut version = encrypt(
            store,
            ctx,
            &secret,
            token,
            &json!({"SecretString":value}),
            remote,
            discovery,
        )
        .await?;
        version["CreatedDate"] = secret["CreatedDate"].clone();
        version["VersionStages"] = json!(["AWSCURRENT"]);
        if let Some(id) = key_input {
            secret["KmsKeyId"] = json!(id);
        }
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        if let Some((old, _, _, _, released)) = receipt(&tx, ctx, token)? {
            if released {
                return Err(not_found("Webhook secret ownership was released"));
            }
            if old != request {
                return Err(Error::new(
                    "IdempotentParameterMismatchException",
                    "Webhook ownership token was reused",
                ));
            }
            return Ok(metadata(&owned(&tx, ctx, token)?.0));
        }
        tx.execute(
            "INSERT INTO secrets(arn,account,region,name,document) VALUES(?1,?2,?3,?4,?5)",
            params![arn, ctx.account, ctx.region, name, secret.to_string()],
        )?;
        tx.execute(
            "INSERT INTO secret_versions(arn,id,document) VALUES(?1,?2,?3)",
            params![arn, token, version.to_string()],
        )?;
        tx.execute("INSERT INTO secret_webhook_owners(account,region,token,request,arn,auth,remote_kms,released) VALUES(?1,?2,?3,?4,?5,?6,?7,0)",params![ctx.account,ctx.region,token,request,arn,auth,remote])?;
        tx.commit()?;
        return Ok(metadata(&secret));
    }
    if !matches!(action, "RotateWebhookSecret" | "UpdateWebhookSecretKey") {
        return Err(Error::unsupported(action));
    }
    let operation = required(input, "OperationToken")?;
    if !(32..=64).contains(&operation.len())
        || !operation
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        return Err(invalid("Invalid webhook operation token"));
    }
    let request = fingerprint(&json!([action, input]));
    for _ in 0..3 {
        let (before, auth, remote, versions) = {
            let db = store.lock()?;
            let (secret, auth, remote) = owned(&db, ctx, token)?;
            if let Some(result) = replay(&db, ctx, token, operation, &request)? {
                return Ok(result);
            }
            active(&secret)?;
            let values = labeled_versions(&db, required(&secret, "ARN")?)?;
            (secret, auth, remote, values)
        };
        let arn = required(&before, "ARN")?;
        let (current_id, current) = versions
            .iter()
            .find(|(_, v)| stages(v).iter().any(|s| s == "AWSCURRENT"))
            .ok_or_else(|| not_found("Webhook secret has no current credential"))?;
        let mut prepared = before.clone();
        let mut changed = versions.clone();
        let version_id;
        if action == "RotateWebhookSecret" {
            let current = decrypt(store, ctx, arn, current_id, current, remote, discovery).await?;
            let supplied = supplied(input, "SecretValue")?;
            let value = supplied.map(Ok).unwrap_or_else(generated)?;
            let replacement = if auth == "BASIC" {
                let basic_value: Value = serde_json::from_str(required(&current, "SecretString")?)?;
                basic(required(&basic_value, "username")?, &value)
            } else {
                value
            };
            if current["SecretString"] == replacement {
                version_id = current_id.clone();
            } else {
                if load_version(&*store.lock()?, arn, operation)?.is_some() {
                    return Err(Error::new(
                        "ResourceExistsException",
                        "The rotation version already exists without a matching operation receipt",
                    ));
                }
                // Resolve the configured key for the new version; old versions keep their own key ARN.
                let default = before["KmsKeyId"]
                    .as_str()
                    .filter(|id| !id.contains("alias/aws/secretsmanager"));
                let resolved = if default.is_some_and(|id| id.contains(":key/")) {
                    default.unwrap().to_owned()
                } else {
                    key(store, ctx, default, remote, discovery).await?
                };
                let mut encryption = before.clone();
                encryption["KmsKeyId"] = json!(resolved);
                let mut version = encrypt(
                    store,
                    ctx,
                    &encryption,
                    operation,
                    &json!({"SecretString":replacement}),
                    remote,
                    discovery,
                )
                .await?;
                version["CreatedDate"] = json!(now());
                version["VersionStages"] = json!([]);
                changed.insert(operation.into(), version);
                move_stage(&mut changed, "AWSCURRENT", Some(operation));
                prepared["LastChangedDate"] = json!(now());
                prepared["LastRotatedDate"] = prepared["LastChangedDate"].clone();
                version_id = operation.to_owned();
            }
        } else {
            let requested = supplied(input, "KmsKeyIdentifier")?;
            let resolved = key(store, ctx, requested.as_deref(), remote, discovery).await?;
            let mut encryption = before.clone();
            encryption["KmsKeyId"] = json!(resolved);
            let metadata_key = requested
                .map(Value::String)
                .unwrap_or(encryption["KmsKeyId"].clone());
            if before["KmsKeyId"] != metadata_key {
                for (id, version) in &versions {
                    let value = decrypt(store, ctx, arn, id, version, remote, discovery).await?;
                    let payload =
                        encrypt(store, ctx, &encryption, id, &value, remote, discovery).await?;
                    let item = changed.get_mut(id).unwrap();
                    for field in ["SecretString", "SecretBinary", "KmsCiphertext", "KmsKeyId"] {
                        item.as_object_mut().unwrap().remove(field);
                    }
                    for (field, value) in payload.as_object().unwrap() {
                        item[field] = value.clone();
                    }
                }
                prepared["KmsKeyId"] = metadata_key;
                prepared["LastChangedDate"] = json!(now());
            }
            version_id = current_id.clone();
        }
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        let (mut secret, _, _) = owned(&tx, ctx, token)?;
        if let Some(result) = replay(&tx, ctx, token, operation, &request)? {
            return Ok(result);
        }
        active(&secret)?;
        if secret["ARN"] != before["ARN"]
            || secret["KmsKeyId"] != before["KmsKeyId"]
            || labeled_versions(&tx, arn)? != versions
        {
            continue;
        }
        if action == "RotateWebhookSecret"
            && version_id == operation
            && load_version(&tx, arn, operation)?.is_some()
        {
            return Err(Error::new(
                "ResourceExistsException",
                "The rotation version already exists without a matching operation receipt",
            ));
        }
        // Merge only fields this operation owns; concurrent tags and access times survive.
        for field in ["KmsKeyId", "LastChangedDate", "LastRotatedDate"] {
            if let Some(value) = prepared.get(field) {
                secret[field] = value.clone();
            }
        }
        save_versions(&tx, arn, &changed)?;
        save(&tx, &secret)?;
        let mut result = metadata(&secret);
        result["VersionId"] = json!(version_id);
        tx.execute("INSERT INTO secret_webhook_changes(account,region,token,operation,request,result) VALUES(?1,?2,?3,?4,?5,?6)",params![ctx.account,ctx.region,token,operation,request,result.to_string()])?;
        tx.commit()?;
        return Ok(result);
    }
    Err(Error::new(
        "InvalidRequestException",
        "Webhook secret changed during credential update; retry",
    ))
}

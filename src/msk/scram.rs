use super::{App, Broker, Context, Error, bad, cluster, missing, required, runtime_error};
use base64::Engine;
use rusqlite::{OptionalExtension, params};
use serde_json::{Value, json};
use std::{
    sync::{Arc, Weak},
    time::Duration,
};

fn association(app: &App, cluster: &str, secret: &str) -> Result<Option<Value>, Error> {
    let saved: Option<String> = app
        .store
        .lock()?
        .query_row(
            "SELECT info FROM msk_scram WHERE cluster_arn=?1 AND secret_arn=?2",
            params![cluster, secret],
            |r| r.get(0),
        )
        .optional()?;
    saved
        .map(|value| serde_json::from_str(&value).map_err(Into::into))
        .transpose()
}
fn save(app: &App, cluster: &str, secret: &str, info: &Value) -> Result<(), Error> {
    app.store.lock()?.execute(
        "UPDATE msk_scram SET info=?3 WHERE cluster_arn=?1 AND secret_arn=?2",
        params![cluster, secret, info.to_string()],
    )?;
    Ok(())
}
fn brokers(app: &App, ctx: &Context, arn: &str) -> Result<Vec<Broker>, Error> {
    let db = app.store.lock()?;
    let info = cluster(&db, ctx, arn)?;
    super::serverless::provisioned(&info)?;
    if !matches!(info["state"].as_str(), Some("ACTIVE" | "UPDATING")) {
        return Err(bad(
            "The cluster must have active brokers to synchronize SCRAM secrets",
        ));
    }
    let saved: String = db.query_row(
        "SELECT brokers FROM msk_clusters WHERE arn=?1",
        [arn],
        |r| r.get(0),
    )?;
    Ok(serde_json::from_str(&saved)?)
}

async fn secret_request(
    app: &App,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    // Keep explicitly colocated modules authoritative, even when discovery is
    // configured for unrelated services such as EC2 or Logs.
    #[cfg(feature = "secretsmanager")]
    {
        aws_mock::secretsmanager::handle(&app.store, ctx, action, input)
    }
    #[cfg(not(feature = "secretsmanager"))]
    {
        let services = app.services.as_ref().ok_or_else(|| {
            Error::unsupported("SCRAM secret synchronization requires Secrets Manager")
        })?;
        services
            .json(
                ctx,
                "secretsmanager",
                &format!("secretsmanager.{action}"),
                input,
            )
            .await
    }
}

async fn describe(app: &App, ctx: &Context, arn: &str) -> Result<Value, Error> {
    secret_request(app, ctx, "DescribeSecret", &json!({"SecretId":arn})).await
}

async fn credentials(
    app: &App,
    ctx: &Context,
    secret: &Value,
) -> Result<(String, String, String), Error> {
    let arn = required(secret, "ARN")?;
    let key = secret["KmsKeyId"]
        .as_str()
        .ok_or_else(|| bad("SCRAM secrets require a customer-managed symmetric KMS key"))?;
    #[cfg(feature = "kms")]
    let key = aws_mock::kms::handle(&app.store, ctx, "DescribeKey", &json!({"KeyId":key}))?;
    #[cfg(not(feature = "kms"))]
    let key = app
        .services
        .as_ref()
        .ok_or_else(|| Error::unsupported("SCRAM secret validation requires KMS"))?
        .json(
            ctx,
            "kms",
            "TrentService.DescribeKey",
            &json!({"KeyId":key}),
        )
        .await?;
    if key["KeyMetadata"]["KeyManager"] != "CUSTOMER"
        || key["KeyMetadata"]["KeySpec"] != "SYMMETRIC_DEFAULT"
        || key["KeyMetadata"]["KeyUsage"] != "ENCRYPT_DECRYPT"
    {
        return Err(bad(
            "SCRAM secrets require a customer-managed symmetric KMS key",
        ));
    }
    let version = current_version(secret)?;
    let value = secret_request(
        app,
        ctx,
        "GetSecretValue",
        &json!({"SecretId":arn,"VersionId":version,"VersionStage":"AWSCURRENT"}),
    )
    .await?;
    let invalid = || {
        Error::new(
            "InvalidSecretArn",
            "The secret must contain nonempty username and password fields",
        )
    };
    let data: Value = serde_json::from_str(value["SecretString"].as_str().ok_or_else(invalid)?)
        .map_err(|_| invalid())?;
    let username = match &data["username"] {
        Value::String(v) => v.clone(),
        Value::Number(v) => v.to_string(),
        _ => return Err(invalid()),
    };
    let password = match &data["password"] {
        Value::String(v) => v.clone(),
        Value::Bool(v) => v.to_string(),
        _ => return Err(invalid()),
    };
    if username.trim().is_empty()
        || password.trim().is_empty()
        || username.chars().any(char::is_control)
        || matches!(username.as_str(), "." | "..")
    {
        return Err(invalid());
    }
    if !username.is_ascii() || username.contains([',', '=']) {
        return Err(Error::unsupported(
            "Native MSK SCRAM usernames containing non-ASCII characters, commas or equals signs",
        ));
    }
    Ok((
        username,
        password,
        required(&value, "VersionId")?.to_owned(),
    ))
}
fn current_version(secret: &Value) -> Result<&str, Error> {
    secret["VersionIdsToStages"]
        .as_object()
        .and_then(|versions| {
            versions.iter().find(|(_, stages)| {
                stages
                    .as_array()
                    .is_some_and(|stages| stages.iter().any(|stage| stage == "AWSCURRENT"))
            })
        })
        .map(|(id, _)| id.as_str())
        .ok_or_else(|| Error::new("InvalidSecretArn", "The secret has no AWSCURRENT version"))
}

async fn controller<'a>(app: &App, brokers: &'a [Broker]) -> Result<&'a Broker, Error> {
    // Native user mutations redirect to the controller. Each local broker has its
    // own admin port, so a hostname-only native redirect cannot address it correctly.
    let partition: Value = app
        .brokers
        .http
        .get(format!(
            "http://127.0.0.1:{}/v1/partitions/redpanda/controller/0",
            brokers[0].admin
        ))
        .send()
        .await
        .and_then(reqwest::Response::error_for_status)
        .map_err(runtime_error)?
        .json()
        .await
        .map_err(runtime_error)?;
    partition["leader_id"]
        .as_u64()
        .and_then(|id| brokers.get(id as usize))
        .ok_or_else(|| runtime_error("Kafka controller is not available"))
}

async fn delete_user(
    app: &App,
    cluster: &str,
    brokers: &[Broker],
    username: &str,
) -> Result<(), Error> {
    let broker = controller(app, brokers).await?;
    // If several secrets own one Kafka username, surviving associations must reapply.
    app.store.lock()?.execute("UPDATE msk_scram SET info=json_set(info,'$.versionId',NULL) WHERE cluster_arn=?1 AND json_extract(info,'$.username')=?2",params![cluster,username])?;
    let username =
        percent_encoding::utf8_percent_encode(username, percent_encoding::NON_ALPHANUMERIC);
    let response = app
        .brokers
        .http
        .delete(format!(
            "http://127.0.0.1:{}/v1/security/users/{username}",
            broker.admin
        ))
        .send()
        .await
        .map_err(runtime_error)?;
    if response.status() != reqwest::StatusCode::NOT_FOUND {
        response.error_for_status().map_err(runtime_error)?;
    }
    Ok(())
}
async fn put_user(
    app: &App,
    brokers: &[Broker],
    username: &str,
    password: &str,
) -> Result<(), Error> {
    let broker = controller(app, brokers).await?;
    let base = format!("http://127.0.0.1:{}/v1/security/users", broker.admin);
    let users: Vec<String> = app
        .brokers
        .http
        .get(&base)
        .send()
        .await
        .and_then(reqwest::Response::error_for_status)
        .map_err(runtime_error)?
        .json()
        .await
        .map_err(runtime_error)?;
    let request = if users.iter().any(|user| user == username) {
        app.brokers.http.put(format!(
            "{base}/{}",
            percent_encoding::utf8_percent_encode(username, percent_encoding::NON_ALPHANUMERIC)
        ))
    } else {
        app.brokers.http.post(base)
    };
    request
        .json(&json!({"username":username,"password":password,"algorithm":"SCRAM-SHA-512"}))
        .send()
        .await
        .and_then(reqwest::Response::error_for_status)
        .map_err(runtime_error)?;
    Ok(())
}

async fn synchronize(
    app: &App,
    ctx: &Context,
    cluster: &str,
    secret: &str,
    brokers: &[Broker],
) -> Result<(), Error> {
    let mut info = association(app, cluster, secret)?.ok_or_else(missing)?;
    if let Some(previous) = info["previousUsername"].as_str() {
        delete_user(app, cluster, brokers, previous).await?;
        info.as_object_mut()
            .expect("association")
            .remove("previousUsername");
        save(app, cluster, secret, &info)?;
    }
    if info["state"] == "DELETING" {
        if info["revoked"] != true {
            delete_user(app, cluster, brokers, required(&info, "username")?).await?;
        }
        app.store.lock()?.execute(
            "DELETE FROM msk_scram WHERE cluster_arn=?1 AND secret_arn=?2",
            params![cluster, secret],
        )?;
        return Ok(());
    }
    let secret_info = match describe(app, ctx, secret).await {
        Ok(value) if value.get("DeletedDate").is_none() => Some(value),
        Ok(_) => None,
        Err(error) if error.code == "ResourceNotFoundException" => None,
        Err(error) => return Err(error),
    };
    let Some(secret_info) = secret_info else {
        if info["revoked"] != true {
            delete_user(app, cluster, brokers, required(&info, "username")?).await?;
            info["revoked"] = json!(true);
            info["versionId"] = Value::Null;
            save(app, cluster, secret, &info)?;
        }
        return Ok(());
    };
    if info["state"] == "ACTIVE"
        && info["revoked"] != true
        && info["versionId"] == current_version(&secret_info)?
    {
        return Ok(());
    }
    let (username, password, version) = credentials(app, ctx, &secret_info).await?;
    // DeleteCluster can mark the cluster while remote lookups are in flight.
    self::brokers(app, ctx, cluster)?;
    if info["username"] != username {
        if info["revoked"] != true {
            info["previousUsername"] = info["username"].clone();
        }
        info["revoked"] = json!(false);
        info["username"] = json!(username);
        info["versionId"] = Value::Null;
        save(app, cluster, secret, &info)?;
        if let Some(previous) = info["previousUsername"].as_str() {
            delete_user(app, cluster, brokers, previous).await?;
        }
        info.as_object_mut()
            .expect("association")
            .remove("previousUsername");
        save(app, cluster, secret, &info)?;
    }
    put_user(app, brokers, &username, &password).await?;
    info["state"] = json!("ACTIVE");
    info["revoked"] = json!(false);
    info["versionId"] = json!(version);
    save(app, cluster, secret, &info)
}

pub async fn batch(
    app: &Arc<App>,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let arn = required(input, "clusterArn")?;
    let _guard = app.brokers.scram_changes.lock().await;
    let brokers = brokers(app, ctx, arn)?;
    if !brokers.iter().any(|broker| broker.kafka_scram.is_some()) {
        return Err(bad(
            "SASL/SCRAM client authentication must be enabled for the cluster",
        ));
    }
    let secrets = input["secretArnList"]
        .as_array()
        .filter(|v| !v.is_empty() && v.len() <= 10)
        .ok_or_else(|| bad("secretArnList must contain 1 to 10 ARNs"))?;
    for value in secrets {
        value
            .as_str()
            .filter(|v| !v.trim().is_empty())
            .ok_or_else(|| bad("Invalid secret ARN"))?;
    }
    let associating = action == "BatchAssociateScramSecret";
    if associating
        && !cfg!(all(feature = "secretsmanager", feature = "kms"))
        && app.services.is_none()
    {
        return Err(Error::unsupported(
            "SCRAM association requires Secrets Manager and KMS",
        ));
    }
    let prefix = format!(
        "arn:{}:secretsmanager:{}:{}:secret:AmazonMSK_",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    let mut errors = Vec::new();
    for secret in secrets {
        let secret = secret.as_str().expect("validated ARN");
        let prepared = async {
            let existing = association(app, arn, secret)?;
            if associating {
                if !secret.starts_with(&prefix) {
                    return Err(bad(
                        "SCRAM secrets must use the AmazonMSK_ prefix and belong to the cluster's account, region and partition",
                    ));
                }
                if existing
                    .as_ref()
                    .is_some_and(|info| info["state"] == "DELETING")
                {
                    return Err(Error::new(
                        "InvalidSecretArn",
                        "The secret is being disassociated",
                    ));
                }
                let meta = describe(app, ctx, secret).await?;
                if meta["ARN"] != secret || meta.get("DeletedDate").is_some() {
                    return Err(Error::new("InvalidSecretArn", "The secret is unavailable"));
                }
                let (username, _, _) = credentials(app, ctx, &meta).await?;
                self::brokers(app, ctx, arn)?;
                if existing.is_none() {
                    let info = json!({"state":"ASSOCIATING","username":username,"versionId":null});
                    app.store.lock()?.execute(
                        "INSERT INTO msk_scram(cluster_arn,secret_arn,info) VALUES (?1,?2,?3)",
                        params![arn, secret, info.to_string()],
                    )?;
                }
            } else {
                let mut info = existing.ok_or_else(|| {
                    Error::new("InvalidSecretArn", "The secret is not associated")
                })?;
                info["state"] = json!("DELETING");
                save(app, arn, secret, &info)?;
            }
            Ok(())
        }
        .await;
        let result = match prepared {
            Ok(()) => synchronize(app, ctx, arn, secret, &brokers).await,
            Err(error) => Err(error),
        };
        if let Err(error) = result {
            let code = if error.status.is_client_error() && error.code != "NotImplemented" {
                "InvalidSecretArn"
            } else {
                &error.code
            };
            errors.push(json!({"secretArn":secret,"errorCode":code,"errorMessage":error.message}));
        }
    }
    Ok(json!({"clusterArn":arn,"unprocessedScramSecrets":errors}))
}

pub fn list(app: &App, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let arn = required(input, "clusterArn")?;
    let db = app.store.lock()?;
    super::serverless::provisioned(&cluster(&db, ctx, arn)?)?;
    let limit = match input.get("maxResults") {
        None => 100,
        Some(v) => v
            .as_i64()
            .or_else(|| v.as_str()?.parse().ok())
            .filter(|n| (1..=100).contains(n))
            .ok_or_else(|| bad("maxResults must be between 1 and 100"))?,
    };
    let mut after = String::new();
    if let Some(token) = input.get("nextToken") {
        let invalid = || bad("Invalid nextToken for this SCRAM secret list");
        let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(
                token
                    .as_str()
                    .filter(|s| s.len() <= 4096)
                    .ok_or_else(invalid)?,
            )
            .map_err(|_| invalid())?;
        let token: Value = serde_json::from_slice(&bytes).map_err(|_| invalid())?;
        if token["scope"] != json!([ctx.account, ctx.region, arn]) {
            return Err(invalid());
        }
        after = token["after"].as_str().ok_or_else(invalid)?.to_owned();
    }
    let mut statement=db.prepare("SELECT secret_arn FROM msk_scram WHERE cluster_arn=?1 AND secret_arn>?2 AND json_extract(info,'$.state')!='ASSOCIATING' ORDER BY secret_arn LIMIT ?3")?;
    let mut arns = statement
        .query_map(params![arn, after, limit + 1], |r| r.get::<_, String>(0))?
        .collect::<Result<Vec<_>, _>>()?;
    let more = arns.len() > limit as usize;
    arns.truncate(limit as usize);
    let mut result = json!({"secretArnList":arns});
    if more {
        result["nextToken"] = json!(
            base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(
                json!({"scope":[ctx.account,ctx.region,arn],"after":arns.last().expect("page")})
                    .to_string()
            )
        );
    }
    Ok(result)
}

pub async fn reconcile(app: &App, startup: bool) -> Result<(), Error> {
    let rows = {
        let db = app.store.lock()?;
        let mut statement=db.prepare("SELECT c.account,c.region,c.arn,c.brokers,s.secret_arn FROM msk_clusters c JOIN msk_scram s ON s.cluster_arn=c.arn WHERE json_extract(c.info,'$.state') IN ('ACTIVE','UPDATING') ORDER BY c.arn,s.secret_arn")?;
        statement
            .query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, String>(4)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?
    };
    for (account, region, cluster, brokers, secret) in rows {
        let _guard = app.brokers.scram_changes.lock().await;
        let context = Context {
            identity: None,
            access_key: String::new(),
            account,
            region,
            endpoint: app.endpoint.clone(),
        };
        let current = {
            let db = app.store.lock()?;
            match super::cluster(&db, &context, &cluster) {
                Ok(info) => info,
                Err(error) if error.code == "NotFoundException" => continue,
                Err(error) => return Err(error),
            }
        };
        if !matches!(current["state"].as_str(), Some("ACTIVE" | "UPDATING")) {
            continue;
        }
        let brokers: Vec<Broker> = serde_json::from_str(&brokers)?;
        if let Err(error) = synchronize(app, &context, &cluster, &secret, &brokers).await {
            // Invalid or unreadable rotations leave the last working credentials in place.
            tracing::debug!(arn=%cluster,secret=%secret,code=%error.code,"SCRAM synchronization will retry");
            if startup
                && association(app, &cluster, &secret)?.is_some_and(|info| {
                    info["state"] == "DELETING" || info.get("previousUsername").is_some()
                })
            {
                return Err(error);
            }
        }
    }
    Ok(())
}
pub async fn monitor(app: Weak<App>) {
    let mut interval = tokio::time::interval(Duration::from_secs(1));
    loop {
        interval.tick().await;
        let Some(app) = app.upgrade() else {
            return;
        };
        if let Err(error) = reconcile(&app, false).await {
            tracing::error!(code=%error.code,"Cannot synchronize SCRAM associations");
        }
    }
}

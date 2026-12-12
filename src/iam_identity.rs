//! Current IAM user/role policy inputs and validated independent-owner responses.
use crate::{Context, Error};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};

pub(crate) fn snapshot(db: &Connection, caller: &Context, id: &str) -> Result<Value, Error> {
    let mut policies = Vec::new();
    let mut boundary = Value::Null;
    let mut selected = Value::Null;
    if let Some(entity) = entity(db, caller, id)? {
        collect(db, caller, &entity, &mut policies)?;
        if let Some(groups) = entity["Groups"].as_array() {
            for group in groups {
                let name = group
                    .as_str()
                    .ok_or_else(|| Error::internal("Invalid IAM group"))?;
                let value:Option<String>=db.query_row("SELECT document FROM iam_resources WHERE account=?1 AND partition=?2 AND kind='Group' AND name=?3",params![caller.account,caller.partition(),name],|r|r.get(0)).optional()?;
                if let Some(value) = value {
                    collect(db, caller, &serde_json::from_str(&value)?, &mut policies)?;
                }
            }
        }
        if let Some(arn) = entity["PermissionsBoundary"]["PermissionsBoundaryArn"].as_str() {
            boundary = managed(db, caller, arn)?;
        }
        selected = json!({});
        for key in ["Arn", "UserId", "RoleId", "UserName", "RoleName", "Tags"] {
            if let Some(value) = entity.get(key) {
                selected[key] = value.clone();
            }
        }
    }
    if selected.is_null() && id == caller.account && table(db, "iam_resources")? {
        selected = json!({"Arn":format!("arn:{}:iam::{}:root",caller.partition(),caller.account),"UserId":id});
    }
    let arns = caller.identity.as_ref().map(|v| &v["SessionPolicyArns"]).unwrap_or(&Value::Null);
    let mut session = Vec::new();
    if selected.is_object() {
        for arn in arns.as_array().into_iter().flatten() {
            session.push(managed(db, caller, arn.as_str().ok_or_else(denied)?).map_err(|_|denied())?);
        }
    }
    Ok(json!({"IdentityId":id,"Entity":selected,"Policies":policies,"Boundary":boundary,"SessionPolicies":session,"SessionPolicyArns":arns}))
}

fn table(db: &Connection, name: &str) -> Result<bool, Error> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name=?1)",
        [name],
        |r| r.get(0),
    )?)
}
fn required<'a>(value: &'a Value, key: &str) -> Result<&'a str, Error> {
    value[key]
        .as_str()
        .ok_or_else(|| Error::internal(format!("Invalid IAM policy {key}")))
}
fn entity(db: &Connection, caller: &Context, id: &str) -> Result<Option<Value>, Error> {
    if !table(db, "iam_resources")? {
        return Ok(None);
    }
    let value:Option<String>=db.query_row("SELECT document FROM iam_resources WHERE account=?1 AND partition=?2 AND kind IN ('User','Role') AND (json_extract(document,'$.UserId')=?3 OR json_extract(document,'$.RoleId')=?3)",params![caller.account,caller.partition(),id],|r|r.get(0)).optional()?;
    Ok(value.map(|s| serde_json::from_str(&s)).transpose()?)
}
pub(crate) fn managed(db: &Connection, caller: &Context, arn: &str) -> Result<Value, Error> {
    if let Some(path) = arn.strip_prefix(&format!("arn:{}:iam::aws:policy/", caller.partition())) {
        return crate::iam_catalog::catalog()
            .get(path)
            .and_then(|v| v.get("Document"))
            .cloned()
            .ok_or_else(|| Error::unsupported("Unknown AWS managed policy"));
    }
    let value:Option<String>=db.query_row("SELECT document FROM iam_resources WHERE account=?1 AND partition=?2 AND kind='Policy' AND json_extract(document,'$.Arn')=?3",params![caller.account,caller.partition(),arn],|r|r.get(0)).optional()?;
    let value: Value =
        serde_json::from_str(&value.ok_or_else(|| Error::internal("Missing attached policy"))?)?;
    let version = required(&value, "DefaultVersionId")?;
    Ok(serde_json::from_str(required(
        &value["Versions"][version],
        "Document",
    )?)?)
}
fn collect(
    db: &Connection,
    caller: &Context,
    entity: &Value,
    policies: &mut Vec<Value>,
) -> Result<(), Error> {
    if let Some(inline) = entity["InlinePolicies"].as_object() {
        for value in inline.values() {
            policies.push(serde_json::from_str(
                value
                    .as_str()
                    .ok_or_else(|| Error::internal("Invalid inline policy"))?,
            )?);
        }
    }
    if let Some(attached) = entity["AttachedPolicies"].as_array() {
        for arn in attached {
            policies.push(managed(
                db,
                caller,
                arn.as_str()
                    .ok_or_else(|| Error::internal("Invalid policy ARN"))?,
            )?);
        }
    }
    Ok(())
}

#[cfg(all(feature = "lambda", feature = "discovery"))]
pub(crate) async fn policies_discovered(
    store: &crate::Store,
    caller: &Context,
    credential: &Value,
    services: Option<&crate::discovery::Discovery>,
) -> Result<Value, Error> {
    let identity = caller.identity.as_ref().ok_or_else(denied)?;
    let id = if credential["SessionType"] == "Federation" {
        credential["IssuerId"]
            .as_str()
            .ok_or_else(|| Error::unsupported("Federation issuer ID is missing"))?
    } else {
        required(identity, "UserId")?
            .split(':')
            .next()
            .expect("identity ID")
    };
    // Root has no IAM entity, but root-issued federation can reference managed policies.
    if id == caller.account {
        if identity["SessionPolicyArns"].as_array().is_none_or(Vec::is_empty)
            || table(&*store.lock()?, "iam_resources")?
        {
            return Ok(Value::Null);
        }
        return remote(services, caller, id).await;
    }
    let owner = {
        let db = store.lock()?;
        let saved:Option<String>=db.query_row("SELECT source FROM lambda_url_identities WHERE account=?1 AND partition=?2 AND id=?3",params![caller.account,caller.partition(),id],|r|r.get(0)).optional()?;
        match saved {
            Some(owner) if owner == "local" && entity(&db, caller, id)?.is_none() => {
                // Older releases could bind an independent identity locally while
                // discovery was absent. A store with no IAM catalog never owned it.
                // A missing identity in a retained local catalog must fail closed.
                if table(&db, "iam_resources")? {
                    return Err(denied());
                }
                db.execute("UPDATE lambda_url_identities SET source='iam' WHERE account=?1 AND partition=?2 AND id=?3", params![caller.account, caller.partition(), id])?;
                "iam".to_owned()
            }
            Some(owner) => owner,
            None => {
                let owner = if entity(&db, caller, id)?.is_some() {
                    "local"
                } else {
                    "iam"
                };
                db.execute("INSERT INTO lambda_url_identities(account,partition,id,source) VALUES(?1,?2,?3,?4)",params![caller.account,caller.partition(),id,owner])?;
                owner.to_owned()
            }
        }
    };
    if owner == "local" {
        return Ok(Value::Null);
    }
    remote(services, caller, id).await
}

#[cfg(all(
    any(
        feature = "sqs",
        feature = "sns",
        feature = "lambda",
        feature = "logs",
        feature = "aps",
        feature = "elasticache",
        feature = "rdsdata",
        feature = "secretsmanager",
        feature = "ssm",
        feature = "sts", feature = "dynamodb", feature = "stepfunctions",
        feature = "kms"
    ),
    feature = "discovery"
))]
pub(crate) async fn remote(
    services: Option<&crate::discovery::Discovery>,
    caller: &Context,
    id: &str,
) -> Result<Value, Error> {
    let result = services
        .ok_or_else(denied)?
        .json(
            caller,
            "iam",
            "AwsEmulatedIam.GetFunctionUrlPolicies",
            &json!({"IdentityId":id,"SessionPolicyArns":caller.identity.as_ref().map(|v|&v["SessionPolicyArns"])}),
        )
        .await
        .map_err(|_| denied())?;
    if result["IdentityId"] != id
        || !result["Policies"].is_array()
        || !(result["Boundary"].is_null() || result["Boundary"].is_object())
    {
        return Err(denied());
    }
    if let Some(arns) = caller.identity.as_ref().and_then(|v|v["SessionPolicyArns"].as_array()).filter(|a|!a.is_empty()) {
        if result["SessionPolicyArns"] != json!(arns) || result["SessionPolicies"].as_array().is_none_or(|p|p.len()!=arns.len()) {
            return Err(denied());
        }
    }
    let selected = &result["Entity"];
    if !selected.is_null() {
        let prefix = format!("arn:{}:iam::{}:", caller.partition(), caller.account);
        if !selected.is_object()
            || (selected["UserId"] != id && selected["RoleId"] != id)
            || selected["Arn"]
                .as_str()
                .is_none_or(|v| !v.starts_with(&prefix))
        {
            return Err(denied());
        }
    }
    Ok(result)
}

fn denied() -> Error {
    let mut error = Error::new("AccessDeniedException", "Forbidden");
    error.status = axum::http::StatusCode::FORBIDDEN;
    error
}

#[cfg(all(test, feature = "lambda", feature = "discovery", feature = "iam"))]
mod tests {
    use super::*;

    #[tokio::test]
    async fn deleted_local_url_identity_cannot_skip_policies_or_switch_owners() {
        let directory = std::env::current_dir()
            .unwrap()
            .join(".work")
            .join(format!("lambda-iam-owner-{}", uuid::Uuid::new_v4()));
        let store = crate::Store::open(&directory.join("state.sqlite")).unwrap();
        let admin = Context {
            account: "000000000000".into(),
            region: "us-east-1".into(),
            endpoint: "http://localhost".into(),
            identity: None,
            access_key: "test".into(),
        };
        let user = crate::iam::handle(&store, &admin, "CreateUser", &json!({"UserName":"caller"}))
            .unwrap()["User"]
            .clone();
        let mut caller = admin.clone();
        caller.access_key = "ASIAsession".into();
        caller.identity = Some(json!({"Arn":user["Arn"],"UserId":user["UserId"]}));
        assert!(
            policies_discovered(&store, &caller, &json!({"SessionType":"Session"}), None)
                .await
                .unwrap()
                .is_null()
        );
        crate::iam::handle(&store, &admin, "DeleteUser", &json!({"UserName":"caller"})).unwrap();
        assert_eq!(
            policies_discovered(&store, &caller, &json!({"SessionType":"Session"}), None)
                .await
                .unwrap_err()
                .code,
            "AccessDeniedException"
        );
        assert_eq!(
            store
                .lock()
                .unwrap()
                .query_row(
                    "SELECT source FROM lambda_url_identities WHERE id=?1",
                    [user["UserId"].as_str().unwrap()],
                    |row| row.get::<_, String>(0),
                )
                .unwrap(),
            "local"
        );
        drop(store);
        std::fs::remove_dir_all(directory).unwrap();
    }
}

#[cfg(any(feature = "sns", feature = "secretsmanager", feature = "kms", feature = "rdsdata", feature = "ssm", feature = "sts", feature = "dynamodb", feature = "stepfunctions"))]
pub(crate) fn access_denied(ctx: &Context, action: &str, resource: &str) -> Error {
    Error {
        status: axum::http::StatusCode::FORBIDDEN,
        ..Error::new(
            "AccessDeniedException",
            format!(
                "User: {} is not authorized to perform: {action} on resource: {resource}",
                ctx.identity
                    .as_ref()
                    .and_then(|v| v["Arn"].as_str())
                    .unwrap_or("unknown")
            ),
        )
    }
}

#[cfg(all(feature = "discovery", any(feature = "sns", feature = "secretsmanager", feature = "kms", feature = "rdsdata", feature = "ssm", feature = "sts", feature = "dynamodb", feature = "stepfunctions")))]
pub(crate) async fn resolve(
    store: &crate::Store,
    ctx: &Context,
    services: Option<&crate::discovery::Discovery>,
    table: &'static str,
) -> Result<Option<Value>, Error> {
    let Some(id) = identity_id(ctx)? else { return Ok(None); };
    let source = {
        let db = store.lock()?;
        let saved: Option<String> = db.query_row(&format!("SELECT source FROM {table} WHERE account=?1 AND partition=?2 AND identity_id=?3"),params![ctx.account,ctx.partition(),id],|r|r.get(0)).optional()?;
        if let Some(source) = saved {
            source
        } else {
            let local = snapshot(&db, ctx, id)?["Entity"].is_object();
            let credentials: bool = db.query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='local_credentials')",
                [],
                |r| r.get(0),
            )?;
            let own_key = credentials
                && db.query_row(
                    "SELECT EXISTS(SELECT 1 FROM local_credentials WHERE id=?1)",
                    [&ctx.access_key],
                    |r| r.get::<_, bool>(0),
                )?;
            // Colocated STS can issue sessions for an independently owned IAM role.
            let source = if local || (own_key && ctx.access_key.starts_with("AKIA")) {
                "local"
            } else {
                "iam"
            };
            db.execute(&format!("INSERT INTO {table}(account,partition,identity_id,source) VALUES(?1,?2,?3,?4)"),params![ctx.account,ctx.partition(),id,source])?;
            source.to_owned()
        }
    };
    let snapshot = if source == "local" {
        snapshot(&*store.lock()?, ctx, id)?
    } else {
        remote(services, ctx, id)
            .await
            .map_err(|_| access_denied(ctx, "IAM policy lookup", "*"))?
    };
    if !snapshot["Entity"].is_object() {
        return Err(access_denied(ctx, "IAM policy lookup", "*"));
    }
    Ok(Some(snapshot))
}


#[cfg(any(feature = "sns", feature = "secretsmanager", feature = "kms", feature = "rdsdata", feature = "ssm", feature = "sts", feature = "dynamodb", feature = "stepfunctions"))]
pub(crate) fn identity_id(ctx: &Context) -> Result<Option<&str>, Error> {
    let Some(identity) = &ctx.identity else {
        if ctx.access_key.starts_with("AKIA") || ctx.access_key.starts_with("ASIA") {
            return Err(Error {
                status: axum::http::StatusCode::FORBIDDEN,
                ..Error::new(
                    "InvalidClientTokenId",
                    "The security token included in the request is invalid",
                )
            });
        }
        // Preserve the emulator's fake bootstrap credentials.
        return Ok(None);
    };
    if identity["Expiration"]
        .as_f64()
        .is_some_and(|v| v <= chrono::Utc::now().timestamp_millis() as f64 / 1000.0)
    {
        return Err(Error {
            status: axum::http::StatusCode::FORBIDDEN,
            ..Error::new("ExpiredToken", "The local session has expired")
        });
    }
    if identity["Arn"]
        .as_str()
        .is_some_and(|v| v.ends_with(":root"))
    {
        return Ok(None);
    }
    let id = if identity["SessionType"] == "Federation" {
        identity["IssuerId"].as_str()
    } else {
        identity["UserId"]
            .as_str()
            .and_then(|v| v.split(':').next())
    }
    .ok_or_else(|| access_denied(ctx, "IAM policy lookup", "*"))?;
    Ok(Some(id))
}

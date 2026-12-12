//! KMS management events, with cryptographic payloads omitted and account copies linked.
use super::*;
use crate::cloudtrail_capture;
use std::sync::OnceLock;

fn model() -> &'static Value {
    static MODEL: OnceLock<Value> = OnceLock::new();
    MODEL.get_or_init(|| {
        serde_json::from_str(include_str!("audit-shapes.json")).expect("KMS audit shapes")
    })
}

fn read_only(action: &str) -> bool {
    action.starts_with("Get")
        || action.starts_with("List")
        || action.starts_with("Describe")
        || matches!(
            action,
            "Encrypt"
                | "Decrypt"
                | "ReEncrypt"
                | "GenerateRandom"
                | "GenerateDataKey"
                | "GenerateDataKeyWithoutPlaintext"
                | "GenerateDataKeyPair"
                | "GenerateDataKeyPairWithoutPlaintext"
                | "Sign"
                | "Verify"
                | "GenerateMac"
                | "VerifyMac"
                | "DeriveSharedSecret"
                | "Encapsulate"
                | "Decapsulate"
        )
}

fn lower_first(name: &str) -> String {
    let mut chars = name.chars();
    chars
        .next()
        .into_iter()
        .flat_map(char::to_lowercase)
        .chain(chars)
        .collect()
}

// Only modeled, non-sensitive members enter audit storage. Map keys are user data.
fn fields(shape: &str, input: &Value) -> Option<Value> {
    let shape = &model()["shapes"][shape];
    if shape["sensitive"] == true {
        return None;
    }
    match shape["type"].as_str()? {
        "blob" => None,
        "structure" => {
            let mut result = serde_json::Map::new();
            for (name, child) in shape["members"].as_object()? {
                if matches!(name.as_str(), "GrantToken" | "GrantTokens") {
                    continue;
                }
                if let Some(value) = input.get(name).and_then(|v| fields(child.as_str()?, v)) {
                    result.insert(lower_first(name), value);
                }
            }
            Some(Value::Object(result))
        }
        "list" => Some(Value::Array(
            input
                .as_array()?
                .iter()
                .filter_map(|v| fields(shape["member"].as_str()?, v))
                .collect(),
        )),
        "map" => Some(Value::Object(
            input
                .as_object()?
                .iter()
                .filter_map(|(k, v)| Some((k.clone(), fields(shape["value"].as_str()?, v)?)))
                .collect(),
        )),
        "string" if input.is_string() => Some(input.clone()),
        "boolean" if input.is_boolean() => Some(input.clone()),
        "integer" | "long" | "double" | "timestamp" if input.is_number() => Some(input.clone()),
        _ => None,
    }
}

fn resource(arn: &str) -> Value {
    json!({"ARN":arn,"accountId":arn.split(':').nth(4),"type":"AWS::KMS::Key"})
}

// Audit lookup must not create managed keys, rotate material or change expiry state.
fn key_arn(db: &Connection, ctx: &Context, id: &str) -> Result<Option<String>, Error> {
    let (account, id) = if id.starts_with("arn:") {
        let Some(rest) = id.strip_prefix(&format!("arn:{}:kms:{}:", ctx.partition(), ctx.region))
        else {
            return Ok(None);
        };
        let Some((account, resource)) = rest.split_once(':') else {
            return Ok(None);
        };
        if account.len() != 12
            || !account.bytes().all(|b| b.is_ascii_digit())
            || !(resource.starts_with("key/") || resource.starts_with("alias/"))
        {
            return Ok(None);
        }
        (account, resource)
    } else {
        (ctx.account.as_str(), id)
    };
    Ok(if id.starts_with("alias/") {
        db.query_row("SELECT json_extract(k.metadata,'$.Arn') FROM kms_aliases a JOIN kms_keys k ON k.id=a.key_id WHERE a.account=?1 AND a.region=?2 AND a.name=?3",params![account,ctx.region,id],|r|r.get(0)).optional()?
    } else {
        db.query_row("SELECT json_extract(metadata,'$.Arn') FROM kms_keys WHERE account=?1 AND region=?2 AND json_extract(metadata,'$.KeyId')=?3",params![account,ctx.region,id.strip_prefix("key/").unwrap_or(id)],|r|r.get(0)).optional()?
    })
}

pub(super) fn prepare(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Option<Value>, Error> {
    if action.starts_with("AwsEmulated") || !cloudtrail_capture::enabled(store)? {
        return Ok(None);
    }
    let parameters = model()["operations"][action]["input"]
        .as_str()
        .and_then(|s| fields(s, input))
        .filter(|v| v.as_object().is_some_and(|v| !v.is_empty()))
        .unwrap_or(Value::Null);
    let mut event = cloudtrail_capture::event(
        ctx,
        "kms",
        action,
        read_only(action),
        Value::Null,
        parameters,
        None,
    );
    if let Some(principal) = ctx.identity.as_ref().and_then(|v| v.get("UserId")) {
        event["userIdentity"]["principalId"] = principal.clone();
    }
    let db = store.lock()?;
    let mut resources = Vec::new();
    let mut add = |arn: String| {
        let value = resource(&arn);
        if !resources.contains(&value) {
            resources.push(value);
        }
    };
    for field in ["KeyId", "SourceKeyId", "DestinationKeyId", "TargetKeyId"] {
        if let Some(id) = input[field].as_str()
            && let Some(arn) = key_arn(&db, ctx, id)?
        {
            add(arn);
        }
    }
    if action == "DeleteAlias" {
        if let Some(id) = input["AliasName"].as_str()
            && let Some(arn) = key_arn(&db, ctx, id)?
        {
            add(arn);
        }
    }
    if matches!(action, "Decrypt" | "ReEncrypt")
        && input[if action == "Decrypt" {
            "KeyId"
        } else {
            "SourceKeyId"
        }]
        .is_null()
    {
        if let Ok(blob) = decode(input, "CiphertextBlob")
            && let Ok(id) = ciphertext_key_id(&blob)
        {
            let arn = db.query_row("SELECT json_extract(metadata,'$.Arn') FROM kms_keys WHERE region=?1 AND json_extract(metadata,'$.KeyId')=?2",params![ctx.region,id],|r|r.get::<_,String>(0)).optional()?;
            if let Some(arn) = arn {
                add(arn);
            }
        }
    }
    if action == "RetireGrant"
        && let Some(token) = input["GrantToken"].as_str()
    {
        let arn=db.query_row("SELECT json_extract(k.metadata,'$.Arn') FROM kms_grant_tokens t JOIN kms_grants g ON g.id=t.grant_id JOIN kms_keys k ON k.id=g.key_id WHERE t.token=?1 AND g.region=?2",params![token,ctx.region],|r|r.get::<_,String>(0)).optional()?;
        if let Some(arn) = arn {
            add(arn);
        }
    }
    event["resources"] = json!(resources);
    Ok(Some(event))
}

pub(super) fn record(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
    prepared: Result<Option<Value>, Error>,
    result: &Result<Value, Error>,
) {
    if let Err(error) = finish(store, ctx, action, input, prepared, result) {
        tracing::error!(%error,"KMS CloudTrail event capture failed");
    }
}

fn finish(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
    prepared: Result<Option<Value>, Error>,
    result: &Result<Value, Error>,
) -> Result<(), Error> {
    let Some(mut event) = prepared? else {
        return Ok(());
    };
    if let Err(error) = result {
        event["errorCode"] = json!(error.code);
    }
    if let Ok(output) = result {
        // Successful crypto responses identify the actual key even when the input used an alias.
        let mut resources = Vec::new();
        for arn in [
            output["SourceKeyId"].as_str(),
            output["KeyId"].as_str(),
            output["KeyMetadata"]["Arn"].as_str(),
        ]
        .into_iter()
        .flatten()
        .filter(|s| s.starts_with("arn:"))
        {
            let value = resource(arn);
            if !resources.contains(&value) {
                resources.push(value);
            }
        }
        if !resources.is_empty() {
            event["resources"] = json!(resources);
        }
        if !read_only(action) {
            event["responseElements"] = model()["operations"][action]["output"]
                .as_str()
                .and_then(|s| fields(s, output))
                .filter(|v| v.as_object().is_some_and(|v| !v.is_empty()))
                .unwrap_or(Value::Null);
        }
        if matches!(
            action,
            "CreateAlias"
                | "CreateGrant"
                | "DeleteAlias"
                | "DisableKey"
                | "EnableKey"
                | "EnableKeyRotation"
                | "ImportKeyMaterial"
                | "TagResource"
                | "UntagResource"
                | "UpdateAlias"
                | "UpdatePrimaryRegion"
        ) && !event["resources"][0]["ARN"].is_null()
        {
            if event["responseElements"].is_null() {
                event["responseElements"] = json!({});
            }
            event["responseElements"]["keyId"] = event["resources"][0]["ARN"].clone();
        }
        if matches!(action, "CreateAlias" | "UpdateAlias" | "DeleteAlias")
            && let Some(alias) = input["AliasName"].as_str()
        {
            event["resources"]
                .as_array_mut()
                .expect("resources")
                .push(resource(&format!(
                    "arn:{}:kms:{}:{}:{alias}",
                    ctx.partition(),
                    ctx.region,
                    ctx.account
                )));
        }
    }
    for field in ["requestParameters", "responseElements"] {
        if event[field].to_string().len() > 100 * 1024 {
            event[field] = Value::Null;
        }
    }
    let mut accounts = std::collections::BTreeSet::from([ctx.account.clone()]);
    if !result
        .as_ref()
        .is_err_and(|e| matches!(e.code.as_str(), "AccessDenied" | "AccessDeniedException"))
    {
        for r in event["resources"].as_array().expect("resources") {
            if let Some(account) = r["accountId"].as_str() {
                accounts.insert(account.to_owned());
            }
        }
    }
    if accounts.len() > 1 {
        event["sharedEventID"] = json!(uuid::Uuid::new_v4().to_string());
    }
    // Both recipient records commit together, including when remote CloudTrail is offline.
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    for account in accounts {
        let recipient = Context {
            account,
            ..ctx.clone()
        };
        event["recipientAccountId"] = json!(recipient.account);
        event["eventID"] = json!(uuid::Uuid::new_v4().to_string());
        cloudtrail_capture::persist(&tx, &recipient, &event)?;
    }
    tx.commit()?;
    Ok(())
}

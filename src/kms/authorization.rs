//! KMS requires key-policy delegation or a live grant, even with an IAM allow.
use super::*;
use crate::{iam_identity, iam_policy};

fn denied(ctx: &Context, action: &str, resource: &str) -> Error {
    let mut error = iam_identity::access_denied(ctx, &format!("kms:{action}"), resource);
    error.status = axum::http::StatusCode::BAD_REQUEST;
    error
}

#[cfg(feature = "discovery")]
pub(crate) async fn resolve(
    store: &Store,
    ctx: &Context,
    services: Option<&crate::discovery::Discovery>,
) -> Result<Context, Error> {
    let mut ctx = ctx.clone();
    if let Some(snapshot) = iam_identity::resolve(store, &ctx, services, "kms_iam_sources")
        .await
        .map_err(|mut error| {
            if error.code == "AccessDeniedException" {
                error.status = axum::http::StatusCode::BAD_REQUEST;
            }
            error
        })?
    {
        ctx.identity.as_mut().expect("caller")["_KmsPolicySnapshot"] = snapshot;
    }
    Ok(ctx)
}

fn snapshot(db: &Connection, ctx: &Context, id: &str) -> Result<Value, Error> {
    let remote: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM kms_iam_sources WHERE account=?1 AND partition=?2 AND identity_id=?3 AND source='iam')", params![ctx.account,ctx.partition(),id], |r|r.get(0))?;
    let snapshot = if remote {
        ctx.identity
            .as_ref()
            .and_then(|v| v.get("_KmsPolicySnapshot"))
            .cloned()
            .ok_or_else(|| denied(ctx, "IAM policy lookup", "*"))?
    } else {
        iam_identity::snapshot(db, ctx, id)?
    };
    if !snapshot["Entity"].is_object() {
        return Err(denied(ctx, "IAM policy lookup", "*"));
    }
    Ok(snapshot)
}

// Preserve peer/user-agent conditions when asymmetric crypto moves to a blocking worker.
pub(super) fn request_context(ctx: &mut Context) {
    if let Some(identity) = ctx.identity.as_mut() {
        let mut context = BTreeMap::new();
        crate::request_metadata::policy_context(&mut context);
        identity["_KmsRequestContext"] = json!(context);
    }
}

pub(super) fn check(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<(), Error> {
    let id = iam_identity::identity_id(ctx)?;
    if id.is_none() {
        let key = if action == "RetireGrant" {
            match retiring_grant(db,ctx,input) {
                Ok((key,_)) => Some(load_public(db,ctx,&key)?),
                Err(_) => None, // the handler retains validation and missing-grant errors
            }
        } else {
            let own = format!("arn:{}:kms:{}:{}:",ctx.partition(),ctx.region,ctx.account);
            input["KeyId"].as_str().filter(|id|id.starts_with("arn:") && !id.starts_with(&own)).map(|id|load_public(db,ctx,id)).transpose()?
        };
        if key.as_ref().is_none_or(|key|key.metadata["AWSAccountId"]==ctx.account) { return Ok(()); }
    }
    let mut caller = ctx.clone();
    if caller.identity.is_none() { caller.identity=Some(json!({"Arn":format!("arn:{}:iam::{}:root",ctx.partition(),ctx.account),"UserId":ctx.account})); }
    let ctx = &caller;
    let snapshot = match id { Some(id) => snapshot(db,ctx,id)?, None => json!({"Entity":ctx.identity,"Policies":[],"Boundary":null}) };
    match action {
        "CreateKey" | "ListKeys" | "ListAliases" | "ListRetirableGrants" | "GenerateRandom" => {
            require(db, ctx, &snapshot, action, input, None, "*")?;
            if action == "CreateKey" && input["Tags"].as_array().is_some_and(|v| !v.is_empty()) {
                require(db, ctx, &snapshot, "TagResource", input, None, "*")?;
            }
        }
        "CreateAlias" | "UpdateAlias" | "DeleteAlias" => {
            let alias = required(input, "AliasName")?;
            let arn = format!(
                "arn:{}:kms:{}:{}:{alias}",
                ctx.partition(),
                ctx.region,
                ctx.account
            );
            require(db, ctx, &snapshot, action, input, None, &arn)?;
            if action != "CreateAlias" {
                let key = load(db, ctx, alias)?;
                require(db, ctx, &snapshot, action, input, Some(&key), "")?;
            }
            if action != "DeleteAlias" {
                let key = load(db, ctx, required(input, "TargetKeyId")?)?;
                require(db, ctx, &snapshot, action, input, Some(&key), "")?;
            }
        }
        "RetireGrant" => {
            let (key_id, grant) = retiring_grant(db, ctx, input)?;
            let key = load_public(db, ctx, &key_id)?;
            // Owning and issuing accounts can delegate retirement; key policies cannot.
            let mut policy = json!({"Statement":[{"Effect":"Allow","Principal":{"AWS":[format!("arn:{}:iam::{}:root",ctx.partition(),key.metadata["AWSAccountId"].as_str().expect("key owner")),grant["IssuingAccount"]]},"Action":"kms:RetireGrant","Resource":"*"}]});
            if let Some(principal) = grant.get("RetiringPrincipal") {
                policy["Statement"]
                    .as_array_mut()
                    .unwrap()
                    .push(grant_statement(principal, "RetireGrant"));
            }
            if grant["Operations"]
                .as_array()
                .is_some_and(|ops| ops.iter().any(|op| op == "RetireGrant"))
                && let Some(principal) = grant.get("GranteePrincipal")
            {
                policy["Statement"]
                    .as_array_mut()
                    .unwrap()
                    .push(grant_statement(principal, "RetireGrant"));
            }
            let conditions = conditions(db, ctx, &snapshot, action, input, Some(&key))?;
            if !iam_policy::grants(
                &snapshot,
                ctx,
                "kms:RetireGrant",
                required(&key.metadata, "Arn")?,
                &conditions,
                &policy,
                true,
            )? {
                return Err(denied(ctx, action, required(&key.metadata, "Arn")?));
            }
        }
        _ => {
            let key = load_public(db, ctx, required(input, "KeyId")?)?;
            require(db, ctx, &snapshot, action, input, Some(&key), "")?;
            if action == "ReplicateKey" {
                let mut replica = ctx.clone();
                replica.region = required(input, "ReplicaRegion")?.to_owned();
                let mut request = input.clone();
                for field in ["KeySpec", "KeyUsage", "Origin", "MultiRegion"] {
                    request[field] = key.metadata[field].clone();
                }
                require(db, &replica, &snapshot, "CreateKey", &request, None, "*")?;
                if input["Tags"].as_array().is_some_and(|v| !v.is_empty()) {
                    require(db, &replica, &snapshot, "TagResource", input, None, "*")?;
                }
            }
        }
    }
    Ok(())
}

pub(super) fn check_key(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
    key: &Key,
) -> Result<(), Error> {
    let id = iam_identity::identity_id(ctx)?;
    if id.is_none() && key.metadata["AWSAccountId"] == ctx.account { return Ok(()); }
    let mut caller = ctx.clone();
    if caller.identity.is_none() { caller.identity=Some(json!({"Arn":format!("arn:{}:iam::{}:root",ctx.partition(),ctx.account),"UserId":ctx.account})); }
    let snapshot = match id { Some(id) => snapshot(db,&caller,id)?, None => json!({"Entity":caller.identity,"Policies":[],"Boundary":null}) };
    require(db,&caller,&snapshot,action,input,Some(key),"")
}

// Service calls retain the verified calling service IAM snapshot when KMS is colocated.
// Independent KMS resolves the delegated identity against its own IAM owner.
pub(super) fn check_service_key(db: &Connection, ctx: &Context, action: &str, input: &Value, key: &Key) -> Result<(), Error> {
    let snapshot = if let Some(id) = iam_identity::identity_id(ctx)? {
        ctx.identity.as_ref().and_then(|v|v.get("_SqsPolicySnapshot").or_else(|| v.get("_LogsPolicySnapshot"))).cloned()
            .map(Ok).unwrap_or_else(||snapshot(db,ctx,id))?
    } else { json!({"Entity":ctx.identity,"Policies":[],"Boundary":null}) };
    require(db,ctx,&snapshot,action,input,Some(key),"")
}

fn require(
    db: &Connection,
    ctx: &Context,
    snapshot: &Value,
    action: &str,
    input: &Value,
    key: Option<&Key>,
    resource: &str,
) -> Result<(), Error> {
    let resource = if let Some(key) = key {
        required(&key.metadata, "Arn")?
    } else {
        resource
    };
    if key.is_some_and(|k|k.metadata["AWSAccountId"]!=ctx.account) && !matches!(action,
        "Encrypt"|"Decrypt"|"ReEncryptFrom"|"ReEncryptTo"|"GenerateDataKey"|"GenerateDataKeyWithoutPlaintext"|
        "GenerateDataKeyPair"|"GenerateDataKeyPairWithoutPlaintext"|"Sign"|"Verify"|"GenerateMac"|"VerifyMac"|
        "DeriveSharedSecret"|"GetPublicKey"|"DescribeKey"|"GetKeyRotationStatus"|"CreateGrant"|"ListGrants"|"RevokeGrant") {
        return Err(denied(ctx,action,resource));
    }
    let context = conditions(db, ctx, snapshot, action, input, key)?;
    let mut policy = key
        .map(|k| serde_json::from_str::<Value>(&k.policy))
        .transpose()?
        .unwrap_or(Value::Null);
    let mut trusted_grants = Vec::new();
    if let Some(key) = key {
        let mut statements = iam_policy::statements(&policy)?
            .into_iter()
            .cloned()
            .collect::<Vec<_>>();
        // Match principal and boundary semantics in the same evaluator as key-policy grants.
        // Explicit denies in either policy still override every matching live grant.
        let mut query = db.prepare("SELECT document FROM kms_grants WHERE key_id=?1 AND account=?2 AND region=?3 AND json_extract(document,'$.GranteePrincipal') IN (?4,?5,?6,?7)")?;
        let identity = ctx.identity.as_ref().expect("caller");
        let rows = query.query_map(
            params![
                key.id,
                key.metadata["AWSAccountId"].as_str(),
                ctx.region,
                identity["Arn"].as_str(),
                snapshot["Entity"]["Arn"].as_str(),
                format!("arn:{}:iam::{}:root", ctx.partition(), ctx.account),
                ctx.account
            ],
            |r| r.get::<_, String>(0),
        )?;
        for row in rows {
            let grant: Value = serde_json::from_str(&row?)?;
            if grant_allows(&grant, action, input) {
                let statement = grant_statement(&grant["GranteePrincipal"], action);
                // A grant created by the caller's account also establishes key trust.
                if grant["IssuingAccount"] == format!("arn:{}:iam::{}:root",ctx.partition(),ctx.account) {
                    trusted_grants.push(statement.clone());
                }
                statements.push(statement);
            }
        }
        policy["Statement"] = json!(statements);
    }
    let cross_account = key.is_some_and(|k| k.metadata["AWSAccountId"] != ctx.account);
    if cross_account && !iam_policy::grants(snapshot,ctx,&format!("kms:{action}"),resource,&context,&json!({"Statement":trusted_grants}),false)? {
        return Err(denied(ctx,action,resource));
    }
    if !iam_policy::grants(
        snapshot,
        ctx,
        &format!("kms:{action}"),
        resource,
        &context,
        &policy,
        key.is_some(),
    )? {
        return Err(denied(ctx, action, resource));
    }
    Ok(())
}

fn grant_statement(principal: &Value, action: &str) -> Value {
    json!({"Effect":"Allow","Principal":{"AWS":principal},"Action":format!("kms:{action}"),"Resource":"*"})
}

fn subset(expected: &Value, actual: &Value) -> bool {
    expected.as_object().is_some_and(|pairs| {
        pairs
            .iter()
            .all(|(key, value)| actual.get(key) == Some(value))
    })
}
fn grant_allows(grant: &Value, action: &str, input: &Value) -> bool {
    let Some(operations) = grant["Operations"].as_array() else {
        return false;
    };
    if !operations.iter().any(|op| op == action) {
        return false;
    }
    let constraints = &grant["Constraints"];
    if action == "CreateGrant" {
        if !input["Operations"]
            .as_array()
            .is_some_and(|ops| ops.iter().all(|op| operations.contains(op)))
        {
            return false;
        }
        let child = &input["Constraints"];
        if let Some(source) = constraints.get("SourceArn")
            && child.get("SourceArn") != Some(source)
        {
            return false;
        }
        if let Some(equal) = constraints.get("EncryptionContextEquals")
            && child.get("EncryptionContextEquals") != Some(equal)
        {
            return false;
        }
        if let Some(parent) = constraints.get("EncryptionContextSubset")
            && !subset(
                parent,
                child
                    .get("EncryptionContextEquals")
                    .unwrap_or(&child["EncryptionContextSubset"]),
            )
        {
            return false;
        }
    } else if action != "DescribeKey" && action != "RetireGrant" {
        let context = &input["EncryptionContext"];
        if let Some(equal) = constraints.get("EncryptionContextEquals")
            && equal != context
        {
            return false;
        }
        if let Some(expected) = constraints.get("EncryptionContextSubset")
            && !subset(expected, context)
        {
            return false;
        }
    }
    // SourceArn applies only to service requests, never supplied by a direct caller.
    true
}

fn retiring_grant(db: &Connection, ctx: &Context, input: &Value) -> Result<(String, Value), Error> {
    let row: Option<String> = if let Some(token) = input["GrantToken"].as_str() {
        db.query_row("SELECT g.document FROM kms_grant_tokens t JOIN kms_grants g ON g.id=t.grant_id WHERE t.token=?1 AND g.region=?2",params![token,ctx.region],|r|r.get(0)).optional()?
    } else {
        let key = load_public(db, ctx, required(input, "KeyId")?)?;
        db.query_row("SELECT document FROM kms_grants WHERE id=?1 AND key_id=?2 AND account=?3 AND region=?4",params![required(input,"GrantId")?,key.id,key.metadata["AWSAccountId"].as_str(),ctx.region],|r|r.get(0)).optional()?
    };
    let document = row.ok_or_else(|| denied(ctx, "RetireGrant", "*"))?;
    let grant: Value = serde_json::from_str(&document)?;
    Ok((required(&grant, "KeyId")?.to_owned(), grant))
}

fn conditions(
    db: &Connection,
    ctx: &Context,
    snapshot: &Value,
    action: &str,
    input: &Value,
    key: Option<&Key>,
) -> Result<BTreeMap<String, Value>, Error> {
    let mut context = iam_policy::context(ctx, &snapshot["Entity"]);
    if let Some(saved) = ctx
        .identity
        .as_ref()
        .and_then(|v| v["_KmsRequestContext"].as_object())
    {
        context.extend(saved.iter().map(|(k, v)| (k.clone(), v.clone())));
    }
    context.insert("aws:resourceaccount".into(), key.map(|k|k.metadata["AWSAccountId"].clone()).unwrap_or_else(||json!(ctx.account)));
    context.insert("kms:calleraccount".into(), json!(ctx.account));
    context.insert("kms:grantisforawsresource".into(), json!(false));
    context.insert(
        "kms:bypasspolicylockoutsafetycheck".into(),
        json!(input["BypassPolicyLockoutSafetyCheck"] == true),
    );
    if let Some(key) = key {
        for (tag, value) in &key.tags {
            context.insert(
                format!("aws:resourcetag/{}", tag.to_lowercase()),
                json!(value),
            );
        }
        for (name, field) in [
            ("keyspec", "KeySpec"),
            ("keyusage", "KeyUsage"),
            ("keyorigin", "Origin"),
            ("multiregion", "MultiRegion"),
        ] {
            context.insert(format!("kms:{name}"), key.metadata[field].clone());
        }
        if let Some(kind) = key.metadata["MultiRegionConfiguration"].get("MultiRegionKeyType") {
            context.insert("kms:multiregionkeytype".into(), kind.clone());
        }
        let mut query = db
            .prepare("SELECT name FROM kms_aliases WHERE key_id=?1 AND account=?2 AND region=?3")?;
        let aliases = query
            .query_map(params![key.id, key.metadata["AWSAccountId"].as_str(), ctx.region], |r| {
                r.get::<_, String>(0)
            })?
            .collect::<Result<Vec<_>, _>>()?;
        context.insert("kms:resourcealiases".into(), json!(aliases));
    } else if action == "CreateKey" {
        for (name, field, default) in [
            ("keyspec", "KeySpec", "SYMMETRIC_DEFAULT"),
            ("keyusage", "KeyUsage", "ENCRYPT_DECRYPT"),
            ("keyorigin", "Origin", "AWS_KMS"),
        ] {
            context.insert(
                format!("kms:{name}"),
                json!(
                    input[field]
                        .as_str()
                        .or_else(|| {
                            (field == "KeySpec")
                                .then(|| input["CustomerMasterKeySpec"].as_str())
                                .flatten()
                        })
                        .unwrap_or(default)
                ),
            );
        }
        context.insert(
            "kms:multiregion".into(),
            json!(input["MultiRegion"] == true),
        );
    }
    if let Some(alias) = input["KeyId"]
        .as_str()
        .filter(|id| id.starts_with("alias/"))
    {
        context.insert("kms:requestalias".into(), json!(alias));
    }
    if let Some(pairs) = input["EncryptionContext"].as_object() {
        context.insert(
            "kms:encryptioncontextkeys".into(),
            json!(pairs.keys().collect::<Vec<_>>()),
        );
        for (name, value) in pairs {
            context.insert(
                format!("kms:encryptioncontext:{}", name.to_lowercase()),
                value.clone(),
            );
        }
    }
    if matches!(
        action,
        "Encrypt" | "Decrypt" | "ReEncryptFrom" | "ReEncryptTo"
    ) {
        context.insert(
            "kms:encryptionalgorithm".into(),
            json!(
                input["EncryptionAlgorithm"]
                    .as_str()
                    .unwrap_or("SYMMETRIC_DEFAULT")
            ),
        );
    }
    if matches!(action, "Sign" | "Verify") {
        context.insert(
            "kms:messagetype".into(),
            json!(input["MessageType"].as_str().unwrap_or("RAW")),
        );
    }
    if action == "EnableKeyRotation" {
        context.insert(
            "kms:rotationperiodindays".into(),
            input
                .get("RotationPeriodInDays")
                .cloned()
                .unwrap_or(json!(365)),
        );
    }
    if action == "ScheduleKeyDeletion" {
        context.insert(
            "kms:schedulekeydeletionpendingwindowindays".into(),
            input
                .get("PendingWindowInDays")
                .cloned()
                .unwrap_or(json!(30)),
        );
    }
    let mut tags = Vec::new();
    for tag in input["Tags"].as_array().into_iter().flatten() {
        if let Some(name) = tag["TagKey"].as_str() {
            tags.push(json!(name));
            context.insert(
                format!("aws:requesttag/{}", name.to_lowercase()),
                tag["TagValue"].clone(),
            );
        }
    }
    tags.extend(input["TagKeys"].as_array().into_iter().flatten().cloned());
    if !tags.is_empty() {
        context.insert("aws:tagkeys".into(), json!(tags));
    }
    for (name, field) in [
        ("encryptionalgorithm", "EncryptionAlgorithm"),
        ("signingalgorithm", "SigningAlgorithm"),
        ("macalgorithm", "MacAlgorithm"),
        ("messagetype", "MessageType"),
        ("rotationperiodindays", "RotationPeriodInDays"),
        (
            "schedulekeydeletionpendingwindowindays",
            "PendingWindowInDays",
        ),
        ("primaryregion", "PrimaryRegion"),
        ("replicaregion", "ReplicaRegion"),
        ("grantoperations", "Operations"),
        ("granteeprincipal", "GranteePrincipal"),
        ("retiringprincipal", "RetiringPrincipal"),
        ("granteeserviceprincipal", "GranteeServicePrincipal"),
        ("retiringserviceprincipal", "RetiringServicePrincipal"),
        ("reencryptonsamekey", "ReEncryptOnSameKey"),
    ] {
        if let Some(value) = input.get(field).filter(|v| !v.is_null()) {
            context.insert(format!("kms:{name}"), value.clone());
        }
    }
    if let Some(constraints) = input["Constraints"].as_object() {
        context.insert(
            "kms:grantconstrainttype".into(),
            json!(constraints.keys().collect::<Vec<_>>()),
        );
        if let Some(source) = constraints.get("SourceArn") {
            context.insert("kms:grantconstraintsourcearn".into(), source.clone());
        }
    }
    Ok(context)
}

pub(super) fn policy_lockout(
    db: &Connection,
    ctx: &Context,
    key: &Key,
    input: &Value,
) -> Result<(), Error> {
    let Some(id) = iam_identity::identity_id(ctx)? else {
        return Ok(());
    };
    if input["BypassPolicyLockoutSafetyCheck"] == true {
        return Ok(());
    }
    let snapshot = snapshot(db, ctx, id)?;
    let conditions = conditions(db, ctx, &snapshot, "PutKeyPolicy", &json!({}), Some(key))?;
    if !iam_policy::grants(
        &snapshot,
        ctx,
        "kms:PutKeyPolicy",
        required(&key.metadata, "Arn")?,
        &conditions,
        &serde_json::from_str(&key.policy)?,
        true,
    )? {
        return Err(Error::new(
            "MalformedPolicyDocumentException",
            "The new key policy will not allow you to update the key policy in the future",
        ));
    }
    Ok(())
}

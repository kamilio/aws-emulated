//! SQS uses the producer/consumer's KMS grants, independently of queue/key ownership.
use super::*;
use crate::{iam_identity, iam_policy};

pub(super) fn caller(ctx: &Context, input: &Value) -> Result<Context, Error> {
    if iam_identity::identity_id(ctx)?.is_some() || ctx.identity.is_some() {
        return Err(iam_identity::access_denied(
            ctx,
            "kms:SqsServiceOperation",
            "*",
        ));
    }
    let Some(saved) = input.get("Caller") else {
        return Ok(ctx.clone());
    };
    let account = required(saved, "Account")?;
    if account.len() != 12 || !account.bytes().all(|b| b.is_ascii_digit()) {
        return Err(validation("Invalid SQS caller account"));
    }
    let mut caller = Context {
        account: account.into(),
        identity: None,
        access_key: String::new(),
        ..ctx.clone()
    };
    if let Some(identity) = saved.get("Identity").filter(|v| !v.is_null()) {
        let arn = required(identity, "Arn")?;
        let id = required(identity, "UserId")?;
        if !iam_policy::aws_principal(arn) || arn.split(':').nth(4) != Some(account) {
            return Err(validation("Invalid SQS caller principal"));
        }
        caller.identity = Some(json!({"Arn":arn,"UserId":id}));
        for field in [
            "RoleArn",
            "SessionType",
            "SessionPolicy",
            "SessionPolicyArns",
            "IssuerId",
            "PrincipalTags",
            "SessionTags",
            "SourceIdentity",
        ] {
            if let Some(value) = identity.get(field) {
                caller.identity.as_mut().unwrap()[field] = value.clone();
            }
        }
        iam_identity::identity_id(&caller)?;
    }
    Ok(caller)
}

fn scope(ctx: &Context, key: &str, context: &Value) -> Result<Context, Error> {
    let queue = required(context, "aws:sqs:arn")?;
    let prefix = format!("arn:{}:sqs:{}:", ctx.partition(), ctx.region);
    let (account, name) = queue
        .strip_prefix(&prefix)
        .and_then(|v| v.split_once(':'))
        .ok_or_else(|| validation("Invalid SQS encryption context"))?;
    if account.len() != 12
        || !account.bytes().all(|b| b.is_ascii_digit())
        || name.is_empty()
        || name.contains(':')
    {
        return Err(validation("Invalid SQS encryption context"));
    }
    let mut owner = Context {
        account: account.into(),
        ..ctx.clone()
    };
    if key.starts_with("arn:") {
        let prefix = format!("arn:{}:kms:{}:", ctx.partition(), ctx.region);
        let (account, _) = key
            .strip_prefix(&prefix)
            .and_then(|v| v.split_once(':'))
            .ok_or_else(|| not_found(key))?;
        if account.len() != 12 || !account.bytes().all(|b| b.is_ascii_digit()) {
            return Err(not_found(key));
        }
        owner.account = account.into();
    }
    Ok(owner)
}

fn authorize(
    db: &Connection,
    ctx: &Context,
    key: &Key,
    context: &Value,
    decrypt: bool,
) -> Result<(), Error> {
    let mut caller = ctx.clone();
    if caller.identity.is_none() {
        caller.identity = Some(
            json!({"Arn":format!("arn:{}:iam::{}:root",ctx.partition(),ctx.account),"UserId":ctx.account}),
        );
    }
    authorization::request_context(&mut caller);
    let identity = caller.identity.as_mut().expect("caller");
    identity["_KmsRequestContext"]["kms:viaservice"] = json!(format!(
        "sqs.{}.{}",
        ctx.region,
        if ctx.partition() == "aws-cn" {
            "amazonaws.com.cn"
        } else {
            "amazonaws.com"
        }
    ));
    // MessageId authenticates the local ciphertext, but AWS's policy context contains the queue ARN only.
    let request = json!({"KeyId":key.metadata["Arn"],"EncryptionContext":{"aws:sqs:arn":context["aws:sqs:arn"]}});
    authorization::check_service_key(db, &caller, "Decrypt", &request, key)?;
    if !decrypt {
        authorization::check_service_key(db, &caller, "GenerateDataKey", &request, key)?;
    }
    Ok(())
}

pub(crate) fn encrypt_message(
    db: &Connection,
    ctx: &Context,
    key: &str,
    body: &[u8],
    context: &Value,
) -> Result<(String, Vec<u8>), Error> {
    let owner = scope(ctx, key, context)?;
    let key = load(db, &owner, key)?;
    symmetric(&key)?;
    authorize(db, ctx, &key, context, false)?;
    Ok((
        required(&key.metadata, "Arn")?.into(),
        encrypt(&key, body, Some(context), "SYMMETRIC_DEFAULT")?,
    ))
}

pub(crate) fn decrypt_message(
    db: &Connection,
    ctx: &Context,
    key: &str,
    body: &[u8],
    context: &Value,
) -> Result<(String, Vec<u8>), Error> {
    let owner = scope(ctx, key, context)?;
    let key = decryption_key(db, &owner, body, Some(key), "SYMMETRIC_DEFAULT")?;
    symmetric(&key)?;
    authorize(db, ctx, &key, context, true)?;
    Ok((
        required(&key.metadata, "Arn")?.into(),
        decrypt_payload(&key, body, Some(context), "SYMMETRIC_DEFAULT")?,
    ))
}

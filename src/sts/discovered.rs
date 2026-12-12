mod keys;
use super::*;
use crate::discovery::Discovery;
pub(super) use keys::signing_keys;

/// Assume roles from independent IAM while keeping local catalogs authoritative.
pub async fn handle(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
    services: Option<&Discovery>,
) -> Result<Value, Error> {
    if action == "AssumeRole"
        && ctx.identity.as_ref().is_some_and(|identity| identity["SessionType"] == "Federation")
    {
        return super::handle(store, ctx, action, input);
    }
    let role = if let Some(services) = services.filter(|_| action == "AssumeRole") {
        let arn = required(input, "RoleArn")?;
        role_name(ctx.partition(), arn)?;
        let remote = uses_remote_catalog(&*store.lock()?, arn)?;
        if remote {
            Some(role(services, ctx, arn).await?)
        } else {
            None
        }
    } else {
        None
    };
    let ctx = authorization::resolve(store, ctx, action, services).await?;
    let verified = if matches!(action, "AssumeRole" | "GetFederationToken") {
        let mut owner = ctx.clone();
        if action == "AssumeRole" {
            owner.account = role_name(ctx.partition(), required(input, "RoleArn")?)?.0.into();
        }
        let remote = role.is_some() || !store.lock()?.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='iam_resources')", [], |r|r.get::<_,bool>(0))?;
        session_policy::verify_remote(&owner, input, services, remote).await?
    } else { false };
    // This is a fresh IAM snapshot for this request, not a distributed transaction.
    handle_inner(store, &ctx, action, input, role.as_ref(), verified)
}

pub(super) fn uses_remote_catalog(db: &Connection, arn: &str) -> Result<bool, Error> {
    let catalog: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='iam_resources')",
        [],
        |row| row.get(0),
    )?;
    Ok(remote_role(db, arn)? || !catalog)
}

pub(super) async fn role(services: &Discovery, ctx: &Context, arn: &str) -> Result<Value, Error> {
    let (account, name) = role_name(ctx.partition(), arn)?;
    // Cross-account assumption looks up the destination's role but evaluates trust
    // against the original caller. No database lock crosses this network request.
    let mut owner = ctx.clone();
    owner.account = account.into();
    let response = services
        .query(
            &owner,
            "iam",
            &[
                ("Action", "GetRole"),
                ("Version", "2010-05-08"),
                ("RoleName", name),
            ],
        )
        .await
        .map_err(|error| {
            if error.code == "NoSuchEntity" {
                denied("The requested local role does not exist")
            } else {
                error
            }
        })?;
    let document = roxmltree::Document::parse(&response)
        .map_err(|_| Error::internal("Invalid IAM role response"))?;
    let role = document
        .descendants()
        .find(|node| node.has_tag_name("Role"))
        .ok_or_else(|| Error::internal("Missing IAM role response"))?;
    let field = |name| {
        role.children()
            .find(|node| node.has_tag_name(name))
            .and_then(|node| node.text())
            .ok_or_else(|| Error::internal(format!("Missing IAM role {name}")))
    };
    if field("Arn")? != arn {
        return Err(denied("The requested local role does not exist"));
    }
    let encoded = format!("policy={}", field("AssumeRolePolicyDocument")?);
    let policy = url::form_urlencoded::parse(encoded.as_bytes())
        .next()
        .ok_or_else(|| Error::internal("Missing IAM trust policy"))?
        .1
        .into_owned();
    let tags: Vec<_> = role
        .children()
        .find(|node| node.has_tag_name("Tags"))
        .into_iter()
        .flat_map(|node| node.children().filter(|node| node.has_tag_name("member")))
        .map(|tag| {
            let value = |name| {
                tag.children()
                    .find(|node| node.has_tag_name(name))
                    .and_then(|node| node.text())
                    .unwrap_or("")
            };
            json!({"Key":value("Key"), "Value":value("Value")})
        })
        .collect();
    let role = json!({
        "Arn":arn, "RoleName":field("RoleName")?, "RoleId":field("RoleId")?,
        "MaxSessionDuration":field("MaxSessionDuration")?.parse::<i64>().map_err(|_| Error::internal("Invalid IAM role duration"))?,
        "AssumeRolePolicyDocument":policy, "Tags":tags,
    });
    Ok(role)
}

pub(super) async fn web_identity(
    services: &Discovery,
    ctx: &Context,
    arn: &str,
    provider_arn: &str,
) -> Result<(Value, Value), Error> {
    let role = role(services, ctx, arn).await?;
    let provider = services
        .json(
            ctx,
            "iam",
            "AwsEmulatedIam.GetWebIdentityProvider",
            &json!({"OpenIDConnectProviderArn":provider_arn}),
        )
        .await
        .map_err(|error| {
            if error.code == "NoSuchEntity" {
                Error::new(
                    "InvalidIdentityToken",
                    "No registered OpenID Connect provider for this role account",
                )
            } else {
                error
            }
        })?;
    Ok((role, provider))
}

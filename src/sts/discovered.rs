use super::*;
use crate::discovery::Discovery;

/// Assume roles from independent IAM while keeping local catalogs authoritative.
pub async fn handle(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
    services: Option<&Discovery>,
) -> Result<Value, Error> {
    let Some(services) = services.filter(|_| action == "AssumeRole") else {
        return super::handle(store, ctx, action, input);
    };
    let arn = required(input, "RoleArn")?;
    let (account, name) = role_name(ctx.partition(), arn)?;
    let remote = {
        let db = store.lock()?;
        let catalog: bool = db.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='iam_resources')",
            [],
            |row| row.get(0),
        )?;
        remote_role(&db, arn)? || !catalog
    };
    if !remote {
        return super::handle(store, ctx, action, input);
    }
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
    // This is a fresh IAM snapshot for this request, not a distributed transaction.
    // Subsequent requests always fetch current trust, tags and duration from IAM.
    handle_inner(store, ctx, action, input, Some(&role))
}

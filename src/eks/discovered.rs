use super::*;
use crate::discovery::Discovery;

/// Resolve access-entry principals through IAM without sharing its database.
pub async fn handle(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
    services: Option<&Discovery>,
) -> Result<Value, Error> {
    if matches!(action, "CreateNodegroup" | "UpdateNodegroupConfig" | "DeleteNodegroup") {
        return scaling::handle(store,ctx,action,input,services).await;
    }
    if let Some(services) = services {
        if action == "CreateCluster" { return network::create(store, ctx, input, services).await; }
        if action == "UpdateClusterConfig" { return network::update(store, ctx, input, services).await; }
    }
    let Some(services) = services.filter(|_| action == "CreateAccessEntry") else {
        return super::handle(store, ctx, action, input);
    };
    let arn = required(input, "principalArn")?;
    access::validate_principal(ctx, arn)?;
    let remote = {
        let db = store.lock()?;
        let catalog: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='iam_resources')", [], |r| r.get(0))?;
        let bound: bool = db.query_row(
            "SELECT EXISTS(SELECT 1 FROM eks_remote_principals WHERE arn=?1)",
            [arn],
            |r| r.get(0),
        )?;
        // Existing entries and idempotent replays do not need another IAM read.
        let existing: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM eks_access_entries WHERE account=?1 AND region=?2 AND cluster=?3 AND (principal=?4 OR json_extract(internal,'$.token')=?5))",
            params![ctx.account,ctx.region,input["clusterName"].as_str(),arn,input["clientRequestToken"].as_str()], |r| r.get(0))?;
        (bound || !catalog) && !existing
    };
    if !remote {
        return super::handle(store, ctx, action, input);
    }
    let parts: Vec<_> = arn.splitn(6, ':').collect();
    let role = parts[5].starts_with("role/");
    let mut owner = ctx.clone();
    owner.account = parts[4].into();
    let xml = services
        .query(
            &owner,
            "iam",
            &[
                ("Action", if role { "GetRole" } else { "GetUser" }),
                ("Version", "2010-05-08"),
                (
                    if role { "RoleName" } else { "UserName" },
                    parts[5].rsplit('/').next().unwrap_or_default(),
                ),
            ],
        )
        .await
        .map_err(|error| {
            if error.code == "NoSuchEntity" {
                invalid("The IAM principal does not exist")
            } else {
                error
            }
        })?;
    let document = roxmltree::Document::parse(&xml)
        .map_err(|_| Error::internal("Invalid IAM principal response"))?;
    let principal = document
        .descendants()
        .find(|node| node.has_tag_name(if role { "Role" } else { "User" }))
        .ok_or_else(|| Error::internal("Missing IAM principal response"))?;
    let field = |name| {
        principal
            .children()
            .find(|node| node.has_tag_name(name))
            .and_then(|node| node.text())
    };
    if field("Arn") != Some(arn) {
        return Err(invalid("The IAM principal does not exist"));
    }
    let id = field(if role { "RoleId" } else { "UserId" })
        .ok_or_else(|| Error::internal("Missing IAM principal ID"))?;
    // Keep the stable ID and authority binding in the entry transaction. IAM can
    // change after this snapshot; a recreated principal must not inherit access.
    handle_inner(store, ctx, action, input, Some(id), None)
}

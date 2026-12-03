//! Persist role dependencies owned by independently running EKS node groups.
use super::*;

pub fn handle(store: &Store, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    if !matches!(action, "AcquireEksNodeRole" | "ReleaseEksNodeRole") {
        return Err(Error::unsupported(action));
    }
    if input
        .as_object()
        .is_none_or(|v| v.keys().any(|k| !["owner", "arn"].contains(&k.as_str())))
    {
        return Err(invalid("Invalid node role ownership fields"));
    }
    let owner = required(input, "owner")?;
    if owner.len() != 32 || !owner.bytes().all(|c| c.is_ascii_hexdigit()) {
        return Err(invalid("Invalid node role ownership token"));
    }
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    if action == "ReleaseEksNodeRole" {
        // A tombstone also fences an acquisition delayed until after cleanup.
        tx.execute("INSERT INTO iam_eks_node_roles(partition,account,region,owner,released) VALUES(?1,?2,?3,?4,1) ON CONFLICT(partition,account,region,owner) DO UPDATE SET released=1",params![ctx.partition(),ctx.account,ctx.region,owner])?;
        tx.commit()?;
        return Ok(json!({}));
    }
    let arn = required(input, "arn")?;
    let resource = arn.strip_prefix(&format!("arn:{}:iam::{}:role/",ctx.partition(),ctx.account))
        .filter(|v| !v.starts_with("aws-service-role/"))
        .ok_or_else(|| invalid("Node role must identify an IAM role in this account, excluding service-linked roles"))?;
    let row: Option<(Option<String>,Option<String>,bool)> = tx.query_row("SELECT arn,role_id,released FROM iam_eks_node_roles WHERE partition=?1 AND account=?2 AND region=?3 AND owner=?4",params![ctx.partition(),ctx.account,ctx.region,owner],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
    if let Some((previous, role_id, released)) = row {
        if released {
            return Err(invalid("Node role ownership has been released"));
        }
        if previous.as_deref() != Some(arn) {
            return Err(Error::new(
                "IdempotentParameterMismatch",
                "Node role ownership was requested with another role",
            ));
        }
        return Ok(json!({"roleId":role_id}));
    }
    let role = load(
        &tx,
        ctx,
        "Role",
        resource.rsplit('/').next().unwrap_or_default(),
    )?;
    if role["Arn"] != arn {
        return Err(missing("The exact node role ARN does not exist"));
    }
    let role_id = required(&role, "RoleId")?;
    tx.execute("INSERT INTO iam_eks_node_roles(partition,account,region,owner,arn,role_id,released) VALUES(?1,?2,?3,?4,?5,?6,0)",params![ctx.partition(),ctx.account,ctx.region,owner,arn,role_id])?;
    tx.commit()?;
    Ok(json!({"roleId":role_id}))
}

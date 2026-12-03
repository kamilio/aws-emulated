//! Service-linked role references held by independent RDS databases.
use super::*;

pub fn handle(store: &Store, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    let token = required(input, "Token")?;
    uuid::Uuid::parse_str(token).map_err(|_| {
        iam_error(
            "InvalidInput",
            "Invalid RDS role token",
            StatusCode::BAD_REQUEST,
        )
    })?;
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    if action == "ReleaseRdsServiceRole" {
        tx.execute("INSERT INTO iam_rds_roles(partition,account,region,token,owner,role_id,role_arn,released) VALUES(?1,?2,?3,?4,'','','',1) ON CONFLICT(partition,account,region,token) DO UPDATE SET released=1",params![ctx.partition(),ctx.account,ctx.region,token])?;
        tx.commit()?;
        return Ok(json!({"Token":token,"Released":true}));
    }
    if action != "AcquireRdsServiceRole" {
        return Err(Error::unsupported(action));
    }
    let owner = required(input, "Owner")?;
    let prefix = format!(
        "arn:{}:rds:{}:{}:",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    if owner.strip_prefix(&prefix).and_then(|v| v.strip_prefix("db:").or_else(||v.strip_prefix("cluster:"))).is_none_or(|name| {
        name.is_empty()
            || name.len() > 63
            || !name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
    }) {
        return Err(iam_error(
            "InvalidInput",
            "RDS owner must belong to this account, region and partition",
            StatusCode::BAD_REQUEST,
        ));
    }
    let previous:Option<(String,String,String,bool)>=tx.query_row("SELECT owner,role_id,role_arn,released FROM iam_rds_roles WHERE partition=?1 AND account=?2 AND region=?3 AND token=?4",params![ctx.partition(),ctx.account,ctx.region,token],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).optional()?;
    let (id, arn) = if let Some((saved, id, arn, released)) = previous {
        if released {
            return Err(iam_error(
                "InvalidInput",
                "RDS role ownership was released",
                StatusCode::BAD_REQUEST,
            ));
        }
        if saved != owner {
            return Err(Error::new(
                "IdempotentParameterMismatch",
                "RDS role token was reused for a different database",
            ));
        }
        (id, arn)
    } else {
        service_linked::ensure_service_linked_role(&tx, ctx, "rds.amazonaws.com", None)?;
        let role = load(&tx, ctx, "Role", "AWSServiceRoleForRDS")?;
        let id = required(&role, "RoleId")?.to_owned();
        let arn = required(&role, "Arn")?.to_owned();
        tx.execute("INSERT INTO iam_rds_roles(partition,account,region,token,owner,role_id,role_arn,released) VALUES(?1,?2,?3,?4,?5,?6,?7,0)",params![ctx.partition(),ctx.account,ctx.region,token,owner,id,arn])?;
        (id, arn)
    };
    tx.commit()?;
    Ok(json!({"Token":token,"Owner":owner,"RoleId":id,"RoleArn":arn}))
}

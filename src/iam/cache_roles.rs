//! Service-linked role references held by independent ElastiCache resources.
use super::*;

pub fn handle(store: &Store, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    let token = required(input, "Token")?;
    uuid::Uuid::parse_str(token).map_err(|_| {
        iam_error(
            "InvalidInput",
            "Invalid ElastiCache role token",
            StatusCode::BAD_REQUEST,
        )
    })?;
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    if action == "ReleaseCacheServiceRole" {
        tx.execute("INSERT INTO iam_cache_roles(partition,account,region,token,owner,role_id,role_arn,released) VALUES(?1,?2,?3,?4,'','','',1) ON CONFLICT(partition,account,region,token) DO UPDATE SET released=1",params![ctx.partition(),ctx.account,ctx.region,token])?;
        tx.commit()?;
        return Ok(json!({"Token":token,"Released":true}));
    }
    if action != "AcquireCacheServiceRole" {
        return Err(Error::unsupported(action));
    }
    let owner = required(input, "Owner")?;
    let prefix = format!(
        "arn:{}:elasticache:{}:{}:",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    if owner
        .strip_prefix(&prefix)
        .and_then(|value| value.split_once(':'))
        .is_none_or(|(kind, name)| {
            !matches!(kind, "cluster" | "replicationgroup")
                || name.is_empty()
                || !name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
        })
    {
        return Err(iam_error(
            "InvalidInput",
            "ElastiCache owner must belong to this account, region and partition",
            StatusCode::BAD_REQUEST,
        ));
    }
    let previous:Option<(String,String,String,bool)>=tx.query_row("SELECT owner,role_id,role_arn,released FROM iam_cache_roles WHERE partition=?1 AND account=?2 AND region=?3 AND token=?4",params![ctx.partition(),ctx.account,ctx.region,token],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).optional()?;
    let (id, arn) = if let Some((saved, id, arn, released)) = previous {
        if released {
            return Err(iam_error(
                "InvalidInput",
                "ElastiCache role ownership was released",
                StatusCode::BAD_REQUEST,
            ));
        }
        if saved != owner {
            return Err(Error::new(
                "IdempotentParameterMismatch",
                "ElastiCache role token was reused for a different cache",
            ));
        }
        (id, arn)
    } else {
        service_linked::ensure_service_linked_role(&tx, ctx, "elasticache.amazonaws.com", None)?;
        let role = load(&tx, ctx, "Role", "AWSServiceRoleForElastiCache")?;
        let id = required(&role, "RoleId")?.to_owned();
        let arn = required(&role, "Arn")?.to_owned();
        tx.execute("INSERT INTO iam_cache_roles(partition,account,region,token,owner,role_id,role_arn,released) VALUES(?1,?2,?3,?4,?5,?6,?7,0)",params![ctx.partition(),ctx.account,ctx.region,token,owner,id,arn])?;
        (id, arn)
    };
    tx.commit()?;
    Ok(json!({"Token":token,"Owner":owner,"RoleId":id,"RoleArn":arn}))
}

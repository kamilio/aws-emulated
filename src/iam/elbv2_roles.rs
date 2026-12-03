//! Durable service-linked role references for independently owned load balancers.
use super::*;

pub fn handle(store: &Store, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    let owner = required(input, "Owner")?;
    let prefix = format!(
        "arn:{}:elasticloadbalancing:{}:{}:loadbalancer/",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    if owner
        .strip_prefix(&prefix)
        .and_then(|rest| rest.split_once('/'))
        .is_none_or(|(kind, rest)| {
            !matches!(kind, "app" | "net")
                || rest.split_once('/').is_none_or(|(name, id)| {
                    name.is_empty()
                        || name.len() > 32
                        || name.starts_with('-')
                        || name.ends_with('-')
                        || !name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
                        || id.len() != 16
                        || !id.bytes().all(|b| b.is_ascii_hexdigit())
                })
        })
    {
        return Err(iam_error(
            "InvalidInput",
            "ELBv2 owner must be a load balancer ARN in this account, region and partition",
            StatusCode::BAD_REQUEST,
        ));
    }
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    if action == "ReleaseElbv2ServiceRole" {
        tx.execute("INSERT INTO iam_elbv2_roles(partition,account,region,owner,role_id,role_arn,released) VALUES(?1,?2,?3,?4,'','',1) ON CONFLICT(partition,account,region,owner) DO UPDATE SET released=1",params![ctx.partition(),ctx.account,ctx.region,owner])?;
        tx.commit()?;
        return Ok(json!({"Owner":owner,"Released":true}));
    }
    if action != "AcquireElbv2ServiceRole" {
        return Err(Error::unsupported(action));
    }
    let previous:Option<(String,String,bool)>=tx.query_row("SELECT role_id,role_arn,released FROM iam_elbv2_roles WHERE partition=?1 AND account=?2 AND region=?3 AND owner=?4",params![ctx.partition(),ctx.account,ctx.region,owner],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
    let (id, arn) = if let Some((id, arn, released)) = previous {
        if released {
            return Err(iam_error(
                "InvalidInput",
                "ELBv2 role ownership was released",
                StatusCode::BAD_REQUEST,
            ));
        }
        (id, arn)
    } else {
        service_linked::ensure_service_linked_role(
            &tx,
            ctx,
            "elasticloadbalancing.amazonaws.com",
            None,
        )?;
        let role = load(&tx, ctx, "Role", "AWSServiceRoleForElasticLoadBalancing")?;
        let id = required(&role, "RoleId")?.to_owned();
        let arn = required(&role, "Arn")?.to_owned();
        tx.execute("INSERT INTO iam_elbv2_roles(partition,account,region,owner,role_id,role_arn,released) VALUES(?1,?2,?3,?4,?5,?6,0)",params![ctx.partition(),ctx.account,ctx.region,owner,id,arn])?;
        (id, arn)
    };
    tx.commit()?;
    Ok(json!({"Owner":owner,"RoleId":id,"RoleArn":arn}))
}

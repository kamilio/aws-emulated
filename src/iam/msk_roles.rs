//! Durable service-linked role references for independently owned MSK clusters.
use super::*;

pub fn handle(store: &Store, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    let owner = required(input, "Owner")?;
    let prefix = format!(
        "arn:{}:kafka:{}:{}:cluster/",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    if owner
        .strip_prefix(&prefix)
        .and_then(|rest| rest.split_once('/'))
        .is_none_or(|(name, id)| {
            name.is_empty()
                || name.len() > 64
                || !name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"_-".contains(&b))
                || id
                    .strip_suffix("-1")
                    .or_else(|| id.strip_suffix("-s2"))
                    .is_none_or(|id| uuid::Uuid::parse_str(id).is_err())
        })
    {
        return Err(iam_error(
            "InvalidInput",
            "MSK owner must be a cluster ARN in this account, region and partition",
            StatusCode::BAD_REQUEST,
        ));
    }
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    if action == "ReleaseMskServiceRole" {
        tx.execute("INSERT INTO iam_msk_roles(partition,account,region,owner,role_id,role_arn,released) VALUES(?1,?2,?3,?4,'','',1) ON CONFLICT(partition,account,region,owner) DO UPDATE SET released=1",params![ctx.partition(),ctx.account,ctx.region,owner])?;
        tx.commit()?;
        return Ok(json!({"Owner":owner,"Released":true}));
    }
    if action != "AcquireMskServiceRole" {
        return Err(Error::unsupported(action));
    }
    let previous:Option<(String,String,bool)>=tx.query_row("SELECT role_id,role_arn,released FROM iam_msk_roles WHERE partition=?1 AND account=?2 AND region=?3 AND owner=?4",params![ctx.partition(),ctx.account,ctx.region,owner],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
    let (id, arn) = if let Some((id, arn, released)) = previous {
        if released {
            return Err(iam_error(
                "InvalidInput",
                "MSK role ownership was released",
                StatusCode::BAD_REQUEST,
            ));
        }
        (id, arn)
    } else {
        service_linked::ensure_service_linked_role(&tx, ctx, "kafka.amazonaws.com", None)?;
        let role = load(&tx, ctx, "Role", "AWSServiceRoleForKafka")?;
        let id = required(&role, "RoleId")?.to_owned();
        let arn = required(&role, "Arn")?.to_owned();
        tx.execute("INSERT INTO iam_msk_roles(partition,account,region,owner,role_id,role_arn,released) VALUES(?1,?2,?3,?4,?5,?6,0)",params![ctx.partition(),ctx.account,ctx.region,owner,id,arn])?;
        (id, arn)
    };
    tx.commit()?;
    Ok(json!({"Owner":owner,"RoleId":id,"RoleArn":arn}))
}

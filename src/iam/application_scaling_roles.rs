//! Service-linked role ownership for independently registered scalable targets.
use super::*;

pub fn handle(store: &Store, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    let owner = required(input, "Owner")?;
    let prefix = format!(
        "arn:{}:application-autoscaling:{}:{}:scalable-target/",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    if owner
        .strip_prefix(&prefix)
        .is_none_or(|id| id.len() != 32 || !id.bytes().all(|v| v.is_ascii_hexdigit()))
    {
        return Err(iam_error(
            "InvalidInput",
            "Scaling owner must be a target ARN in this account, region and partition",
            StatusCode::BAD_REQUEST,
        ));
    }
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    if action == "ReleaseApplicationScalingServiceRole" {
        tx.execute("INSERT INTO iam_application_scaling_roles(partition,account,region,owner,namespace,role_id,role_arn,released) VALUES(?1,?2,?3,?4,'','','',1) ON CONFLICT(partition,account,region,owner) DO UPDATE SET released=1",params![ctx.partition(),ctx.account,ctx.region,owner])?;
        tx.commit()?;
        return Ok(json!({"Owner":owner,"Released":true}));
    }
    if action != "AcquireApplicationScalingServiceRole" {
        return Err(Error::unsupported(action));
    }
    let namespace = required(input, "ServiceNamespace")?;
    let (principal, name) = match namespace {
        "ecs" => (
            "ecs.application-autoscaling.amazonaws.com",
            "AWSServiceRoleForApplicationAutoScaling_ECSService",
        ),
        "kafka" => (
            "kafka.application-autoscaling.amazonaws.com",
            "AWSServiceRoleForApplicationAutoScaling_KafkaCluster",
        ),
        _ => {
            return Err(iam_error(
                "InvalidInput",
                "Unsupported scaling namespace",
                StatusCode::BAD_REQUEST,
            ));
        }
    };
    let previous:Option<(String,String,String,bool)>=tx.query_row("SELECT namespace,role_id,role_arn,released FROM iam_application_scaling_roles WHERE partition=?1 AND account=?2 AND region=?3 AND owner=?4",params![ctx.partition(),ctx.account,ctx.region,owner],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).optional()?;
    let (id, arn) = if let Some((saved, id, arn, released)) = previous {
        if released {
            return Err(iam_error(
                "InvalidInput",
                "Scaling role ownership was released",
                StatusCode::BAD_REQUEST,
            ));
        }
        if saved != namespace {
            return Err(Error::new(
                "IdempotentParameterMismatch",
                "Scaling owner was reused for a different service namespace",
            ));
        }
        (id, arn)
    } else {
        service_linked::ensure_service_linked_role(&tx, ctx, principal, None)?;
        let role = load(&tx, ctx, "Role", name)?;
        let id = required(&role, "RoleId")?.to_owned();
        let arn = required(&role, "Arn")?.to_owned();
        tx.execute("INSERT INTO iam_application_scaling_roles(partition,account,region,owner,namespace,role_id,role_arn,released) VALUES(?1,?2,?3,?4,?5,?6,?7,0)",params![ctx.partition(),ctx.account,ctx.region,owner,namespace,id,arn])?;
        (id, arn)
    };
    tx.commit()?;
    Ok(json!({"Owner":owner,"RoleId":id,"RoleArn":arn}))
}

//! Persist subnet/security-group references owned by independent RDS databases.
use super::*;

pub(crate) async fn handle(
    app: &App,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let token = required(input, "token")?;
    uuid::Uuid::parse_str(token).map_err(|_| invalid("Invalid RDS network token"))?;
    let _operation = app.store.ec2_operations.lock().await;
    let mut db = app.store.lock()?;
    let tx = db.transaction()?;
    if action == "ReleaseRdsNetwork" {
        tx.execute("INSERT INTO ec2_rds_networks(account,region,token,owner,request,response,released) VALUES(?1,?2,?3,'','null','{}',1) ON CONFLICT(account,region,token) DO UPDATE SET released=1",params![ctx.account,ctx.region,token])?;
        tx.commit()?;
        return Ok(json!({"token":token,"released":true}));
    }
    if action != "AcquireRdsNetwork" {
        return Err(Error::unsupported(action));
    }
    let owner = required(input, "owner")?;
    let prefix = format!(
        "arn:{}:rds:{}:{}:",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    if owner.strip_prefix(&prefix).and_then(|v| v.strip_prefix("db:").or_else(||v.strip_prefix("cluster:"))).is_none_or(|v| {
        v.is_empty() || v.len() > 63 || !v.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
    }) {
        return Err(invalid(
            "RDS network owner must belong to this account and region",
        ));
    }
    let previous:Option<(String,String,bool)>=tx.query_row("SELECT request,response,released FROM ec2_rds_networks WHERE account=?1 AND region=?2 AND token=?3",params![ctx.account,ctx.region,token],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
    if let Some((request, response, released)) = previous {
        if released {
            return Err(invalid("RDS network ownership was already released"));
        }
        if serde_json::from_str::<Value>(&request)? != *input {
            return Err(Error::new(
                "IdempotentParameterMismatch",
                "RDS network token was used with different parameters",
            ));
        }
        return Ok(serde_json::from_str(&response)?);
    }
    let subnets = input["subnets"]
        .as_array()
        .filter(|v| !v.is_empty() && v.len() <= 20)
        .ok_or_else(|| invalid("Supply 1 to 20 subnets"))?;
    let groups = input["groups"]
        .as_array()
        .filter(|v| v.len() <= 20)
        .ok_or_else(|| invalid("Supply at most 20 security groups"))?;
    let mut resources = json!({"subnet":{},"security-group":{}});
    let mut vpc = None;
    let mut zones = std::collections::BTreeSet::new();
    for id in subnets {
        let id = id.as_str().ok_or_else(|| invalid("Invalid subnet ID"))?;
        let subnet = load(&tx, ctx, "subnet", id).map_err(|error| {
            if error.code == "InvalidSubnetID.NotFound" {
                Error::new(
                    "InvalidSubnet",
                    "Subnet does not exist in this account and region",
                )
            } else {
                error
            }
        })?;
        let current = required(&subnet, "vpcId")?;
        if vpc.as_deref().is_some_and(|v| v != current) {
            return Err(Error::new(
                "InvalidSubnet",
                "All subnets must belong to the same VPC",
            ));
        }
        vpc = Some(current.to_owned());
        zones.insert(required(&subnet, "availabilityZone")?.to_owned());
        resources["subnet"][id] = subnet;
    }
    if zones.len() < 2 {
        return Err(Error::new(
            "DBSubnetGroupDoesNotCoverEnoughAZs",
            "Subnets must cover at least two availability zones",
        ));
    }
    for id in groups {
        let id = id
            .as_str()
            .ok_or_else(|| invalid("Invalid security group ID"))?;
        let group = load(&tx, ctx, "security-group", id).map_err(|error| {
            if error.code == "InvalidGroup.NotFound" {
                Error::new("InvalidParameterValue", "Security group does not exist")
            } else {
                error
            }
        })?;
        if group["vpcId"].as_str() != vpc.as_deref() {
            return Err(Error::new(
                "InvalidParameterValue",
                "Security group must belong to the database VPC",
            ));
        }
        resources["security-group"][id] = group;
    }
    let response = json!({"token":token,"owner":owner,"resources":resources});
    tx.execute("INSERT INTO ec2_rds_networks(account,region,token,owner,request,response,released) VALUES(?1,?2,?3,?4,?5,?6,0)",params![ctx.account,ctx.region,token,owner,input.to_string(),response.to_string()])?;
    tx.commit()?;
    Ok(response)
}

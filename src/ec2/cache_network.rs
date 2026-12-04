//! Persist subnet/security-group references owned by independent ElastiCache clusters.
use super::*;

pub(crate) async fn handle(
    app: &App,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let token = required(input, "token")?;
    uuid::Uuid::parse_str(token).map_err(|_| invalid("Invalid ElastiCache network token"))?;
    let _operation = app.store.ec2_operations.lock().await;
    let mut db = app.store.lock()?;
    let tx = db.transaction()?;
    if action == "ReleaseCacheNetwork" {
        tx.execute("INSERT INTO ec2_cache_networks(account,region,token,owner,request,response,released) VALUES(?1,?2,?3,'','null','{}',1) ON CONFLICT(account,region,token) DO UPDATE SET released=1",params![ctx.account,ctx.region,token])?;
        tx.commit()?;
        return Ok(json!({"token":token,"released":true}));
    }
    if action != "AcquireCacheNetwork" {
        return Err(Error::unsupported(action));
    }
    let owner = required(input, "owner")?;
    let prefix = format!(
        "arn:{}:elasticache:{}:{}:",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    let resource = owner.strip_prefix(&prefix).and_then(|v| v.split_once(':'));
    if resource.is_none_or(|(kind, name)| {
        !matches!(kind, "cluster" | "replicationgroup" | "serverlesscache")
            || name.is_empty()
            || name.len() > 50
            || !name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
    }) {
        return Err(invalid(
            "ElastiCache network owner must belong to this account and region",
        ));
    }
    let previous:Option<(String,String,bool)>=tx.query_row("SELECT request,response,released FROM ec2_cache_networks WHERE account=?1 AND region=?2 AND token=?3",params![ctx.account,ctx.region,token],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
    if let Some((request, response, released)) = previous {
        if released {
            return Err(invalid(
                "ElastiCache network ownership was already released",
            ));
        }
        if serde_json::from_str::<Value>(&request)? != *input {
            return Err(Error::new(
                "IdempotentParameterMismatch",
                "ElastiCache network token was used with different parameters",
            ));
        }
        return Ok(serde_json::from_str(&response)?);
    }
    let subnets = input["subnets"]
        .as_array()
        .filter(|v| !v.is_empty() && v.len() <= 50)
        .ok_or_else(|| invalid("Supply 1 to 50 subnets"))?;
    let groups = input["groups"]
        .as_array()
        .ok_or_else(|| invalid("Security groups must be an array"))?;
    let mut resources = json!({"subnet":{},"security-group":{}});
    let mut vpc = None;
    let mut seen = std::collections::BTreeSet::new();
    for id in subnets {
        let id = id.as_str().ok_or_else(|| invalid("Invalid subnet ID"))?;
        if !seen.insert(id) {
            return Err(invalid("Duplicate subnet"));
        }
        let subnet = load(&tx, ctx, "subnet", id).map_err(|error| {
            if error.code == "InvalidSubnetID.NotFound" {
                Error::new(
                    "InvalidParameterValue",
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
                format!(
                    "Subnets {} and {id} are not in the same VPC.",
                    subnets[0].as_str().expect("validated subnet")
                ),
            ));
        }
        vpc = Some(current.to_owned());
        resources["subnet"][id] = subnet;
    }
    let mut seen = std::collections::BTreeSet::new();
    for id in groups {
        let id = id
            .as_str()
            .ok_or_else(|| invalid("Invalid security group ID"))?;
        if !seen.insert(id) {
            return Err(invalid("Duplicate security group"));
        }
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
                "Security group must belong to the cache VPC",
            ));
        }
        resources["security-group"][id] = group;
    }
    let response = json!({"token":token,"owner":owner,"resources":resources});
    tx.execute("INSERT INTO ec2_cache_networks(account,region,token,owner,request,response,released) VALUES(?1,?2,?3,?4,?5,?6,0)",params![ctx.account,ctx.region,token,owner,input.to_string(),response.to_string()])?;
    tx.commit()?;
    Ok(response)
}

use super::*;

pub(super) fn validate(
    db: &Connection,
    ctx: &Context,
    config: &Value,
) -> Result<Option<&'static str>, Error> {
    let vpc = required(config, "VpcId")?;
    let missing_vpc = || Error::new("InvalidVPCId", "The VPC does not exist in this account");
    let catalog: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='ec2_resources' AND type='table')",
        [],
        |r| r.get(0),
    )?;
    if !catalog {
        return Err(missing_vpc());
    }
    let region: String = db
        .query_row(
            "SELECT region FROM ec2_resources WHERE account=?1 AND kind='vpc' AND id=?2",
            params![ctx.account, vpc],
            |r| r.get(0),
        )
        .optional()?
        .ok_or_else(missing_vpc)?;
    let subnets = config["SubnetConfigurationList"]
        .as_array()
        .ok_or_else(|| invalid("SubnetConfigurationList must be a list"))?;
    for subnet in subnets {
        let valid: bool = db.query_row(
            "SELECT EXISTS(SELECT 1 FROM ec2_resources WHERE account=?1 AND region=?2
             AND kind='subnet' AND id=?3 AND json_extract(document,'$.vpcId')=?4
             AND json_extract(document,'$.availabilityZoneId')=?5)",
            params![
                ctx.account,
                region,
                required(subnet, "SubnetId")?,
                vpc,
                required(subnet, "AvailabilityZoneId")?
            ],
            |r| r.get(0),
        )?;
        if !valid {
            return Ok(Some("INVALID_SUBNET"));
        }
    }
    for subnet in subnets {
        let groups = subnet["SecurityGroupIdList"]
            .as_array()
            .ok_or_else(|| invalid("SecurityGroupIdList must be a list"))?;
        for group in groups {
            let group = group
                .as_str()
                .ok_or_else(|| invalid("Security group ID must be a string"))?;
            let valid: bool = db.query_row(
                "SELECT EXISTS(SELECT 1 FROM ec2_resources WHERE account=?1 AND region=?2
                 AND kind='security-group' AND id=?3 AND json_extract(document,'$.vpcId')=?4)",
                params![ctx.account, region, group, vpc],
                |r| r.get(0),
            )?;
            if !valid {
                return Ok(Some("INVALID_SECURITY_GROUP"));
            }
        }
    }
    Ok(None)
}

// Resolve names only through the source VPC's DNS view. The native transport
// always connects to loopback, never to an arbitrary answer or the host resolver.
pub(super) fn reachable(store: &Store, account: &str, config: &Value) -> Result<bool, Error> {
    use hickory_proto::op::{Message, MessageType, OpCode, Query};
    let db = store.lock()?;
    let scope = db.query_row(
        "SELECT v.region,v.id FROM route53_health_sources s JOIN ec2_resources v
         ON v.account=s.account AND v.kind='vpc' AND v.id=json_extract(s.document,'$.HealthCheckSourceConfig.VpcId')
         WHERE s.account=?1 AND s.id=?2 AND json_extract(s.document,'$.HealthCheckSourceStatus')='CREATE_COMPLETED'",
        params![account,required(config,"HealthCheckSourceId")?],
        |r| Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?))).optional()?;
    let Some(scope) = scope else { return Ok(false) };
    if let Some(address) = config.get("IPAddress") {
        return Ok(address == "127.0.0.1");
    }
    let mut name = Name::from_ascii(required(config, "FullyQualifiedDomainName")?)
        .map_err(|_| invalid("Invalid DNS name"))?;
    name.set_fqdn(true);
    let mut request = Message::new(0, MessageType::Query, OpCode::Query);
    request.queries.push(Query::query(name, RecordType::A));
    let mut answer = Message::new(0, MessageType::Response, OpCode::Query);
    dns::lookup(
        false,
        &db,
        account,
        Some(&scope),
        true,
        &request,
        &mut answer,
    )?;
    Ok(answer
        .answers
        .iter()
        .any(|r| matches!(&r.data,RData::A(a) if a.0==std::net::Ipv4Addr::LOCALHOST)))
}

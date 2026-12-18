use super::*;

// Resolve names through the public or source VPC's DNS view. The native transport
// always connects to loopback, never to an arbitrary answer or the host resolver.
pub(super) fn failure(store: &Store, account: &str, config: &Value) -> Result<Option<&'static str>, Error> {
    use hickory_proto::op::{Message, MessageType, OpCode, Query};
    let db = store.lock()?;
    let scope = if let Some(source_id) = config.get("HealthCheckSourceId") {
        let source = db.query_row(
        "SELECT json_extract(document,'$.HealthCheckSourceConfig.VpcId'), json_extract(internal,'$.RemoteRegion')
         FROM route53_health_sources WHERE account=?1 AND id=?2
         AND json_extract(document,'$.HealthCheckSourceStatus')='CREATE_COMPLETED'",
        params![account,source_id.as_str()],
        |r| Ok((r.get::<_,String>(0)?,r.get::<_,Option<String>>(1)?))).optional()?;
        let Some((vpc, remote)) = source else {
            return Ok(Some("health check source unavailable"));
        };
        let region = match remote {
            Some(region) => region,
            None => db.query_row(
                "SELECT region FROM ec2_resources WHERE account=?1 AND kind='vpc' AND id=?2",
                params![account, vpc],
                |r| r.get(0),
            )?,
        };
        Some((region, vpc))
    } else {
        None
    };
    if config.get("IPAddress").is_some() {
        return Ok(None);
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
        scope.as_ref(),
        scope.is_some(),
        &request,
        &mut answer,
    )?;
    let mut reason = "DNS resolution failed";
    for record in answer.answers {
        if let RData::A(address) = record.data {
            if address.0 == std::net::Ipv4Addr::LOCALHOST {
                return Ok(None);
            }
            reason = "resolved address outside local checker range";
        }
    }
    Ok(Some(reason))
}

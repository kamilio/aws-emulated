//! VPC-scoped authoritative DNS across local and independently owned zones.
use super::*;
use crate::{Context, Error, discovery::Discovery};
use serde_json::{Value, json};

pub(crate) fn enabled(store: &Store, account: &str) -> Result<bool, Error> {
    if !cfg!(feature = "route53") {
        return Ok(true);
    }
    let db = store.lock()?;
    let exists: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='discovery_remote_namespaces')",
        [],
        |r| r.get(0),
    )?;
    Ok(exists && db.query_row("SELECT EXISTS(SELECT 1 FROM discovery_remote_namespaces r JOIN discovery_namespaces n ON n.id=r.namespace WHERE n.account=?1)", [account], |r| r.get::<_,bool>(0))?)
}
fn context(account: &str, vpc: &(String, String)) -> Context {
    Context {
        account: account.into(),
        region: vpc.0.clone(),
        endpoint: String::new(),
        identity: None,
        access_key: String::new(),
    }
}

fn local_zones(
    db: &rusqlite::Connection,
    account: &str,
    vpc: &(String, String),
) -> Result<Vec<Value>, Error> {
    #[cfg(feature = "route53")]
    {
        Ok(crate::route53::dns::visible_zones(db, account, Some(vpc))?
            .into_iter()
            .map(|(_, name, doc)| json!({"Name":name,"PrivateZone":doc["Config"]["PrivateZone"]}))
            .collect())
    }
    #[cfg(not(feature = "route53"))]
    {
        let _ = vpc;
        let exists: bool = db.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='route53_zones')",
            [],
            |r| r.get(0),
        )?;
        if exists
            && db.query_row(
                "SELECT EXISTS(SELECT 1 FROM route53_zones WHERE account=?1)",
                [account],
                |r| r.get::<_, bool>(0),
            )?
        {
            return Err(Error::unsupported(
                "Restore the Route 53 module to resolve saved local DNS zones",
            ));
        }
        Ok(vec![])
    }
}

#[cfg(feature = "ecs")]
pub(crate) async fn zones(
    store: &Store,
    services: Option<&Discovery>,
    account: &str,
    vpc: &(String, String),
) -> Result<Vec<String>, Error> {
    let mut zones = local_zones(&*store.lock()?, account, vpc)?;
    if enabled(store, account)? {
        let services =
            services.ok_or_else(|| Error::unsupported("ECS DNS requires discovered Route 53"))?;
        let response = services
            .json(
                &context(account, vpc),
                "route53",
                "AwsEmulatedRoute53.GetVpcDnsZones",
                &json!({"VpcId":vpc.1}),
            )
            .await?;
        zones.extend(
            response["Zones"]
                .as_array()
                .ok_or_else(|| Error::internal("Invalid discovered DNS zone list"))?
                .iter()
                .cloned(),
        );
    }
    let mut names = zones
        .iter()
        .map(|zone| {
            zone["Name"]
                .as_str()
                .map(|v| v.trim_end_matches('.').to_owned())
                .ok_or_else(|| Error::internal("Invalid discovered DNS zone name"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    names.extend(super::resolver::domains(store, services, account, vpc).await?);
    names.sort();
    names.dedup();
    Ok(names)
}

fn priority(zone: &Value, name: &str) -> Result<Option<(bool, usize)>, Error> {
    if zone.is_null() {
        return Ok(None);
    }
    let zone_name = zone["Name"]
        .as_str()
        .filter(|v| v.ends_with('.'))
        .ok_or_else(|| Error::internal("Invalid discovered DNS zone"))?;
    let private = zone["PrivateZone"]
        .as_bool()
        .ok_or_else(|| Error::internal("Invalid discovered DNS zone type"))?;
    Ok(
        (name == zone_name || name.ends_with(&format!(".{zone_name}")))
            .then_some((private, zone_name.len())),
    )
}

async fn query(
    store: &Store,
    services: Option<&Discovery>,
    account: &str,
    vpc: &(String, String),
    request: &Message,
    depth: u8,
) -> Result<Message, Error> {
    if depth > 16 {
        return Err(Error::internal("DNS alias loop"));
    }
    let mut reply = if let Some(reply) =
        super::resolver::reply(store, services, account, vpc, request).await?
    {
        reply
    } else if !enabled(store, account)? {
        Message::from_vec(
            &super::answer(
                store,
                account,
                Some(vpc),
                true,
                &request
                    .to_vec()
                    .map_err(|e| Error::internal(e.to_string()))?,
                true,
            )
            .ok_or_else(|| Error::internal("Missing local DNS response"))?,
        )
        .map_err(|e| Error::internal(e.to_string()))?
    } else {
        let services = services.ok_or_else(|| Error::unsupported("Missing Route 53 discovery"))?;
        let packet = request
            .to_vec()
            .map_err(|e| Error::internal(e.to_string()))?;
        let response = services
            .json(
                &context(account, vpc),
                "route53",
                "AwsEmulatedRoute53.ResolveVpcDns",
                &json!({"VpcId":vpc.1,"Packet":packet}),
            )
            .await?;
        let remote: Vec<u8> = serde_json::from_value(response["Packet"].clone())?;
        if remote.len() > 65535 {
            return Err(Error::internal("Oversized discovered DNS response"));
        }
        let remote = Message::from_vec(&remote).map_err(|e| Error::internal(e.to_string()))?;
        if remote.metadata.id != request.metadata.id
            || remote.metadata.message_type != MessageType::Response
            || remote.queries != request.queries
        {
            return Err(Error::internal("Mismatched discovered DNS response"));
        }
        let name = request.queries[0].name.to_ascii().to_ascii_lowercase();
        let remote_priority = priority(&response["Zone"], &name)?;
        let reply = {
            let db = store.lock()?;
            let local_priority = local_zones(&db, account, vpc)?
                .iter()
                .map(|zone| priority(zone, &name))
                .collect::<Result<Vec<_>, _>>()?
                .into_iter()
                .flatten()
                .max();
            if remote_priority.is_some() && remote_priority == local_priority {
                return Err(Error::internal(
                    "DNS zone selection is ambiguous across service processes",
                ));
            }
            if remote_priority > local_priority {
                remote
            } else {
                Message::from_vec(
                    &answer_db(&db, account, Some(vpc), true, &packet, true)
                        .ok_or_else(|| Error::internal("Missing local DNS response"))?,
                )
                .map_err(|e| Error::internal(e.to_string()))?
            }
        };
        reply
    };
    if reply.metadata.response_code == ResponseCode::Refused {
        reply = super::upstream(request)
            .await
            .ok_or_else(|| Error::internal("DNS upstream failed"))?;
    }
    if !matches!(
        request.queries[0].query_type,
        RecordType::CNAME | RecordType::ANY
    ) && let Some(record) = reply
        .answers
        .iter()
        .find(|r| {
            r.name.to_lowercase() == request.queries[0].name.to_lowercase()
                && matches!(r.data, RData::CNAME(_))
        })
        .cloned()
        && let RData::CNAME(target) = &record.data
    {
        let mut next = request.clone();
        next.queries[0].name = target.0.clone();
        let tail = Box::pin(query(store, services, account, vpc, &next, depth + 1)).await?;
        reply.answers = vec![record];
        if tail.metadata.response_code != ResponseCode::Refused {
            reply.answers.extend(tail.answers);
            reply.authorities = tail.authorities;
            reply.additionals = tail.additionals;
            reply.metadata.response_code = tail.metadata.response_code;
        } else {
            reply.authorities.clear();
            reply.additionals.clear();
        }
    }
    Ok(reply)
}

pub(super) async fn answer(
    store: &Store,
    services: Option<&Discovery>,
    account: &str,
    vpc: &(String, String),
    packet: &[u8],
    tcp: bool,
) -> Option<Vec<u8>> {
    let request = match Message::from_vec(packet) {
        Ok(request) => request,
        Err(_) => return super::answer(store, account, Some(vpc), true, packet, tcp),
    };
    if request.metadata.message_type != MessageType::Query
        || request.metadata.op_code != OpCode::Query
        || request.queries.len() != 1
        || request.queries[0].query_class != DNSClass::IN
        || matches!(
            request.queries[0].query_type,
            RecordType::AXFR | RecordType::IXFR
        )
        || request.signature.is_some()
        || request.version() != 0
    {
        return super::answer(store, account, Some(vpc), true, packet, tcp);
    }
    let mut reply = match tokio::time::timeout(Duration::from_secs(8), async {
        query(store, services, account, vpc, &request, 0).await
    })
    .await
    {
        Ok(Ok(reply)) => reply,
        _ => {
            let mut reply =
                Message::error_msg(request.metadata.id, OpCode::Query, ResponseCode::ServFail);
            reply.queries = request.queries.clone();
            reply
        }
    };
    reply.metadata.recursion_desired = request.metadata.recursion_desired;
    if request.edns.is_some() && reply.edns.is_none() {
        let mut edns = Edns::new();
        edns.set_max_payload(4096);
        reply.edns = Some(edns);
    }
    let limit = if tcp {
        65535
    } else {
        request.max_payload().clamp(512, 4096) as usize
    };
    if let Ok(bytes) = reply.to_vec()
        && bytes.len() <= limit
    {
        return Some(bytes);
    }
    reply.answers.clear();
    reply.authorities.clear();
    reply.additionals.clear();
    if tcp {
        reply.metadata.response_code = ResponseCode::ServFail;
    } else {
        reply.metadata.truncation = true;
    }
    reply.to_vec().ok()
}

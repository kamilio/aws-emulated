//! VPC-scoped authoritative DNS across local and independently owned zones.
use super::*;
use crate::{Context, Error, discovery::Discovery};
use rusqlite::params;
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

async fn remote_answer(
    services: &Discovery,
    account: &str,
    vpc: &(String, String),
    private_zones: bool,
    request: &Message,
) -> Result<(Message, Value), Error> {
    let packet = request
        .to_vec()
        .map_err(|e| Error::internal(e.to_string()))?;
    let response = services
        .json(
            &context(account, vpc),
            "route53",
            "AwsEmulatedRoute53.ResolveVpcDns",
            &json!({"VpcId":vpc.1,"PrivateZones":private_zones,"Packet":packet}),
        )
        .await?;
    let remote: Vec<u8> = serde_json::from_value(response["Packet"].clone())?;
    if remote.len() > 65535 {
        return Err(Error::internal("Oversized discovered DNS response"));
    }
    let remote = Message::from_vec(&remote).map_err(|e| Error::internal(e.to_string()))?;
    if remote.metadata.id != request.metadata.id
        || remote.metadata.message_type != MessageType::Response
        || remote.metadata.op_code != request.metadata.op_code
        || remote.queries != request.queries
        || remote.signature.is_some()
    {
        return Err(Error::internal("Mismatched discovered DNS response"));
    }
    if !private_zones && response["Zone"]["PrivateZone"] == true {
        return Err(Error::internal(
            "Discovered DNS returned a disabled private zone",
        ));
    }
    Ok((remote, response["Zone"].clone()))
}

// A local catalog keeps its original ownership even when its module is absent.
// Remote bindings survive adding a Route 53 module or losing discovery.
fn guest_remote(
    store: &Store,
    services: Option<&Discovery>,
    account: &str,
    vpc: &(String, String),
) -> Result<bool, Error> {
    let db = store.lock()?;
    if db.query_row(
        "SELECT EXISTS(SELECT 1 FROM dns_route53_bindings WHERE account=?1 AND region=?2 AND vpc=?3)",
        params![account,vpc.0,vpc.1], |r| r.get::<_,bool>(0),
    )? { return Ok(true); }
    if db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='route53_zones')",
        [],
        |r| r.get::<_, bool>(0),
    )? {
        return Ok(false);
    }
    let Some(services) = services else {
        return Ok(false);
    };
    if services.publication()?["services"].get("route53").is_none() {
        return Ok(false);
    }
    db.execute(
        "INSERT INTO dns_route53_bindings(account,region,vpc) VALUES(?1,?2,?3)",
        params![account, vpc.0, vpc.1],
    )?;
    Ok(true)
}

pub(super) async fn guest_answer(
    store: &Store,
    services: Option<&Discovery>,
    account: &str,
    vpc: &(String, String),
    private_zones: bool,
    request: &Message,
) -> Result<Option<Message>, Error> {
    if !guest_remote(store, services, account, vpc)? {
        return Ok(None);
    }
    let services = services.ok_or_else(|| {
        Error::unsupported("Restore service discovery for this VPC's Route 53 owner")
    })?;
    let (reply, zone) = remote_answer(services, account, vpc, private_zones, request).await?;
    // Hosted zones have the same precedence over generated EC2 names as in a
    // combined process, including private negative answers.
    #[cfg(feature = "ec2")]
    if zone.is_null()
        && reply.metadata.response_code == ResponseCode::Refused
        && let Some(reply) = crate::ec2_dns::lookup(&*store.lock()?, account, Some(vpc), request)?
    {
        return Ok(Some(reply));
    }
    #[cfg(not(feature = "ec2"))]
    let _ = zone;
    Ok(Some(reply))
}

async fn query(
    store: &Store,
    services: Option<&Discovery>,
    account: &str,
    vpc: &(String, String),
    request: &Message,
    depth: u8,
    tcp: bool,
) -> Result<Message, Error> {
    if depth > 16 {
        return Err(Error::internal("DNS alias loop"));
    }
    let mut reply = if let Some(reply) =
        super::resolver::reply(store, services, account, vpc, request, tcp).await?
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
        let (remote, zone) = remote_answer(services, account, vpc, true, request).await?;
        let packet = request
            .to_vec()
            .map_err(|e| Error::internal(e.to_string()))?;
        let name = request.queries[0].name.to_ascii().to_ascii_lowercase();
        let remote_priority = priority(&zone, &name)?;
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
        let tail = Box::pin(query(store, services, account, vpc, &next, depth + 1, tcp)).await?;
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
    _peer: std::net::SocketAddr,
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
        query(store, services, account, vpc, &request, 0, tcp).await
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
    #[cfg(feature = "route53resolver")]
    crate::route53resolver::dns::log_query(store, &super::resolver::context(account, vpc), &vpc.1, &request.queries[0], &reply, tcp, Some(_peer));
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

#[cfg(all(test, feature = "ec2", not(feature = "route53")))]
mod tests {
    use super::*;
    use hickory_proto::{op::Query, rr::Name};

    #[tokio::test]
    async fn guest_owner_checkpoint_failures_and_missing_discovery_fail_closed() {
        let directory = std::env::current_dir()
            .unwrap()
            .join(".work")
            .join(format!("guest-dns-owner-{}", uuid::Uuid::new_v4()));
        let database = directory.join("state.sqlite");
        let store = Store::open(&database).unwrap();
        let path = directory.join("endpoints.json");
        std::fs::write(
            &path,
            json!({"services":{"route53":"http://127.0.0.1:9"}}).to_string(),
        )
        .unwrap();
        let services = Discovery::new(&path).unwrap();
        let scope = ("us-east-1".into(), "vpc-00000000000000001".into());
        let account = "000000000000";
        store.lock().unwrap().execute_batch("CREATE TRIGGER fail_binding BEFORE INSERT ON dns_route53_bindings BEGIN SELECT RAISE(FAIL,'checkpoint failed'); END;").unwrap();
        let mut request = Message::new(1, MessageType::Query, OpCode::Query);
        request.queries.push(Query::query(
            Name::from_ascii("localhost.").unwrap(),
            RecordType::A,
        ));
        let reply = super::super::resolve_discovered(
            &store,
            account,
            &scope,
            true,
            &request.to_vec().unwrap(),
            false,
            Some(&services),
        )
        .await
        .unwrap();
        assert_eq!(
            Message::from_vec(&reply).unwrap().metadata.response_code,
            ResponseCode::ServFail
        );
        assert_eq!(
            store
                .lock()
                .unwrap()
                .query_row("SELECT count(*) FROM dns_route53_bindings", [], |r| r
                    .get::<_, i64>(0))
                .unwrap(),
            0
        );
        store
            .lock()
            .unwrap()
            .execute_batch("DROP TRIGGER fail_binding")
            .unwrap();
        assert!(guest_remote(&store, Some(&services), account, &scope).unwrap());
        drop(store);
        let store = Store::open(&database).unwrap();
        std::fs::remove_file(path).unwrap();
        assert!(guest_remote(&store, None, account, &scope).unwrap());
        assert!(
            guest_answer(&store, None, account, &scope, true, &request)
                .await
                .is_err()
        );
        // A later local catalog must not replace a persisted remote owner.
        store
            .lock()
            .unwrap()
            .execute_batch("CREATE TABLE route53_zones(id TEXT PRIMARY KEY)")
            .unwrap();
        assert!(guest_remote(&store, None, account, &scope).unwrap());
        // Other accounts/VPCs retain their local catalogs and do not inherit it.
        assert!(!guest_remote(&store, None, "111122223333", &scope).unwrap());
        assert!(
            !guest_remote(
                &store,
                None,
                account,
                &("eu-west-1".into(), scope.1.clone())
            )
            .unwrap()
        );
        drop(store);
        std::fs::remove_dir_all(directory).unwrap();
    }
}

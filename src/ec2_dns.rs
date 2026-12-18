//! Amazon-provided instance names in the querying VPC and its direct peers.
use crate::{
    Error,
    ec2_catalog::{dns_enabled, private_dns, private_dns_suffix, public_dns},
};
use hickory_proto::{
    op::{Message, MessageType, OpCode, ResponseCode},
    rr::{
        RData, Record, RecordType,
        rdata::{A, AAAA},
    },
};
use rusqlite::{Connection, params};
use serde_json::Value;
use std::net::{Ipv4Addr, Ipv6Addr};

fn peers(db: &Connection, account: &str, vpc: &(String, String)) -> Result<Vec<Value>, Error> {
    let mut statement = db.prepare("SELECT document FROM ec2_resources WHERE account=?1 AND region=?2 AND kind='vpc-peering-connection' AND json_extract(document,'$.status.code')='active'")?;
    let mut peers = Vec::new();
    for row in statement.query_map(params![account, vpc.0], |r| r.get::<_, String>(0))? {
        let row: Value = serde_json::from_str(&row?)?;
        for (local, remote) in [
            ("requesterVpcInfo", "accepterVpcInfo"),
            ("accepterVpcInfo", "requesterVpcInfo"),
        ] {
            if row[local]["ownerId"] == account
                && row[local]["region"] == vpc.0
                && row[local]["vpcId"] == vpc.1
            {
                peers.push(row[remote].clone());
            }
        }
    }
    Ok(peers)
}

pub(crate) fn lookup(
    db: &Connection,
    account: &str,
    vpc: Option<&(String, String)>,
    request: &Message,
) -> Result<Option<Message>, Error> {
    let question = &request.queries[0];
    let name = question
        .name
        .to_ascii()
        .trim_end_matches('.')
        .to_ascii_lowercase();
    let private = name == "ec2.internal"
        || name.ends_with(".ec2.internal")
        || name.ends_with(".compute.internal");
    let public = name
        .strip_prefix("ec2-")
        .and_then(|rest| rest.split_once('.'))
        .and_then(|(ip, domain)| {
            let ip = ip.replace('-', ".").parse::<Ipv4Addr>().ok()?;
            let region = if domain == "compute-1.amazonaws.com" {
                "us-east-1"
            } else {
                domain
                    .strip_suffix(".compute.amazonaws.com.cn")
                    .or_else(|| domain.strip_suffix(".compute.amazonaws.com"))?
            };
            (public_dns(&ip.to_string(), region) == name).then_some((ip, region.to_owned()))
        });
    if !private && public.is_none() {
        return Ok(None);
    }
    let source_enabled = match vpc {
        Some(vpc) => dns_enabled(&db, account, &vpc.0, &vpc.1)?,
        None => false,
    };
    let peers = match vpc {
        Some(vpc) => peers(&db, account, vpc)?,
        None => vec![],
    };
    let mut address = None;
    let mut ipv6_address = None;
    if private && let Some(vpc) = vpc {
        let own = serde_json::json!({"ownerId":account,"region":vpc.0,"vpcId":vpc.1,"peeringOptions":{"allowDnsResolutionFromRemoteVpc":true}});
        if source_enabled {
            for scope in std::iter::once(&own).chain(peers.iter()) {
                let (Some(owner), Some(region), Some(id)) = (
                    scope["ownerId"].as_str(),
                    scope["region"].as_str(),
                    scope["vpcId"].as_str(),
                ) else {
                    continue;
                };
                if !dns_enabled(&db, owner, region, id)? {
                    continue;
                }
                if let Some((instance_id, suffix)) = name.split_once('.')
                    && instance_id.starts_with("i-")
                    && suffix == private_dns_suffix(region)
                {
                    let mut statement = db.prepare("SELECT document FROM ec2_resources WHERE account=?1 AND region=?2 AND kind='instance' AND id=?3 AND json_extract(document,'$.vpcId')=?4 AND json_extract(document,'$.instanceState.name') != 'terminated'")?;
                    for row in statement
                        .query_map(params![owner, region, instance_id, id], |r| {
                            r.get::<_, String>(0)
                        })?
                    {
                        let instance: Value = serde_json::from_str(&row?)?;
                        let options = &instance["privateDnsNameOptions"];
                        let ip = instance["privateIpAddress"]
                            .as_str()
                            .and_then(|ip| ip.parse::<Ipv4Addr>().ok());
                        if options["enableResourceNameDnsARecord"] == true
                            && (ip.is_some_and(|ip| ip.is_private())
                                || scope["peeringOptions"]["allowDnsResolutionFromRemoteVpc"]
                                    == true)
                        {
                            address = ip;
                        }
                        if options["enableResourceNameDnsAAAARecord"] == true
                            && scope["peeringOptions"]["allowDnsResolutionFromRemoteVpc"] == true
                        {
                            let interfaces = instance["networkInterfaceSet"].as_array();
                            let primary = interfaces.and_then(|interfaces| {
                                interfaces
                                    .iter()
                                    .find(|interface| interface["attachment"]["deviceIndex"] == 0)
                                    .or_else(|| interfaces.first())
                            });
                            let ips = primary
                                .and_then(|interface| interface["ipv6AddressesSet"].as_array());
                            ipv6_address = ips
                                .and_then(|ips| {
                                    ips.iter()
                                        .find(|ip| ip["isPrimaryIpv6"] == true)
                                        .or_else(|| ips.first())
                                })
                                .and_then(|ip| ip["ipv6Address"].as_str())
                                .and_then(|ip| ip.parse::<Ipv6Addr>().ok());
                        }
                    }
                }
                if !name.starts_with("ip-") {
                    continue;
                }
                let mut statement = db.prepare("SELECT document FROM ec2_resources WHERE account=?1 AND region=?2 AND kind='network-interface' AND json_extract(document,'$.vpcId')=?3")?;
                for row in
                    statement.query_map(params![owner, region, id], |r| r.get::<_, String>(0))?
                {
                    let interface: Value = serde_json::from_str(&row?)?;
                    for item in interface["privateIpAddressesSet"]
                        .as_array()
                        .into_iter()
                        .flatten()
                    {
                        let Some(ip) = item["privateIpAddress"].as_str() else {
                            continue;
                        };
                        if private_dns(ip, region) == name
                            && let Ok(ip) = ip.parse::<Ipv4Addr>()
                        {
                            // RFC1918 peer names resolve by default. Other address
                            // ranges require the destination's peering DNS option.
                            if ip.is_private()
                                || scope["peeringOptions"]["allowDnsResolutionFromRemoteVpc"]
                                    == true
                            {
                                address = Some(ip);
                            }
                        }
                    }
                }
            }
        }
    } else if let Some((public_ip, region)) = public {
        let mut statement = db.prepare("SELECT account,document FROM ec2_resources WHERE region=?1 AND kind='instance' AND json_extract(document,'$.ipAddress')=?2")?;
        let rows = statement
            .query_map(params![region, public_ip.to_string()], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        // Public names outside the local catalog retain upstream resolution.
        if rows.is_empty() {
            return Ok(None);
        }
        for (owner, document) in rows {
            let instance: Value = serde_json::from_str(&document)?;
            let Some(id) = instance["vpcId"].as_str() else {
                continue;
            };
            if instance["instanceState"]["name"] == "terminated"
                || !dns_enabled(&db, &owner, &region, id)?
            {
                continue;
            }
            let private = source_enabled
                && ((vpc.is_some_and(|vpc| owner == account && region == vpc.0 && id == vpc.1))
                    || peers.iter().any(|scope| {
                        scope["ownerId"] == owner
                            && scope["region"] == region
                            && scope["vpcId"] == id
                            && scope["peeringOptions"]["allowDnsResolutionFromRemoteVpc"] == true
                    }));
            address = if private {
                instance["privateIpAddress"]
                    .as_str()
                    .and_then(|ip| ip.parse().ok())
            } else {
                Some(public_ip)
            };
        }
    }
    let mut reply = Message::new(request.metadata.id, MessageType::Response, OpCode::Query);
    reply.metadata.authoritative = true;
    reply.metadata.recursion_desired = request.metadata.recursion_desired;
    reply.queries = request.queries.clone();
    if let Some(ip) = address {
        if matches!(question.query_type, RecordType::A | RecordType::ANY) {
            reply.answers.push(Record::from_rdata(
                question.name.clone(),
                60,
                RData::A(A(ip)),
            ));
        }
    }
    if let Some(ip) = ipv6_address
        && matches!(question.query_type, RecordType::AAAA | RecordType::ANY)
    {
        reply.answers.push(Record::from_rdata(
            question.name.clone(),
            60,
            RData::AAAA(AAAA(ip)),
        ));
    }
    if address.is_none() && ipv6_address.is_none() {
        reply.metadata.response_code = ResponseCode::NXDomain;
    }
    Ok(Some(reply))
}

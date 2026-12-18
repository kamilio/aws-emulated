//! Modular Route 53 hosted zones and DNS record management.
pub(crate) mod cloudmap;
pub(crate) mod control;
mod protections;
#[cfg(feature = "discovery")]
pub(crate) mod discovered;
#[cfg(all(feature = "discovery", not(feature = "elbv2")))]
pub use discovered::refresh_aliases;
#[cfg(feature = "discovery")]
pub use discovered::handle as handle_discovered;
#[cfg(feature = "discovery")]
pub use cloudmap::{apply as apply_cloudmap, check_status as cloudmap_health, get_zone as get_cloudmap_zone};
mod traffic;
mod health;
mod sources;
mod source_network;
mod probes;
pub use probes::monitor;
mod guardrails;
mod activity;
mod history;
mod delegation;
mod cidr;
mod geo;
mod proximity;
mod query_logs;
pub(crate) use health::healthy;
pub mod dns;
use crate::{Context, Error, Store};
use axum::{
    body::Bytes,
    http::{HeaderMap, Method, StatusCode, Uri},
    response::{IntoResponse, Response},
};
use hickory_proto::rr::{Name, RData, RecordType};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::str::FromStr;

// Approximate regional centers for the Route 53 ResourceRecordSet.Region enum.
// Local DNS has no AWS latency measurements or resolver IP geolocation.
fn region_center(region: &str) -> Option<(f64, f64)> {
    Some(match region {
        "af-south-1" => (-34.0, 18.0),
        "ap-east-1" => (22.0, 114.0),
        "ap-east-2" => (25.0, 122.0),
        "ap-northeast-1" => (36.0, 140.0),
        "ap-northeast-2" => (38.0, 127.0),
        "ap-northeast-3" => (35.0, 136.0),
        "ap-south-1" => (19.0, 73.0),
        "ap-south-2" => (17.0, 78.0),
        "ap-southeast-1" => (1.0, 104.0),
        "ap-southeast-2" => (-34.0, 151.0),
        "ap-southeast-3" => (-6.0, 107.0),
        "ap-southeast-4" => (-38.0, 145.0),
        "ap-southeast-5" => (3.0, 102.0),
        "ap-southeast-6" => (-37.0, 175.0),
        "ap-southeast-7" => (14.0, 101.0),
        "ca-central-1" => (46.0, -74.0),
        "ca-west-1" => (51.0, -114.0),
        "cn-north-1" => (40.0, 116.0),
        "cn-northwest-1" => (38.0, 106.0),
        "eu-central-1" => (50.0, 9.0),
        "eu-central-2" => (47.0, 9.0),
        "eu-north-1" => (59.0, 18.0),
        "eu-south-1" => (45.0, 9.0),
        "eu-south-2" => (42.0, -1.0),
        "eu-west-1" => (53.0, -6.0),
        "eu-west-2" => (51.0, 0.0),
        "eu-west-3" => (49.0, 2.0),
        "eusc-de-east-1" => (52.0, 13.0),
        "il-central-1" => (32.0, 35.0),
        "me-central-1" => (25.0, 55.0),
        "me-south-1" => (26.0, 51.0),
        "mx-central-1" => (21.0, -100.0),
        "sa-east-1" => (-24.0, -47.0),
        "us-east-1" => (39.0, -77.0),
        "us-east-2" => (40.0, -83.0),
        "us-gov-east-1" => (39.0, -77.0),
        "us-gov-west-1" => (46.0, -119.0),
        "us-west-1" => (37.0, -122.0),
        "us-west-2" => (46.0, -119.0),
        _ => return None,
    })
}

fn invalid(message: impl Into<String>) -> Error {
    Error::new("InvalidInput", message)
}
fn required<'a>(input: &'a Value, key: &str) -> Result<&'a str, Error> {
    input[key]
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| invalid(format!("{key} is required")))
}
fn text<'a>(input: &'a Value, key: &str) -> &'a str {
    input[key].as_str().unwrap_or_default()
}
fn list(input: &Value, key: &str) -> Vec<Value> {
    input[key].as_array().cloned().unwrap_or_default()
}
fn integer(input: &Value, key: &str, default: u64, max: u64) -> Result<u64, Error> {
    match input.get(key) {
        None => Ok(default),
        Some(v) => v
            .as_u64()
            .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
            .filter(|n| *n <= max)
            .ok_or_else(|| invalid(format!("Invalid {key}"))),
    }
}
fn boolean(input: &Value, key: &str, default: bool) -> Result<bool, Error> {
    match input.get(key) {
        None => Ok(default),
        Some(Value::Bool(b)) => Ok(*b),
        Some(Value::String(s)) if s == "true" => Ok(true),
        Some(Value::String(s)) if s == "false" => Ok(false),
        _ => Err(invalid(format!("Invalid {key}"))),
    }
}
const CLOUDFRONT_ZONE: &str = "Z2FDTNDATAQYW2";

fn dns_name(value: &str) -> Result<String, Error> {
    let mut name = Name::from_ascii(value).map_err(|_| invalid("Invalid DNS name"))?;
    name.set_fqdn(true);
    if name.is_root() {
        return Err(invalid("Root DNS names are not supported"));
    }
    Ok(name.to_lowercase().to_ascii())
}
fn id(value: &str) -> &str {
    value.rsplit('/').next().unwrap_or(value)
}
fn load(db: &Connection, ctx: &Context, identifier: &str) -> Result<(Value, Value), Error> {
    let row: Option<(String, String)> = db
        .query_row(
            "SELECT document,internal FROM route53_zones WHERE account=?1 AND id=?2",
            params![ctx.account, id(identifier)],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let (doc, private) = row.ok_or_else(|| {
        let mut error = Error::new("NoSuchHostedZone", "Hosted zone does not exist");
        error.status = StatusCode::NOT_FOUND;
        error
    })?;
    Ok((serde_json::from_str(&doc)?, serde_json::from_str(&private)?))
}
fn save(db: &Connection, zone: &Value, private: &Value) -> Result<(), Error> {
    db.execute(
        "UPDATE route53_zones SET document=?1,internal=?2 WHERE id=?3",
        params![
            zone.to_string(),
            private.to_string(),
            id(required(zone, "Id")?)
        ],
    )?;
    Ok(())
}
fn discovery_records(db: &Connection, zone: &str) -> Result<Vec<(String, Value)>, Error> {
    let mut statement =
        db.prepare("SELECT policy,document FROM route53_service_records WHERE zone=?1")?;
    statement
        .query_map([id(zone)], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        })?
        .map(|r| {
            let (policy, document) = r?;
            Ok((policy, serde_json::from_str(&document)?))
        })
        .collect()
}
fn records(db: &Connection, zone: &str) -> Result<Vec<Value>, Error> {
    let mut stmt = db.prepare("SELECT document FROM route53_records WHERE zone=?1")?;
    let mut records = stmt
        .query_map([id(zone)], |r| r.get::<_, String>(0))?
        .map(|v| Ok(serde_json::from_str(&v?)?))
        .collect::<Result<Vec<_>, Error>>()?;
    for (_, group) in discovery_records(db, zone)? {
        records.extend(
            group
                .as_array()
                .ok_or_else(|| Error::internal("Invalid Cloud Map DNS state"))?
                .iter()
                .map(|v| v["record"].clone()),
        );
    }
    Ok(records)
}
fn change(db: &Connection, ctx: &Context, comment: &str) -> Result<Value, Error> {
    let identifier = format!(
        "C{}",
        &uuid::Uuid::new_v4().simple().to_string().to_uppercase()[..31]
    );
    let doc = json!({"Id":format!("/change/{identifier}"),"Status":"INSYNC","SubmittedAt":chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis,true),"Comment":comment});
    db.execute(
        "INSERT INTO route53_changes(id,account,document) VALUES(?1,?2,?3)",
        params![identifier, ctx.account, doc.to_string()],
    )?;
    Ok(doc)
}
fn member(key: &str) -> Option<&'static str> {
    match key {
        "QueryLoggingConfigs" => Some("QueryLoggingConfig"),
        "GeoLocationDetailsList" => Some("GeoLocationDetails"),
        "TrafficPolicies" => Some("TrafficPolicy"),
        "TrafficPolicySummaries" => Some("TrafficPolicySummary"),
        "TrafficPolicyInstances" => Some("TrafficPolicyInstance"),
        "Changes" => Some("Change"),
        "ChangeGuardrails" => Some("ChangeGuardrail"),
        "ChangeBatchSummaries" => Some("ChangeBatchSummary"),
        "ResourceRecordSetChanges" => Some("ResourceRecordSetChange"),
        "CidrList" => Some("Cidr"),
        "CidrCollections" | "CidrLocations" | "CidrBlocks" => Some("member"),
        "ResourceRecords" => Some("ResourceRecord"),
        "ResourceRecordSetProtections" => Some("ResourceRecordSetProtection"),
        "Protections" => Some("ResourceRecordSetProtectionConfig"),
        "Errors" => Some("ProtectionError"),
        "ResourceRecordSets" => Some("ResourceRecordSet"),
        "HostedZones" => Some("HostedZone"),
        "HostedZoneSummaries" => Some("HostedZoneSummary"),
        "VPCs" => Some("VPC"),
        "NameServers" => Some("NameServer"),
        "ResourceIds" => Some("ResourceId"),
        "ResourceTagSets" => Some("ResourceTagSet"),
        "DelegationSets" => Some("DelegationSet"),
        "RecordData" => Some("RecordDataEntry"),
        "HealthCheckSources" => Some("HealthCheckSource"),
        "SubnetConfigurationList" => Some("SubnetConfiguration"),
        "SecurityGroupIdList" => Some("SecurityGroupId"),
        "HealthChecks" => Some("HealthCheck"),
        "Regions" => Some("Region"),
        "ChildHealthChecks" => Some("ChildHealthCheck"),
        "HealthCheckObservations" => Some("HealthCheckObservation"),
        "Dimensions" => Some("Dimension"),
        "ResetElements" => Some("ResettableElementName"),
        "Tags" | "AddTags" => Some("Tag"),
        "RemoveTagKeys" => Some("Key"),
        _ => None,
    }
}
fn decode(body: &[u8]) -> Result<Value, Error> {
    if body.is_empty() {
        return Ok(json!({}));
    }
    let raw = std::str::from_utf8(body).map_err(|_| invalid("XML must be UTF-8"))?;
    let xml = roxmltree::Document::parse(raw).map_err(|_| invalid("Malformed XML request"))?;
    node_value(xml.root_element(), 0)
}
fn node_value(node: roxmltree::Node<'_, '_>, depth: usize) -> Result<Value, Error> {
    if depth > 32 {
        return Err(invalid("XML nesting exceeds 32 levels"));
    }
    let children = node
        .children()
        .filter(roxmltree::Node::is_element)
        .collect::<Vec<_>>();
    if let Some(expected) = member(node.tag_name().name()) {
        let expected = if node.tag_name().name() == "Changes"
            && node.parent_element().is_some_and(|p| p.tag_name().name() == "ChangeCidrCollectionRequest")
        { "member" } else if node.tag_name().name() == "Protections"
            && node.parent_element().is_some_and(|p| p.tag_name().name() == "DeleteResourceRecordSetProtectionsRequest")
        { "ResourceRecordSetProtectionKey" } else { expected };
        if children.iter().any(|n| n.tag_name().name() != expected) {
            return Err(invalid("Invalid XML list member"));
        }
        return Ok(json!(
            children
                .into_iter()
                .map(|n| node_value(n, depth + 1))
                .collect::<Result<Vec<_>, _>>()?
        ));
    }
    if children.is_empty() {
        return Ok(json!(node.text().unwrap_or_default()));
    }
    let mut out = serde_json::Map::new();
    for child in children {
        if out
            .insert(
                child.tag_name().name().to_owned(),
                node_value(child, depth + 1)?,
            )
            .is_some()
        {
            return Err(invalid("Duplicate XML field"));
        }
    }
    Ok(Value::Object(out))
}
fn escape(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&apos;")
}
fn encode(value: &Value) -> String {
    fn field(key: &str, value: &Value, out: &mut String) {
        if value.is_null() {
            return;
        }
        out.push_str(&format!("<{key}>"));
        match value {
            Value::Object(map) => {
                for (k, v) in map {
                    field(k, v, out)
                }
            }
            Value::Array(rows) => {
                for row in rows {
                    field(member(key).unwrap_or("member"), row, out)
                }
            }
            Value::String(s) => out.push_str(&escape(s)),
            _ => out.push_str(&value.to_string()),
        }
        out.push_str(&format!("</{key}>"));
    }
    let mut out = String::new();
    if let Some(map) = value.as_object() {
        for (key, value) in map {
            field(key, value, &mut out)
        }
    }
    out
}
pub fn is_request(uri: &Uri, headers: &HeaderMap) -> bool {
    let service = headers
        .get("authorization")
        .and_then(|h| h.to_str().ok())
        .and_then(|a| a.split("Credential=").nth(1))
        .and_then(|c| c.split('/').nth(3))
        .map(str::to_owned)
        .or_else(|| {
            url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
                .find(|(k, _)| k == "X-Amz-Credential")
                .and_then(|(_, v)| v.split('/').nth(3).map(str::to_owned))
        });
    if url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
        .any(|(k, _)| k == "AWSAccessKeyId")
    {
        return false;
    }
    service.is_none_or(|s| s == "route53") && uri.path().starts_with("/2013-04-01/")
}
pub fn handle(
    store: &Store,
    ctx: &Context,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    body: Bytes,
) -> Response {
    let mut ctx = ctx.clone();
    #[cfg(feature = "discovery")]
    if *method == Method::POST
        && uri.path() == "/"
        && let Some(action) = headers
            .get("x-amz-target")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("AwsEmulatedRoute53."))
    {
        let result = (|| {
            ctx.resolve_credentials(store, headers, uri)?;
            dns::service(store, &ctx, action, &serde_json::from_slice(&body)?)
        })();
        return match result {
            Ok(output) => axum::Json(output).into_response(),
            Err(error) => error.json_response(),
        };
    }
    let result: Result<(StatusCode, &'static str, Value), Error> = (|| {
        ctx.resolve_credentials(store, headers, uri)?;
        let input = decode(&body)?;
        let query = url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
            .map(|(k, v)| (k.into_owned(), json!(v)))
            .collect::<serde_json::Map<_, _>>();
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        let (status, action, output) = control::dispatch(
            &tx,
            &ctx,
            method,
            uri.path(),
            &Value::Object(query),
            &input,
            None,
        )?;
        tx.commit()?;
        Ok((status, action, output))
    })();
    respond(result)
}
pub fn respond(result: Result<(StatusCode, &'static str, Value), Error>) -> Response {
    let (status, root, output) = match result {
        Ok((status, action, output)) => (status, format!("{action}Response"), output),
        Err(error) => {
            let mut body = json!({"Error":{"Code":error.code,"Message":error.message,"Type":"Sender"},"RequestId":uuid::Uuid::new_v4().to_string()});
            body["Error"].as_object_mut().unwrap().extend(error.details);
            (error.status, "ErrorResponse".to_owned(), body)
        }
    };
    let xml = format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?><{root} xmlns=\"https://route53.amazonaws.com/doc/2013-04-01/\">{}</{root}>",
        encode(&output)
    );
    let mut response = (status, [("content-type", "text/xml")], xml).into_response();
    if let Some(change) = output["ChangeInfo"]["Id"].as_str() {
        response.headers_mut().insert("x-amzn-requestid", id(change).parse().expect("change ID"));
    }
    if status == StatusCode::CREATED
        && let Some(zone) = output["HostedZone"]["Id"].as_str()
    {
        response.headers_mut().insert(
            "location",
            format!("/2013-04-01{zone}").parse().expect("zone location"),
        );
    }
    if status == StatusCode::CREATED {
        let location = if let Some(config) = output.get("QueryLoggingConfig") {
            Some(format!("/2013-04-01/queryloggingconfig/{}", text(config, "Id")))
        } else if let Some(collection) = output.get("Collection") {
            Some(format!("/2013-04-01/cidrcollection/{}", text(collection, "Id")))
        } else if let Some(source) = output["HealthCheckSourceId"].as_str() {
            Some(format!("/2013-04-01/healthchecksource/{source}"))
        } else if let Some(check) = output.get("HealthCheck") {
            Some(format!("/2013-04-01/healthcheck/{}", text(check, "Id")))
        } else if root == "CreateReusableDelegationSetResponse" {
            Some(format!("/2013-04-01{}", text(&output["DelegationSet"], "Id")))
        } else if let Some(policy) = output.get("TrafficPolicy") {
            Some(format!(
                "/2013-04-01/trafficpolicy/{}/{}",
                text(policy, "Id"),
                policy["Version"]
            ))
        } else {
            output
                .get("TrafficPolicyInstance")
                .map(|v| format!("/2013-04-01/trafficpolicyinstance/{}", text(v, "Id")))
        };
        if let Some(location) = location {
            response.headers_mut().insert(
                "location",
                location.parse().expect("traffic policy location"),
            );
        }
    }
    response
}
/// Embed only the Route 53 HTTP API.
pub fn router(
    data: impl AsRef<std::path::Path>,
) -> Result<axum::Router, Box<dyn std::error::Error>> {
    use axum::extract::State;
    let store = std::sync::Arc::new(Store::open(data.as_ref())?);
    Ok(axum::Router::new()
        .fallback(
            |State(store): State<std::sync::Arc<Store>>,
             method: Method,
             uri: Uri,
             headers: HeaderMap,
             body: Bytes| async move {
                let ctx = Context::from_request(&headers, &uri, "");
                handle(&store, &ctx, &method, &uri, &headers, body)
            },
        )
        .layer(axum::extract::DefaultBodyLimit::max(4 * 1024 * 1024))
        .with_state(store))
}

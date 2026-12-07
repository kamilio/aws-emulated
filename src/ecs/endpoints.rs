//! AWS names advertised to native tasks, separate from host socket bindings.
use super::*;

pub fn load_balancer_name(document: &Value) -> Option<String> {
    let arn = document["LoadBalancerArn"].as_str()?;
    let region = arn.split(':').nth(3)?;
    let id = arn.rsplit('/').next()?;
    let name = document["LoadBalancerName"].as_str()?;
    let internal = if document["Scheme"] == "internal" {
        "internal-"
    } else {
        ""
    };
    let suffix = if arn.starts_with("arn:aws-cn:") {
        "amazonaws.com.cn"
    } else {
        "amazonaws.com"
    };
    Some(if document["Type"] == "network" {
        format!("{internal}{name}-{id}.elb.{region}.{suffix}")
    } else {
        format!("{internal}{name}-{id}.{region}.elb.{suffix}")
    })
}

pub fn interface_name(document: &Value) -> Option<String> {
    let id = document["vpcEndpointId"].as_str()?;
    let service = document["serviceName"].as_str()?.rsplit('.').next()?;
    let region = document["serviceRegion"].as_str()?;
    let suffix = if region.starts_with("cn-") {
        "amazonaws.com.cn"
    } else {
        "amazonaws.com"
    };
    Some(format!(
        "{id}-{}.{}.{}.vpce.{suffix}",
        &id[id.len().saturating_sub(8)..],
        service,
        region
    ))
}

/// Only endpoint fields are projected; persisted AWS resource configuration is untouched.
pub fn present(service: &str, ctx: &Context, mut value: Value) -> Value {
    if service == "sqs" {
        let suffix = if ctx.partition() == "aws-cn" {
            "amazonaws.com.cn"
        } else {
            "amazonaws.com"
        };
        let project = |value: &mut Value| {
            if let Some(url) = value.as_str().and_then(|v| url::Url::parse(v).ok()) {
                *value = json!(format!("https://sqs.{}.{suffix}{}", ctx.region, url.path()));
            }
        };
        if let Some(url) = value.get_mut("QueueUrl") {
            project(url);
        }
        for url in value
            .get_mut("QueueUrls")
            .and_then(Value::as_array_mut)
            .into_iter()
            .flatten()
        {
            project(url);
        }
    } else if service == "elbv2" {
        for lb in value
            .get_mut("LoadBalancers")
            .and_then(Value::as_array_mut)
            .into_iter()
            .flatten()
        {
            if let Some(name) = load_balancer_name(lb) {
                lb["DNSName"] = json!(name);
            }
        }
    } else if service == "ec2" {
        fn project(value: &mut Value) {
            if value["vpcEndpointType"] == "Interface" {
                if let Some(name) = interface_name(value) {
                    for entry in value["dnsEntrySet"].as_array_mut().into_iter().flatten() {
                        entry["dnsName"] = json!(name);
                    }
                }
            } else {
                match value {
                    Value::Object(values) => {
                        for value in values.values_mut() {
                            project(value);
                        }
                    }
                    Value::Array(values) => {
                        for value in values {
                            project(value);
                        }
                    }
                    _ => {}
                }
            }
        }
        project(&mut value);
    }
    value
}

pub(super) fn interfaces(
    db: &Connection,
    account: &str,
    region: &str,
) -> Result<Vec<(Value, Value)>, Error> {
    if !db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='ec2_resources')",
        [],
        |r| r.get::<_, bool>(0),
    )? {
        return Ok(vec![]);
    }
    let mut query = db.prepare("SELECT document,attributes FROM ec2_resources WHERE account=?1 AND region=?2 AND kind='vpc-endpoint' AND json_extract(document,'$.vpcEndpointType')='Interface' AND json_extract(document,'$.state')='available'")?;
    query
        .query_map(params![account, region], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        })?
        .map(|row| {
            let (document, attributes) = row?;
            Ok((
                serde_json::from_str(&document)?,
                serde_json::from_str(&attributes)?,
            ))
        })
        .collect()
}

fn balancers(db: &Connection, account: &str, region: &str) -> Result<Vec<Value>, Error> {
    if !db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='elbv2_resources')",
        [],
        |r| r.get::<_, bool>(0),
    )? {
        return Ok(vec![]);
    }
    let mut query = db.prepare("SELECT document FROM elbv2_resources WHERE account=?1 AND region=?2 AND kind='loadbalancer'")?;
    query
        .query_map(params![account, region], |r| r.get::<_, String>(0))?
        .map(|raw| Ok(serde_json::from_str(&raw?)?))
        .collect()
}

pub(super) fn names(
    store: &Store,
    account: &str,
    region: &str,
    vpc: &str,
) -> Result<Vec<(String, String)>, Error> {
    let db = store.lock()?;
    let mut names = balancers(&db, account, region)?
        .into_iter()
        .filter(|lb| lb["VpcId"] == vpc)
        .filter_map(|lb| Some((load_balancer_name(&lb)?, lb["DNSName"].as_str()?.to_owned())))
        .collect::<Vec<_>>();
    names.extend(
        interfaces(&db, account, region)?
            .into_iter()
            .filter(|(doc, _)| doc["vpcId"] == vpc)
            .filter_map(|(doc, _)| {
                Some((
                    interface_name(&doc)?,
                    doc["dnsEntrySet"][0]["dnsName"].as_str()?.to_owned(),
                ))
            }),
    );
    Ok(names)
}

/// Let host tools reach a native task's advertised load-balancer URL without host DNS changes.
pub fn resolve(store: &Store, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let mut url =
        url::Url::parse(required(input, "Url")?).map_err(|_| invalid("Invalid endpoint URL"))?;
    if !matches!(url.scheme(), "http" | "https")
        || !url.username().is_empty()
        || url.password().is_some()
    {
        return Err(invalid("Expected an HTTP(S) endpoint URL"));
    }
    let db = store.lock()?;
    for (endpoint, attributes) in interfaces(&db, &ctx.account, &ctx.region)? {
        if interface_name(&endpoint).as_deref() == url.host_str() {
            let logical = url
                .port_or_known_default()
                .ok_or_else(|| invalid("Missing listener port"))?;
            let port = attributes["nativePorts"][logical.to_string()]
                .as_u64()
                .ok_or_else(|| {
                    Error::new("ResourceNotFoundException", "Local listener is not ready")
                })?;
            url.set_host(endpoint["dnsEntrySet"][0]["dnsName"].as_str())
                .map_err(|_| invalid("Invalid local address"))?;
            url.set_port(Some(port as u16))
                .map_err(|_| invalid("Invalid local port"))?;
            return Ok(json!({"Url":url.as_str()}));
        }
    }
    let lb = balancers(&db, &ctx.account, &ctx.region)?
        .into_iter()
        .find(|lb| load_balancer_name(lb).as_deref() == url.host_str())
        .ok_or_else(|| Error::new("ResourceNotFoundException", "Unknown local endpoint"))?;
    let binding: Option<(String,String)> = db.query_row(
        "SELECT document,internal FROM elbv2_resources WHERE account=?1 AND region=?2 AND kind='listener' AND json_extract(document,'$.LoadBalancerArn')=?3 AND json_extract(document,'$.Port')=?4",
        params![ctx.account,ctx.region,lb["LoadBalancerArn"].as_str(),url.port_or_known_default()], |r| Ok((r.get(0)?,r.get(1)?))).optional()?;
    let (raw, private) =
        binding.ok_or_else(|| Error::new("ResourceNotFoundException", "Unknown local listener"))?;
    let listener: Value = serde_json::from_str(&raw)?;
    let private: Value = serde_json::from_str(&private)?;
    let port = private["nativePort"]
        .as_u64()
        .or_else(|| listener["Port"].as_u64())
        .ok_or_else(|| invalid("Missing listener port"))?;
    url.set_host(lb["DNSName"].as_str())
        .map_err(|_| invalid("Invalid local listener address"))?;
    url.set_port(Some(port as u16))
        .map_err(|_| invalid("Invalid local listener port"))?;
    Ok(json!({"Url":url.as_str()}))
}

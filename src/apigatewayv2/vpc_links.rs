use super::*;
pub(super) mod discovery;
#[cfg(feature = "discovery")]
pub(crate) mod network;

pub(crate) fn load(db: &Connection, ctx: &Context, id: &str) -> Result<(Value, String), Error> {
    let row: Option<(String, String)> = db.query_row(
        "SELECT document,vpc FROM apigateway_vpc_links WHERE account=?1 AND region=?2 AND id=?3",
        params![ctx.account, ctx.region, id], |r| Ok((r.get(0)?, r.get(1)?)),
    ).optional()?;
    let (document, vpc) = row.ok_or_else(missing)?;
    Ok((serde_json::from_str(&document)?, vpc))
}

pub(super) fn save(db: &Connection, id: &str, value: &Value) -> Result<(), Error> {
    db.execute(
        "UPDATE apigateway_vpc_links SET document=?2 WHERE id=?1",
        params![id, value.to_string()],
    )?;
    Ok(())
}

fn catalog(db: &Connection, ctx: &Context, kind: &str, id: &str) -> Result<Value, Error> {
    let available: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='ec2_resources' AND type='table')",
        [],
        |r| r.get(0),
    )?;
    if !available {
        return Err(invalid(
            "Create VPC link subnets and security groups with the EC2 module first",
        ));
    }
    let document: Option<String> = db.query_row("SELECT document FROM ec2_resources WHERE account=?1 AND region=?2 AND kind=?3 AND id=?4",params![ctx.account,ctx.region,kind,id],|r|r.get(0)).optional()?;
    serde_json::from_str(&document.ok_or_else(|| invalid(format!("Unknown {kind} {id}")))?)
        .map_err(Into::into)
}

fn ids(input: &Value, field: &str, required: bool) -> Result<Vec<String>, Error> {
    if input.get(field).is_none() && !required {
        return Ok(vec![]);
    }
    let values = input[field]
        .as_array()
        .ok_or_else(|| invalid(format!("{field} must be a list")))?;
    if required && values.is_empty() {
        return Err(invalid(format!("{field} must not be empty")));
    }
    let mut seen = std::collections::BTreeSet::new();
    values
        .iter()
        .map(|v| {
            let id = v
                .as_str()
                .filter(|v| !v.is_empty())
                .ok_or_else(|| invalid(format!("Invalid {field}")))?;
            if !seen.insert(id) {
                return Err(invalid(format!("Duplicate {field}")));
            }
            Ok(id.to_owned())
        })
        .collect()
}

pub(super) fn dispatch(
    db: &Connection,
    ctx: &Context,
    method: &Method,
    uri: &Uri,
    path: &[String],
    input: &Value,
) -> Result<(StatusCode, Value), Error> {
    if path.len() == 2 {
        if *method == Method::GET {
            let mut stmt = db.prepare("SELECT id,document FROM apigateway_vpc_links WHERE account=?1 AND region=?2 ORDER BY id")?;
            let rows = stmt
                .query_map(params![ctx.account, ctx.region], |r| {
                    Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
                })?
                .map(|row| {
                    let (id, doc) = row?;
                    Ok((id, serde_json::from_str(&doc)?))
                })
                .collect::<Result<Vec<_>, Error>>()?;
            return Ok((StatusCode::OK, control::page(ctx, uri, rows)?));
        }
        if *method != Method::POST {
            return Err(Error::unsupported(method.as_str()));
        }
        let input = creation(input)?;
        let subnets = ids(&input, "subnetIds", true)?;
        let mut groups = ids(&input, "securityGroupIds", false)?;
        let mut vpc = None;
        for id in &subnets {
            let subnet = catalog(db, ctx, "subnet", id)?;
            let selected = required(&subnet, "vpcId")?;
            if subnet["state"] != "available" || vpc.as_deref().is_some_and(|v| v != selected) {
                return Err(invalid("VPC link subnets must be available and in one VPC"));
            }
            vpc = Some(selected.to_owned());
        }
        let vpc = vpc.expect("nonempty subnets");
        if groups.is_empty() {
            let group: Option<String> = db.query_row("SELECT id FROM ec2_resources WHERE account=?1 AND region=?2 AND kind='security-group' AND json_extract(document,'$.vpcId')=?3 AND json_extract(document,'$.groupName')='default'",params![ctx.account,ctx.region,vpc],|r|r.get(0)).optional()?;
            groups.push(group.ok_or_else(|| invalid("VPC has no default security group"))?);
        }
        for id in &groups {
            if catalog(db, ctx, "security-group", id)?["vpcId"] != vpc {
                return Err(invalid("VPC link security groups must belong to its VPC"));
            }
        }
        let value = create(
            db,
            ctx,
            &super::id(),
            &input,
            &json!({"vpcId":vpc,"subnetIds":subnets,"securityGroupIds":groups}),
        )?;
        return Ok((StatusCode::CREATED, value));
    }
    if path.len() != 3 {
        return Err(missing());
    }
    let id = &path[2];
    let (mut value, _) = load(db, ctx, id)?;
    match method.as_str() {
        "GET" => Ok((StatusCode::OK, value)),
        "PATCH" => {
            if input
                .as_object()
                .expect("object")
                .keys()
                .any(|k| k != "name")
            {
                return Err(invalid("Only the VPC link name can be updated"));
            }
            if input.get("name").is_some() {
                let name = required(input, "name")?;
                if name.len() > 128 {
                    return Err(invalid("VPC link name exceeds 128 characters"));
                }
                value["name"] = json!(name);
            }
            save(db, id, &value)?;
            Ok((StatusCode::OK, value))
        }
        "DELETE" => {
            let used: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM apigateway_resources r JOIN apigateway_apis a ON a.id=r.api WHERE a.account=?1 AND a.region=?2 AND ((r.kind='integrations' AND json_extract(r.document,'$.connectionId')=?3) OR (r.kind='deployments' AND EXISTS(SELECT 1 FROM apigateway_resources s WHERE s.api=r.api AND s.kind='stages' AND json_extract(s.document,'$.deploymentId')=r.id) AND EXISTS(SELECT 1 FROM json_each(r.snapshot,'$.integrations') WHERE json_extract(value,'$.connectionId')=?3))))",params![ctx.account,ctx.region,id],|r|r.get(0))?;
            if used || crate::gateway::rest_link_in_use(db, ctx, id)? {
                return Err(conflict(
                    "VPC link is used by an integration or deployed stage",
                ));
            }
            db.execute("DELETE FROM apigateway_vpc_links WHERE id=?1", [id])?;
            Ok((StatusCode::ACCEPTED, json!({})))
        }
        _ => Err(Error::unsupported(method.as_str())),
    }
}

pub(super) fn creation(input: &Value) -> Result<Value, Error> {
    for field in input
        .as_object()
        .ok_or_else(|| invalid("Expected a JSON object"))?
        .keys()
    {
        if !["name", "subnetIds", "securityGroupIds", "tags"].contains(&field.as_str()) {
            return Err(invalid(format!("Unknown VPC link field {field}")));
        }
    }
    let name = required(input, "name")?;
    if name.len() > 128 {
        return Err(invalid("VPC link name exceeds 128 characters"));
    }
    let subnets = ids(input, "subnetIds", true)?;
    let groups = ids(input, "securityGroupIds", false)?;
    let tags = input.get("tags").cloned().unwrap_or(json!({}));
    validation::tags(&tags)?;
    Ok(json!({"name":name,"subnetIds":subnets,"securityGroupIds":groups,"tags":tags}))
}

pub(super) fn create(
    db: &Connection,
    ctx: &Context,
    id: &str,
    input: &Value,
    network: &Value,
) -> Result<Value, Error> {
    let vpc = required(network, "vpcId")?;
    let value = json!({"vpcLinkId":id,"name":input["name"],"subnetIds":network["subnetIds"],"securityGroupIds":network["securityGroupIds"],"tags":input["tags"],"createdDate":now(),"vpcLinkStatus":"AVAILABLE","vpcLinkStatusMessage":"Available locally","vpcLinkVersion":"V2"});
    db.execute(
        "INSERT INTO apigateway_vpc_links(id,account,region,vpc,document) VALUES(?1,?2,?3,?4,?5)",
        params![id, ctx.account, ctx.region, vpc, value.to_string()],
    )?;
    Ok(value)
}

pub(super) fn cloud_map(integration: &Value) -> bool {
    integration["integrationUri"]
        .as_str()
        .is_some_and(|uri| uri.split(':').nth(2) == Some("servicediscovery"))
}
pub(super) fn validate(
    db: &Connection,
    ctx: &Context,
    integration: &Value,
    _zones: &[Value],
) -> Result<(), Error> {
    if cloud_map(integration) {
        return discovery::discover(db, ctx, integration, _zones).map(|_| ());
    }
    listener(db, ctx, integration, _zones).map(|_| ())
}
pub(super) async fn target(
    store: &Store,
    #[cfg(feature = "ecs")] _tasks: &std::sync::Arc<crate::ecs::Tasks>,
    ctx: &Context,
    integration: &Value,
    #[cfg(feature = "discovery")] _services: Option<&crate::discovery::Discovery>,
) -> Result<(String, Option<String>), Error> {
    if cloud_map(integration) {
        return discovery::target(
            store,
            #[cfg(feature = "ecs")]
            _tasks,
            ctx,
            integration,
            #[cfg(feature = "discovery")]
            _services,
        )
        .await
        .map(|target| (target, None));
    }
    #[cfg(feature = "discovery")]
    let checks =
        super::discovered::zones(store, ctx, std::slice::from_ref(integration), _services).await?;
    #[cfg(not(feature = "discovery"))]
    let checks = vec![];
    listener(&*store.lock()?, ctx, integration, &checks)
}

pub(super) fn remote_listener(db: &Connection, arn: &str) -> Result<bool, Error> {
    let remote: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM apigateway_remote_listeners WHERE arn=?1)",
        [arn],
        |r| r.get(0),
    )?;
    let local: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='elbv2_resources')",
        [],
        |r| r.get(0),
    )?;
    Ok(remote || !local)
}

pub(super) fn listener_arn<'a>(ctx: &Context, integration: &'a Value) -> Result<&'a str, Error> {
    let uri = required(integration, "integrationUri")?;
    let prefix = format!(
        "arn:{}:elasticloadbalancing:{}:{}:listener/",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    if !uri
        .strip_prefix(&prefix)
        .is_some_and(|suffix| suffix.starts_with("app/") || suffix.starts_with("net/"))
    {
        return Err(invalid(
            "Private integration requires an ALB or NLB listener in this account and region",
        ));
    }
    Ok(uri)
}

// Resolve through the scoped catalog, never through caller-supplied hostnames.
fn listener(
    db: &Connection,
    ctx: &Context,
    integration: &Value,
    checks: &[Value],
) -> Result<(String, Option<String>), Error> {
    let (link, vpc) = load(db, ctx, required(integration, "connectionId")?)?;
    if link["vpcLinkStatus"] != "AVAILABLE" {
        return Err(invalid("VPC link is unavailable"));
    }
    let uri = listener_arn(ctx, integration)?;
    let remote = remote_listener(db, uri)?;
    let data = if remote {
        checks
            .iter()
            .find(|v| v["ListenerArn"] == uri)
            .cloned()
            .ok_or_else(|| {
                conflict("Private listener requires current discovery; retry the request")
            })?
    } else {
        #[cfg(not(feature = "elbv2"))]
        {
            return Err(Error::unsupported(
                "Restore ELBv2 to use its saved local listener catalog",
            ));
        }
        #[cfg(feature = "elbv2")]
        {
            let (listener, private) = crate::elbv2_catalog::load(db, ctx, "listener", uri)
                .map_err(|_| invalid("Private integration listener does not exist"))?;
            let (balancer, _) = crate::elbv2_catalog::load(
                db,
                ctx,
                "loadbalancer",
                required(&listener, "LoadBalancerArn")?,
            )?;
            json!({"VpcId":balancer["VpcId"],"Address":balancer["DNSName"],"Protocol":listener["Protocol"],"Port":listener["Port"],"CertificateAuthority":checks.iter().find(|v| v["ListenerArn"]==uri).map(|v|v["CertificateAuthority"].clone()).unwrap_or(private["certificateAuthority"].clone())})
        }
    };
    if data["VpcId"] != vpc {
        return Err(invalid("Listener and VPC link must belong to the same VPC"));
    }
    if !matches!(
        data["Protocol"].as_str(),
        Some("HTTP" | "HTTPS" | "TCP" | "TLS")
    ) {
        return Err(Error::unsupported(
            "Private integrations require an HTTP/HTTPS ALB or TCP/TLS NLB listener",
        ));
    }
    let address = required(&data, "Address")?
        .parse::<std::net::IpAddr>()
        .ok()
        .filter(|v| v.is_loopback())
        .ok_or_else(|| Error::internal("Invalid private listener address"))?;
    let port = data["Port"]
        .as_u64()
        .filter(|v| *v > 0 && *v <= 65535)
        .ok_or_else(|| Error::internal("Invalid listener port"))? as u16;
    let root = data
        .get("CertificateAuthority")
        .filter(|v| !v.is_null())
        .map(|v| {
            v.as_str()
                .map(str::to_owned)
                .ok_or_else(|| Error::internal("Invalid listener certificate authority"))
        })
        .transpose()?;
    if remote {
        db.execute(
            "INSERT OR IGNORE INTO apigateway_remote_listeners(arn) VALUES(?1)",
            [uri],
        )?;
    }
    let scheme = if integration["tlsConfig"]["serverNameToVerify"]
        .as_str()
        .is_some_and(|v| !v.is_empty())
    {
        "https"
    } else {
        "http"
    };
    Ok((
        format!("{scheme}://{}", std::net::SocketAddr::new(address, port)),
        root,
    ))
}

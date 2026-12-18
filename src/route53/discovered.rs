use super::*;
use crate::discovery::Discovery;

/// Resolve private-zone VPC references without sharing the EC2 database.
pub async fn handle(
    store: &Store,
    ctx: &Context,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    body: Bytes,
    services: Option<&Discovery>,
) -> Response {
    // A compiled-in EC2 catalog remains authoritative. Existing persisted EC2
    // records also remain usable after removing that module.
    let Some(services) = services.filter(|_| !cfg!(all(feature = "ec2", feature = "elbv2"))) else {
        return super::handle(store, ctx, method, uri, headers, body);
    };
    let result = async {
        let mut ctx = ctx.clone();
        ctx.resolve_credentials_discovered(store, Some(services), headers, uri)
            .await?;
        let input = decode(&body)?;
        #[cfg(not(feature = "elbv2"))]
        if input["ChangeBatch"]["Changes"].as_array().is_some_and(|changes| changes.iter().any(|c|
            c["Action"] != "DELETE" && c["ResourceRecordSet"]["AliasTarget"]["HostedZoneId"] == crate::elbv2_catalog::HOSTED_ZONE
        )) {
            // Route 53 permits dangling aliases. A temporary owner outage must not reject the change.
            let _ = refresh_elb(store, &ctx, services).await;
        }
        let decoded = control::path_parts(uri.path())?;
        let parts = decoded.iter().map(|s| id(s)).collect::<Vec<_>>();
        let reference = if method == Method::POST {
            match parts.as_slice() {
                ["hostedzone"] => input.get("VPC"),
                ["hostedzone", zone, "associatevpc"] => {
                    let (zone, _, _) = control::association_zone(&*store.lock()?, zone)?;
                    if zone["Config"]["PrivateZone"] == true {
                        Some(&input["VPC"])
                    } else {
                        None
                    }
                }
                _ => None,
            }
        } else {
            None
        };
        let validated = if let Some(reference) = reference {
            let reference = validate_vpc(store, &ctx, reference, Some(services)).await?;
            Some(reference)
        } else {
            None
        };
        let query = url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
            .map(|(k, v)| (k.into_owned(), json!(v)))
            .collect::<serde_json::Map<_, _>>();
        let query = Value::Object(query);
        let dispatch = |network: Option<&Value>| {
            let mut db = store.lock()?;
            let tx = db.transaction()?;
            let result = control::dispatch(&tx, &ctx, method, uri.path(), &query, &input, network)?;
            tx.commit()?;
            Ok::<_, Error>(result)
        };
        // Resolve idempotent replays and persisted local VPCs without a dependency call.
        // Retry in a fresh transaction so concurrent creates still use the caller reference.
        match dispatch(validated.as_ref()) {
            Err(error)
                if error.code == "InvalidVPCId"
                    && method == Method::POST
                    && parts == ["healthchecksource"] =>
            {
                let network = services
                    .json(
                        &ctx,
                        "ec2",
                        "AwsEmulatedEc2.ValidateHealthCheckSource",
                        &input["HealthCheckSourceConfig"],
                    )
                    .await?;
                dispatch(Some(&network))
            }
            result => result,
        }
    }
    .await;
    respond(result)
}

pub(crate) async fn validate_vpc(
    store: &Store,
    ctx: &Context,
    input: &Value,
    services: Option<&Discovery>,
) -> Result<Value, Error> {
    let reference = control::vpc_reference(input)?;
    let local = control::local_vpc(&*store.lock()?, ctx, &reference)?;
    if !local {
        if cfg!(feature = "ec2") {
            return Err(Error::new(
                "InvalidVPCId",
                "The VPC does not exist in this account and region",
            ));
        }
        let services = services
            .ok_or_else(|| Error::new("ServiceDisabled", "No EC2 service discovery configured"))?;
        let mut lookup = ctx.clone();
        lookup.region = required(&reference, "VPCRegion")?.to_owned();
        let vpc = required(&reference, "VPCId")?;
        let missing = || {
            Error::new(
                "InvalidVPCId",
                "The VPC does not exist in this account and region",
            )
        };
        // This is a point-in-time existence check, like the local path.
        // Reads, DNS answers and deleting associations need no EC2 call.
        let response = services
            .query(
                &lookup,
                "ec2",
                &[
                    ("Action", "DescribeVpcs"),
                    ("Version", "2016-11-15"),
                    ("VpcId.1", vpc),
                ],
            )
            .await
            .map_err(|error| {
                if matches!(
                    error.code.as_str(),
                    "InvalidVpcID.NotFound" | "InvalidVpcID.Malformed"
                ) {
                    missing()
                } else {
                    error
                }
            })?;
        let document = roxmltree::Document::parse(&response)
            .map_err(|error| Error::internal(format!("Invalid EC2 VPC response: {error}")))?;
        let found = document
            .descendants()
            .filter(|node| node.has_tag_name("vpcSet"))
            .flat_map(|node| node.children().filter(|node| node.has_tag_name("item")))
            .any(|node| {
                node.children()
                    .any(|field| field.has_tag_name("vpcId") && field.text() == Some(vpc))
            });
        if !found {
            return Err(missing());
        }
    }
    Ok(reference)
}

/// Keep the DNS request path synchronous. Only the ELB owner reads its catalog.
#[cfg(not(feature = "elbv2"))]
pub(crate) async fn refresh_elb(store: &Store, ctx: &Context, services: &Discovery) -> Result<(), Error> {
    let result = services.json(ctx, "elasticloadbalancing", "AwsEmulatedElbv2.ListAliasTargets", &json!({})).await?;
    let targets = result["Targets"].as_array().ok_or_else(|| invalid("Invalid load balancer catalog"))?;
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    tx.execute("DELETE FROM route53_elb_aliases WHERE account=?1 OR expires<=unixepoch()", [&ctx.account])?;
    {
        let mut insert = tx.prepare_cached(
            "INSERT INTO route53_elb_aliases(account,name,zone,address,ip_address_type,healthy,expires) VALUES(?1,?2,?3,?4,?5,?6,unixepoch()+60)
             ON CONFLICT(account,name) DO UPDATE SET address='',healthy=0",
        )?;
        for target in targets {
            let address = required(target, "DNSName")?;
            let zone = required(target, "CanonicalHostedZoneId")?;
            for name in [address, required(target, "AdvertisedName")?] {
                insert.execute(params![ctx.account, dns_name(name)?, zone, address, text(target, "IpAddressType"), target["Healthy"] != false])?;
            }
        }
    }
    tx.commit()?;
    Ok(())
}

#[cfg(not(feature = "elbv2"))]
pub async fn refresh_aliases(store: &Store, services: &Discovery) -> Result<(), Error> {
    let accounts = {
        let db = store.lock()?;
        let mut stmt = db.prepare_cached(
            "SELECT DISTINCT z.account FROM route53_zones z JOIN (
                SELECT zone FROM route53_records WHERE json_type(document,'$.AliasTarget')='object'
                    AND json_extract(document,'$.AliasTarget.HostedZoneId')=?1
                UNION SELECT zone FROM route53_service_records WHERE instr(document,'AliasTarget')>0
             ) a ON a.zone=z.id",
        )?;
        stmt.query_map([crate::elbv2_catalog::HOSTED_ZONE], |r| r.get::<_, String>(0))?
            .collect::<Result<Vec<_>, _>>()?
    };
    for account in accounts {
        let ctx = Context { account, region: "us-east-1".into(), endpoint: String::new(), identity: None, access_key: String::new() };
        refresh_elb(store, &ctx, services).await?;
    }
    Ok(())
}

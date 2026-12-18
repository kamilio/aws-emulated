//! Network ownership and guest resolution through an independent EC2 process.
use super::*;

fn remote(db: &Connection, private: &Value) -> Result<bool, Error> {
    let local: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='ec2_resources')",
        [],
        |r| r.get(0),
    )?;
    Ok(private["network"].is_string() || !local)
}

pub(super) async fn prepare(
    app: &Arc<App>,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if action == "RegisterTargets" {
        let (group, private) = load(
            &*app.store.lock()?,
            ctx,
            "targetgroup",
            required(input, "TargetGroupArn")?,
        )?;
        if group["TargetType"] != "instance" || !private["network"].is_string() {
            return Ok(Value::Null);
        }
        let owner = required(&group, "TargetGroupArn")?;
        let token = required(&private, "network")?;
        let ids = list(input, "Targets")
            .iter()
            .map(|v| required(v, "Id").map(str::to_owned))
            .collect::<Result<BTreeSet<_>, _>>()?;
        let services = app
            .services
            .as_ref()
            .ok_or_else(|| Error::unsupported("Target group requires discovered EC2"))?;
        let proof = services
            .json(
                ctx,
                "ec2",
                "AwsEmulatedEc2.ValidateLoadBalancerTargets",
                &json!({"owner":owner,"token":token,"instanceIds":ids}),
            )
            .await?;
        if proof["owner"] != owner || proof["token"] != token || !proof["Instances"].is_array() {
            return Err(Error::internal("Invalid discovered target validation"));
        }
        return Ok(json!({"targets":proof}));
    }
    if !matches!(
        action,
        "CreateLoadBalancer"
            | "CreateTargetGroup"
            | "SetSubnets"
            | "SetSecurityGroups"
            | "SetIpAddressType"
    ) {
        return Ok(Value::Null);
    }
    if input.get("SubnetMappings").is_some() {
        return Err(Error::unsupported("Subnet mappings"));
    }
    let (kind, mut request) = {
        let db = app.store.lock()?;
        if matches!(action, "CreateLoadBalancer" | "CreateTargetGroup") {
            let name = super::control::name(input)?;
            let kind = if action == "CreateLoadBalancer" {
                "loadbalancer"
            } else {
                "targetgroup"
            };
            if kind == "targetgroup" && input["TargetType"] == "lambda" {
                return Ok(Value::Null);
            }
            let field = if kind == "loadbalancer" {
                "LoadBalancerName"
            } else {
                "TargetGroupName"
            };
            let existing = resources(&db, ctx, kind)?
                .into_iter()
                .find(|(v, _)| v[field] == name);
            let private = existing.as_ref().map(|(_, p)| p).unwrap_or(&Value::Null);
            if !remote(&db, private)? {
                return Ok(Value::Null);
            }
            let id = uuid::Uuid::new_v4().simple().to_string();
            let (owner, mut request) = if kind == "loadbalancer" {
                let lb_type = input["Type"].as_str().unwrap_or("application");
                let prefix = if lb_type == "network" { "net" } else { "app" };
                (
                    arn(ctx, &format!("loadbalancer/{prefix}/{name}/{}", &id[..16])),
                    json!({"type":lb_type,"subnetIds":strings(input,"Subnets"),"securityGroupIds":input["SecurityGroups"]}),
                )
            } else {
                (
                    arn(ctx, &format!("targetgroup/{name}/{}", &id[..16])),
                    json!({"type":"targetgroup","vpcId":required(input,"VpcId")?}),
                )
            };
            request["owner"] = existing
                .as_ref()
                .map(|(v, _)| v[key(kind)].clone())
                .unwrap_or(json!(owner));
            (kind, request)
        } else {
            let (lb, private) = load(
                &db,
                ctx,
                "loadbalancer",
                required(input, "LoadBalancerArn")?,
            )?;
            if !remote(&db, &private)? {
                return Ok(Value::Null);
            }
            let subnets = if input.get("Subnets").is_some() && !strings(input, "Subnets").is_empty()
            {
                json!(strings(input, "Subnets"))
            } else {
                json!(
                    list(&lb, "AvailabilityZones")
                        .iter()
                        .map(|v| v["SubnetId"].clone())
                        .collect::<Vec<_>>()
                )
            };
            let groups = input.get("SecurityGroups").unwrap_or(&lb["SecurityGroups"]);
            (
                "loadbalancer",
                json!({"owner":lb["LoadBalancerArn"],"type":lb["Type"],"subnetIds":subnets,"securityGroupIds":groups}),
            )
        }
    };
    let services = app
        .services
        .as_ref()
        .ok_or_else(|| Error::unsupported("Load balancer networking requires discovered EC2"))?;
    let token = uuid::Uuid::new_v4().simple().to_string();
    request["token"] = json!(token);
    let owner = required(&request, "owner")?;
    // Persist cleanup before acquisition, including for failed writes and cancelled callers.
    app.store.lock()?.execute(
        "INSERT INTO elbv2_networks(token,account,region,owner) VALUES(?1,?2,?3,?4)",
        params![token, ctx.account, ctx.region, owner],
    )?;
    let network = services
        .json(
            ctx,
            "ec2",
            "AwsEmulatedEc2.AcquireLoadBalancerNetwork",
            &request,
        )
        .await?;
    if network["owner"] != owner
        || network["token"] != token
        || !network["VpcId"].is_string()
        || kind == "loadbalancer"
            && (!network["AvailabilityZones"].is_array()
                || !network["SecurityGroups"].is_array()
                || !network["Ipv6Enabled"].is_boolean())
    {
        return Err(Error::internal("Invalid discovered load balancer network"));
    }
    Ok(json!({"network":network}))
}

pub(super) async fn cleanup(app: &Arc<App>) -> Result<(), Error> {
    let Some(services) = app.services.as_ref() else {
        return Ok(());
    };
    let _operation = app.load_balancers.network_operations.lock().await;
    let jobs = {
        let db = app.store.lock()?;
        let mut stmt=db.prepare("SELECT token,account,region,owner FROM elbv2_networks n WHERE NOT EXISTS(SELECT 1 FROM elbv2_resources r WHERE r.account=n.account AND r.region=n.region AND r.arn=n.owner AND json_extract(r.internal,'$.network')=n.token)")?;
        stmt.query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    for (token, account, region, owner) in jobs {
        let ctx = Context {
            account,
            region,
            endpoint: app.endpoint.clone(),
            access_key: String::new(),
            identity: None,
        };
        let result = async {
            services
                .json(
                    &ctx,
                    "ec2",
                    "AwsEmulatedEc2.ReleaseLoadBalancerNetwork",
                    &json!({"owner":owner,"token":token}),
                )
                .await?;
            app.store
                .lock()?
                .execute("DELETE FROM elbv2_networks WHERE token=?1", [&token])?;
            Ok::<_, Error>(())
        }
        .await;
        if let Err(error) = result {
            tracing::warn!(%owner,%error,"Load balancer network cleanup will retry");
        }
    }
    super::certificate_catalog::cleanup(app).await?;
    Ok(())
}

pub(crate) async fn reconcile(app: std::sync::Weak<App>) {
    let mut interval = tokio::time::interval(std::time::Duration::from_secs(1));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        interval.tick().await;
        let Some(app) = app.upgrade() else {
            return;
        };
        if let Err(error) = cleanup(&app).await {
            tracing::warn!(%error,"Load balancer network cleanup will retry");
        }
    }
}

pub(super) async fn address(
    app: &Arc<App>,
    ctx: &Context,
    group: &Value,
    target: &Value,
    port: u16,
) -> Result<Option<String>, Error> {
    let owner = required(group, "TargetGroupArn")?;
    let (_, private) = load(&*app.store.lock()?, ctx, "targetgroup", owner)?;
    let Some(token) = private["network"].as_str() else {
        return Ok(None);
    };
    let services = app
        .services
        .as_ref()
        .ok_or_else(|| Error::unsupported("Target group requires discovered EC2"))?;
    let response=services.json(ctx,"ec2","AwsEmulatedEc2.ResolveLoadBalancerTarget",&json!({"owner":owner,"token":token,"type":group["TargetType"],"id":required(target,"Id")?,"port":port})).await?;
    if response["owner"] != owner || response["token"] != token {
        return Err(Error::internal("Invalid discovered target owner"));
    }
    let address = required(&response, "address")?
        .parse::<std::net::IpAddr>()
        .map_err(|_| Error::internal("Invalid discovered target address"))?;
    if address.is_ipv6() && !address.is_loopback() {
        return Err(Error::internal("IPv6 target address must be local"));
    }
    let (_, current) = load(&*app.store.lock()?, ctx, "targetgroup", owner)?;
    if current["network"] != token {
        return Err(invalid("Target group network changed"));
    }
    Ok(Some(address.to_string()))
}

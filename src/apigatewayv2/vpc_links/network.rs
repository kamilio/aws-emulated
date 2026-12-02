//! Durable EC2 ownership for links whose network catalog runs independently.
use super::*;
use crate::discovery::Discovery;
use std::net::IpAddr;

pub(in crate::apigatewayv2) async fn create_remote(
    store: &Store,
    ctx: &Context,
    input: &Value,
    services: Option<&Discovery>,
) -> Result<Option<Value>, Error> {
    let local: bool = store.lock()?.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='ec2_resources')",
        [],
        |r| r.get(0),
    )?;
    if local {
        return Ok(None);
    }
    let input = creation(input)?;
    let services =
        services.ok_or_else(|| Error::unsupported("VPC link creation requires discovered EC2"))?;
    let _guard = store.gateway_networks.lock().await;
    let id = super::super::id();
    let owner = format!(
        "arn:{}:apigateway:{}:{}:/vpclinks/{id}",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    // Keep cleanup intent even if acquisition times out or its caller is cancelled.
    store.lock()?.execute(
        "INSERT INTO apigateway_networks(id,account,region,owner) VALUES(?1,?2,?3,?4)",
        params![id, ctx.account, ctx.region, owner],
    )?;
    let result = async {
        let network = services.json(ctx, "ec2", "AwsEmulatedEc2.AcquireGatewayNetwork", &json!({"owner":owner,"subnetIds":input["subnetIds"],"securityGroupIds":input["securityGroupIds"]})).await?;
        if network["owner"] != owner || network["subnetIds"] != input["subnetIds"]
            || !network["securityGroupIds"].as_array().is_some_and(|v| !v.is_empty() && v.iter().all(Value::is_string))
            || (!input["securityGroupIds"].as_array().expect("validated").is_empty() && network["securityGroupIds"] != input["securityGroupIds"]) {
            return Err(Error::internal("Invalid discovered VPC link network"));
        }
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        let value = super::create(&tx, ctx, &id, &input, &network)?;
        tx.commit()?;
        Ok(value)
    }.await;
    if result.is_err()
        && let Err(error) = release(store, ctx, &id, &owner, services).await
    {
        tracing::warn!(%owner,%error,"Failed VPC link creation retains network cleanup intent");
    }
    result.map(Some)
}

async fn release(
    store: &Store,
    ctx: &Context,
    id: &str,
    owner: &str,
    services: &Discovery,
) -> Result<(), Error> {
    services
        .json(
            ctx,
            "ec2",
            "AwsEmulatedEc2.ReleaseGatewayNetwork",
            &json!({"owner":owner}),
        )
        .await?;
    store.lock()?.execute(
        "DELETE FROM apigateway_networks WHERE id=?1 AND owner=?2",
        params![id, owner],
    )?;
    Ok(())
}

/// Release failed creations and deleted links, preserving work during outages.
pub async fn cleanup(store: &Store, services: Option<&Discovery>) -> Result<(), Error> {
    let Some(services) = services else {
        return Ok(());
    };
    let _guard = store.gateway_networks.lock().await;
    let jobs = {
        let db = store.lock()?;
        let mut query = db.prepare("SELECT id,account,region,owner FROM apigateway_networks n WHERE NOT EXISTS(SELECT 1 FROM apigateway_vpc_links l WHERE l.id=n.id)")?;
        query
            .query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?
    };
    for (id, account, region, owner) in jobs {
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            access_key: String::new(),
            identity: None,
        };
        if let Err(error) = release(store, &ctx, &id, &owner, services).await {
            tracing::warn!(%owner,%error,"VPC link network cleanup will retry");
        }
    }
    Ok(())
}

pub(super) async fn forward(
    store: &Store,
    ctx: &Context,
    integration: &Value,
    address: IpAddr,
    port: u16,
    services: Option<&Discovery>,
) -> Result<Option<IpAddr>, Error> {
    let owner: Option<String> = store
        .lock()?
        .query_row(
            "SELECT owner FROM apigateway_networks WHERE account=?1 AND region=?2 AND id=?3",
            params![
                ctx.account,
                ctx.region,
                required(integration, "connectionId")?
            ],
            |r| r.get(0),
        )
        .optional()?;
    let Some(owner) = owner else {
        return Ok(None);
    };
    let services =
        services.ok_or_else(|| Error::unsupported("VPC link requires discovered EC2"))?;
    let response = services
        .json(
            ctx,
            "ec2",
            "AwsEmulatedEc2.ResolveGatewayTarget",
            &json!({"owner":owner,"address":address.to_string(),"port":port}),
        )
        .await?;
    if response["owner"] != owner {
        return Err(Error::internal("Invalid discovered gateway target owner"));
    }
    let address = required(&response, "address")?
        .parse()
        .map_err(|_| Error::internal("Invalid discovered gateway target address"))?;
    Ok(Some(address))
}

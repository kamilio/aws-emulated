//! Persist remote ownership before asking EC2 to reserve any subnet addresses.
use super::*;

pub(super) async fn prepare(
    app: &App,
    ctx: &Context,
    arn: &str,
    input: &mut Value,
) -> Result<(), Error> {
    // An explicitly combined MSK/EC2 build keeps its existing local catalog.
    // Discovery can still be configured solely for independent log delivery.
    if cfg!(feature = "ec2") {
        return Ok(());
    }
    let Some(services) = &app.services else {
        return Ok(());
    };
    let configs = if let Some(serverless) = input.get("serverless") {
        if serverless["clientAuthentication"]["sasl"]["iam"]["enabled"] != true {
            return Err(bad("MSK Serverless requires SASL/IAM authentication"));
        }
        let mut configs = serverless["vpcConfigs"]
            .as_array()
            .ok_or_else(|| bad("vpcConfigs is required"))?
            .clone();
        for config in &mut configs {
            if !config.is_object() {
                return Err(bad("Each VPC configuration must be an object"));
            }
            if config.get("securityGroupIds").is_none() {
                config["securityGroupIds"] = json!([]);
            }
        }
        json!(configs)
    } else {
        let subnets = input["brokerNodeGroupInfo"]["clientSubnets"]
            .as_array()
            .filter(|v| !v.is_empty())
            .ok_or_else(|| bad("clientSubnets is required"))?;
        let count = input["numberOfBrokerNodes"]
            .as_u64()
            .ok_or_else(|| bad("numberOfBrokerNodes is required"))?;
        if !count.is_multiple_of(subnets.len() as u64) {
            return Err(bad("Broker count must be a multiple of the subnet count"));
        }
        json!([{"subnetIds":subnets,"securityGroupIds":input["brokerNodeGroupInfo"].get("securityGroups").cloned().unwrap_or(json!([]))}])
    };
    app.store.lock()?.execute(
        "INSERT INTO msk_networks(arn,account,region) VALUES(?1,?2,?3)",
        params![arn, ctx.account, ctx.region],
    )?;
    let result = services
        .json(
            ctx,
            "ec2",
            "AwsEmulatedEc2.AcquireMskNetwork",
            &json!({"owner":arn,"configs":configs}),
        )
        .await?;
    input["vpcId"] = result["interfaces"][0]["vpcId"].clone();
    if input.get("serverless").is_some() {
        input["serverless"]["vpcConfigs"] = result["configs"].clone();
    } else {
        input["brokerNodeGroupInfo"]["securityGroups"] =
            result["configs"][0]["securityGroupIds"].clone();
    }
    Ok(())
}

pub(super) async fn release(app: &App, arn: &str) -> Result<(), Error> {
    let scope: Option<(String, String)> = app
        .store
        .lock()?
        .query_row(
            "SELECT account,region FROM msk_networks WHERE arn=?1",
            [arn],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    let Some((account, region)) = scope else {
        return Ok(());
    };
    let services = app.services.as_ref().ok_or_else(|| {
        Error::new(
            "ServiceDisabled",
            "Restore service discovery to release MSK network interfaces",
        )
    })?;
    let ctx = Context {
        account,
        region,
        endpoint: app.endpoint.clone(),
        identity: None,
        access_key: String::new(),
    };
    services
        .json(
            &ctx,
            "ec2",
            "AwsEmulatedEc2.ReleaseMskNetwork",
            &json!({"owner":arn}),
        )
        .await?;
    app.store
        .lock()?
        .execute("DELETE FROM msk_networks WHERE arn=?1", [arn])?;
    Ok(())
}

pub(super) async fn cleanup(app: &App) -> Result<(), Error> {
    // Creation holds this lock until its cluster row is durable. Orphan records
    // therefore mean interrupted/failed creation, never a live acquisition.
    let _guard = app.brokers.scram_changes.lock().await;
    let arns = {
        let db = app.store.lock()?;
        let mut query = db.prepare("SELECT arn FROM msk_networks n WHERE NOT EXISTS(SELECT 1 FROM msk_clusters c WHERE c.arn=n.arn)")?;
        query
            .query_map([], |row| row.get::<_, String>(0))?
            .collect::<Result<Vec<_>, _>>()?
    };
    for arn in arns {
        if let Err(error) = release(app, &arn).await {
            tracing::warn!(%arn,%error,"MSK network cleanup will retry");
        }
    }
    Ok(())
}

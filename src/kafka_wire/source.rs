//! Private loopback broker discovery for local stream consumers.
use crate::{Context, Error, Store};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::Value;

pub fn handle(store: &Store, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let arn = input["ClusterARN"]
        .as_str()
        .ok_or_else(|| Error::new("InvalidArgumentException", "ClusterARN is required"))?;
    let creating = input["Creating"]
        .as_bool()
        .ok_or_else(|| Error::new("InvalidArgumentException", "Creating is required"))?;
    let ports = ports(&*store.lock()?, ctx, arn, creating)?;
    Ok(serde_json::json!({"ClusterARN":arn,"Ports":ports}))
}

pub(crate) fn ports(
    db: &Connection,
    ctx: &Context,
    arn: &str,
    creating: bool,
) -> Result<Vec<u16>, Error> {
    let invalid = |message| Error::new("InvalidArgumentException", message);
    let row: Option<(String, String)> = db
        .query_row(
            "SELECT info,brokers FROM msk_clusters WHERE arn=?1 AND account=?2 AND region=?3",
            params![arn, ctx.account, ctx.region],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let (info, brokers) =
        row.ok_or_else(|| invalid("MSK source cluster was deleted or replaced"))?;
    let info: Value = serde_json::from_str(&info)?;
    if info["state"] != "ACTIVE" && (creating || info["state"] != "UPDATING") {
        return Err(invalid("MSK source cluster is unavailable"));
    }
    let auth = if info["clusterType"] == "SERVERLESS" {
        &info["serverless"]["clientAuthentication"]
    } else {
        &info["clientAuthentication"]
    };
    if auth["sasl"]["iam"]["enabled"] != true {
        return Err(invalid(if creating {
            "Firehose MSK sources require IAM authentication"
        } else {
            "MSK source requires an IAM listener"
        }));
    }
    let brokers: Vec<Value> = serde_json::from_str(&brokers)?;
    if brokers.is_empty() {
        return Err(invalid("MSK brokers are unavailable"));
    }
    brokers
        .iter()
        .map(|b| {
            b["backend_iam"]
                .as_u64()
                .and_then(|p| u16::try_from(p).ok())
                .filter(|p| *p != 0)
                .ok_or_else(|| invalid("MSK source requires an IAM listener"))
        })
        .collect()
}

/// Private broker metadata for an independent Lambda event-source consumer.
pub fn lambda(store: &Store, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let arn = input["ClusterARN"]
        .as_str()
        .ok_or_else(|| Error::new("InvalidParameterValueException", "ClusterARN is required"))?;
    lambda_source(&*store.lock()?, ctx, arn)
}

pub(crate) fn lambda_source(db: &Connection, ctx: &Context, arn: &str) -> Result<Value, Error> {
    let invalid = |message| Error::new("InvalidParameterValueException", message);
    let saved: Option<(String, String)> = db
        .query_row(
            "SELECT info,brokers FROM msk_clusters WHERE account=?1 AND region=?2 AND arn=?3",
            params![ctx.account, ctx.region, arn],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let (info, brokers) = saved.ok_or_else(|| {
        invalid("MSK source cluster does not exist in the function account and region")
    })?;
    let info: Value = serde_json::from_str(&info)?;
    if !matches!(info["state"].as_str(), Some("ACTIVE" | "UPDATING")) {
        return Err(invalid("MSK source cluster is not active"));
    }
    let brokers: Vec<Value> = serde_json::from_str(&brokers)?;
    if brokers.is_empty() {
        return Err(invalid("MSK cluster has no brokers"));
    }
    let vpc = info["vpcId"].as_str().map(str::to_owned);
    #[cfg(feature = "ec2")]
    let vpc = if vpc.is_none() {
        // Clusters created before poller groups only persisted their subnet IDs.
        let subnet = info["brokerNodeGroupInfo"]["clientSubnets"][0].as_str()
            .or_else(|| info["serverless"]["vpcConfigs"][0]["subnetIds"][0].as_str());
        db.query_row("SELECT json_extract(document,'$.vpcId') FROM ec2_resources
                      WHERE account=?1 AND region=?2 AND kind='subnet' AND id=?3",
                     params![ctx.account,ctx.region,subnet], |r| r.get(0)).optional()?
    } else { vpc };
    let brokers: Vec<Value> = brokers
        .into_iter()
        .map(|broker| {
            let mut value = serde_json::Map::new();
            for field in [
                "backend",
                "backend_tls",
                "backend_iam",
                "backend_scram",
                "kafka",
                "kafka_tls",
                "kafka_iam",
                "kafka_scram",
            ] {
                if let Some(port) = broker.get(field) {
                    value.insert(field.into(), port.clone());
                }
            }
            Value::Object(value)
        })
        .collect();
    Ok(
        serde_json::json!({"ClusterARN":arn,"Endpoint":ctx.endpoint,"VpcId":vpc,"Info":{"state":info["state"],"clusterType":info["clusterType"],"brokerNodeGroupInfo":{"clientSubnets":info["brokerNodeGroupInfo"]["clientSubnets"]}},"Brokers":brokers}),
    )
}

#[cfg(feature = "ec2")]
use super::Context;
use super::{Error, bad};
#[cfg(feature = "ec2")]
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
#[cfg(feature = "ec2")]
use std::collections::HashSet;

pub(super) fn create_input(input: &Value) -> Result<Value, Error> {
    let provisioned = input.get("provisioned");
    let serverless = input.get("serverless");
    if provisioned.is_some() == serverless.is_some() {
        return Err(bad("Specify exactly one of provisioned and serverless"));
    }
    let mut result = if let Some(value) = provisioned {
        if !value.is_object() || value.get("serverless").is_some() {
            return Err(bad(
                "provisioned must contain only provisioned cluster settings",
            ));
        }
        value.clone()
    } else {
        let value = serverless.expect("one cluster type");
        if !value.is_object() {
            return Err(bad("serverless must be an object"));
        }
        json!({"serverless":value})
    };
    result["clusterName"] = input["clusterName"].clone();
    if let Some(tags) = input.get("tags") {
        result["tags"] = tags.clone();
    }
    Ok(result)
}

#[cfg(feature = "ec2")]
pub(super) fn validate(
    db: &Connection,
    ctx: &Context,
    serverless: &mut Value,
) -> Result<String, Error> {
    if serverless["clientAuthentication"]["sasl"]["iam"]["enabled"] != true {
        return Err(bad("MSK Serverless requires SASL/IAM authentication"));
    }
    let configs = serverless["vpcConfigs"]
        .as_array_mut()
        .filter(|configs| !configs.is_empty() && configs.len() <= 5)
        .ok_or_else(|| bad("vpcConfigs must contain 1 to 5 VPC configurations"))?;
    let mut vpcs = HashSet::new();
    let mut source_vpc = String::new();
    for config in configs {
        let subnets = config["subnetIds"]
            .as_array()
            .filter(|subnets| !subnets.is_empty())
            .ok_or_else(|| bad("Each VPC configuration requires nonempty subnetIds"))?;
        let groups = config
            .get("securityGroupIds")
            .map(|value| {
                value
                    .as_array()
                    .filter(|groups| groups.len() <= 5)
                    .ok_or_else(|| bad("securityGroupIds must contain at most 5 IDs"))
            })
            .transpose()?;
        let vpc = super::validate_network(
            db,
            ctx,
            subnets,
            groups.map(Vec::as_slice).unwrap_or_default(),
        )?;
        if source_vpc.is_empty() {
            source_vpc = vpc.clone();
        }
        if !vpcs.insert(vpc.clone()) {
            return Err(bad("A VPC may appear only once in vpcConfigs"));
        }
        if groups.is_none_or(Vec::is_empty) {
            let group: Option<String> = db.query_row("SELECT id FROM ec2_resources WHERE account=?1 AND region=?2 AND kind='security-group' AND json_extract(document,'$.vpcId')=?3 AND json_extract(document,'$.groupName')='default'", params![ctx.account,ctx.region,vpc], |row| row.get(0)).optional()?;
            config["securityGroupIds"] =
                json!([group.ok_or_else(|| bad("The VPC has no default security group"))?]);
        }
    }
    Ok(source_vpc)
}

pub(super) fn provisioned(info: &Value) -> Result<(), Error> {
    if info["clusterType"] == "SERVERLESS" {
        return Err(bad("This operation applies to provisioned clusters only"));
    }
    Ok(())
}

pub(super) fn properties() -> Value {
    // MSK manages serverless brokers. Keep three durable local replicas and
    // require clients to create topics explicitly, without exposing broker sizing.
    json!({"auto_create_topics_enabled":false,"default_topic_replications":3,
        "log_retention_ms":604800000_i64,"retention_bytes":268435456000_i64})
}

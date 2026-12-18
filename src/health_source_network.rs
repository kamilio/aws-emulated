//! The same EC2 catalog lookup serves embedded and independent Route 53 processes.
use crate::{Context, Error};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};

pub fn validate(db: &Connection, ctx: &Context, config: &Value) -> Result<Value, Error> {
    let invalid = |message| Error::new("InvalidInput", message);
    let vpc = config["VpcId"]
        .as_str()
        .ok_or_else(|| invalid("Missing VpcId"))?;
    let missing_vpc = || Error::new("InvalidVPCId", "The VPC does not exist in this account");
    let catalog: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='ec2_resources' AND type='table')",
        [],
        |r| r.get(0),
    )?;
    if !catalog {
        return Err(missing_vpc());
    }
    let region: String = db
        .query_row(
            "SELECT region FROM ec2_resources WHERE account=?1 AND kind='vpc' AND id=?2",
            params![ctx.account, vpc],
            |r| r.get(0),
        )
        .optional()?
        .ok_or_else(missing_vpc)?;
    let subnets = config["SubnetConfigurationList"]
        .as_array()
        .ok_or_else(|| invalid("SubnetConfigurationList must be a list"))?;
    for subnet in subnets {
        let valid: bool = db.query_row(
            "SELECT EXISTS(SELECT 1 FROM ec2_resources WHERE account=?1 AND region=?2
             AND kind='subnet' AND id=?3 AND json_extract(document,'$.vpcId')=?4
             AND json_extract(document,'$.availabilityZoneId')=?5)",
            params![
                ctx.account,
                region,
                subnet["SubnetId"].as_str(),
                vpc,
                subnet["AvailabilityZoneId"].as_str()
            ],
            |r| r.get(0),
        )?;
        if !valid {
            return Ok(json!({"Region":region,"Failure":"INVALID_SUBNET"}));
        }
    }
    for subnet in subnets {
        let groups = subnet["SecurityGroupIdList"]
            .as_array()
            .ok_or_else(|| invalid("SecurityGroupIdList must be a list"))?;
        for group in groups {
            let group = group
                .as_str()
                .ok_or_else(|| invalid("Security group ID must be a string"))?;
            let valid: bool = db.query_row(
                "SELECT EXISTS(SELECT 1 FROM ec2_resources WHERE account=?1 AND region=?2
                 AND kind='security-group' AND id=?3 AND json_extract(document,'$.vpcId')=?4)",
                params![ctx.account, region, group, vpc],
                |r| r.get(0),
            )?;
            if !valid {
                return Ok(json!({"Region":region,"Failure":"INVALID_SECURITY_GROUP"}));
            }
        }
    }
    Ok(json!({"Region":region}))
}

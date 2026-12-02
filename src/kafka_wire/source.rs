//! Private loopback broker discovery for local Firehose workers.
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

pub(crate) fn ports(db: &Connection, ctx: &Context, arn: &str, creating: bool) -> Result<Vec<u16>, Error> {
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

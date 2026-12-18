//! Gateway metadata only; managed load balancers are not provisioned locally.
use super::*;

pub(super) fn load(db: &Connection, ctx: &Context, reference: &str) -> Result<Value, Error> {
    let resource = if reference.starts_with("arn:") {
        reference.to_owned()
    } else {
        arn(ctx, "gateway", reference)
    };
    let raw: Option<String> = db
        .query_row(
            "SELECT document FROM ecs_gateways WHERE account=?1 AND region=?2 AND arn=?3",
            params![ctx.account, ctx.region, resource],
            |row| row.get(0),
        )
        .optional()?;
    Ok(serde_json::from_str(&raw.ok_or_else(|| {
        Error::new("GatewayNotFoundException", "Gateway not found")
    })?)?)
}

fn validate(doc: &Value) -> Result<(), Error> {
    let role = required(doc, "infrastructureRoleArn")?;
    let parts: Vec<_> = role.splitn(6, ':').collect();
    if parts.len() != 6
        || parts[0] != "arn"
        || parts[2] != "iam"
        || !parts[3].is_empty()
        || parts[4].len() != 12
        || !parts[4].bytes().all(|b| b.is_ascii_digit())
        || !parts[5]
            .strip_prefix("role/")
            .is_some_and(|s| !s.is_empty())
    {
        return Err(invalid("Invalid infrastructureRoleArn"));
    }
    if !doc["deletionProtection"].is_boolean() {
        return Err(invalid("deletionProtection must be boolean"));
    }
    if !matches!(doc["propagateTags"].as_str(), Some("NONE" | "GATEWAY")) {
        return Err(invalid("Invalid propagateTags"));
    }
    let config = doc["configuration"]
        .as_object()
        .filter(|v| v.len() == 1)
        .ok_or_else(|| invalid("Exactly one gateway configuration is required"))?;
    let alb = config
        .get("hostSharedAlb")
        .filter(|v| v.is_object())
        .ok_or_else(|| invalid("hostSharedAlb configuration is required"))?;
    if alb["port"] != 443 || alb["protocol"] != "HTTPS" {
        return Err(invalid("Gateways support only HTTPS on port 443"));
    }
    if !matches!(alb["scheme"].as_str(), Some("internet-facing" | "internal")) {
        return Err(invalid("Invalid gateway scheme"));
    }
    if !matches!(
        alb["httpDesync"].as_str(),
        Some("monitor" | "defensive" | "strictest")
    ) {
        return Err(invalid("Invalid httpDesync"));
    }
    if !alb["maxAlbCount"]
        .as_u64()
        .is_some_and(|n| n > 0 && n <= i32::MAX as u64)
    {
        return Err(invalid("maxAlbCount must be a positive integer"));
    }
    let network = &alb["networkConfiguration"];
    if !network.is_object()
        || !matches!(
            network["ipAddressType"].as_str(),
            Some("ipv4" | "dualstack" | "dualstack-without-public-ipv4")
        )
    {
        return Err(invalid("Invalid networkConfiguration"));
    }
    if network.get("inboundSecurityGroup").is_some() {
        required(network, "inboundSecurityGroup")?;
    }
    if let Some(subnets) = network.get("subnets") {
        if strings(subnets, 16)?.is_empty() {
            return Err(invalid("subnets must not be empty"));
        }
    }
    if let Some(logs) = alb.get("accessLogs") {
        let destination = logs["destination"]
            .as_object()
            .filter(|v| v.len() == 1 && v.contains_key("s3"))
            .ok_or_else(|| invalid("An S3 access log destination is required"))?;
        required(&destination["s3"], "bucket")?;
        if destination["s3"]
            .get("prefix")
            .is_some_and(|v| !v.is_string())
        {
            return Err(invalid("Invalid access log prefix"));
        }
    }
    if let Some(rules) = alb.get("testTrafficRules") {
        if !rules.is_object() {
            return Err(invalid("Invalid testTrafficRules"));
        }
        if let Some(header) = rules.get("header") {
            required(header, "name")?;
            if strings(&header["values"], usize::MAX)?.is_empty() {
                return Err(invalid("Header values must not be empty"));
            }
        }
    }
    if alb.get("webACLArn").is_some_and(|v| !v.is_string()) {
        return Err(invalid("Invalid webACLArn"));
    }
    Ok(())
}

fn summary(doc: &Value) -> Value {
    json!({"gatewayArn":doc["gatewayArn"],"name":doc["name"],"status":doc["status"]})
}

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    match action {
        "CreateGateway" => {
            let name = required(input, "name")?;
            valid_name(name, 255)?;
            let token = input
                .get("clientToken")
                .map(|_| required(input, "clientToken"))
                .transpose()?;
            let mut fingerprint = input.clone();
            fingerprint
                .as_object_mut()
                .ok_or_else(|| invalid("Expected object"))?
                .remove("clientToken");
            if let Some(token) = token {
                let existing: Option<(String,String)> = db.query_row(
                    "SELECT document,fingerprint FROM ecs_gateways WHERE account=?1 AND region=?2 AND token=?3",
                    params![ctx.account,ctx.region,token], |row| Ok((row.get(0)?,row.get(1)?)),
                ).optional()?;
                if let Some((raw, original)) = existing {
                    if original != fingerprint.to_string() {
                        return Err(Error::new(
                            "ClientException",
                            "Client token was used with different parameters",
                        ));
                    }
                    return Ok(summary(&serde_json::from_str(&raw)?));
                }
            }
            let exists: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM ecs_gateways WHERE account=?1 AND region=?2 AND name=?3)",params![ctx.account,ctx.region,name],|row|row.get(0))?;
            if exists {
                return Err(Error::new("ClientException", "Gateway name already exists"));
            }
            let mut doc = json!({"gatewayArn":arn(ctx,"gateway",name),"name":name,"status":"ACTIVE",
                "infrastructureRoleArn":input["infrastructureRoleArn"],"configuration":input["configuration"],
                "deletionProtection":input.get("deletionProtection").cloned().unwrap_or(json!(true)),
                "propagateTags":input.get("propagateTags").cloned().unwrap_or(json!("GATEWAY")),
                "tags":tags(input.get("tags").unwrap_or(&json!([])))?,"createdAt":now(),"updatedAt":now()});
            let alb = doc
                .get_mut("configuration")
                .and_then(|v| v.get_mut("hostSharedAlb"))
                .and_then(Value::as_object_mut)
                .ok_or_else(|| invalid("hostSharedAlb configuration is required"))?;
            for (key, value) in [
                ("scheme", json!("internet-facing")),
                ("port", json!(443)),
                ("protocol", json!("HTTPS")),
                ("maxAlbCount", json!(10)),
                ("httpDesync", json!("defensive")),
                ("networkConfiguration", json!({})),
            ] {
                alb.entry(key).or_insert(value);
            }
            alb.insert("currentAlbCount".into(), json!(1));
            let network = alb
                .get_mut("networkConfiguration")
                .and_then(Value::as_object_mut)
                .ok_or_else(|| invalid("Invalid networkConfiguration"))?;
            network.entry("ipAddressType").or_insert(json!("dualstack"));
            validate(&doc)?;
            doc["accessType"] = json!(if doc["configuration"]["hostSharedAlb"]["scheme"]
                == "internal"
            {
                "PRIVATE"
            } else {
                "PUBLIC"
            });
            db.execute("INSERT INTO ecs_gateways(account,region,arn,name,document,token,fingerprint) VALUES(?1,?2,?3,?4,?5,?6,?7)",params![ctx.account,ctx.region,required(&doc,"gatewayArn")?,name,doc.to_string(),token,fingerprint.to_string()])?;
            Ok(summary(&doc))
        }
        "DescribeGateway" => Ok(json!({"gateway":load(db,ctx,required(input,"gateway")?)?})),
        "UpdateGateway" => {
            let mut doc = load(db, ctx, required(input, "gateway")?)?;
            for field in [
                "infrastructureRoleArn",
                "deletionProtection",
                "propagateTags",
            ] {
                if let Some(value) = input.get(field) {
                    doc[field] = value.clone();
                }
            }
            if let Some(config) = input.get("configuration") {
                let config = config
                    .as_object()
                    .filter(|v| v.len() == 1)
                    .ok_or_else(|| invalid("Exactly one gateway configuration is required"))?;
                let alb = config
                    .get("hostSharedAlb")
                    .and_then(Value::as_object)
                    .ok_or_else(|| invalid("hostSharedAlb configuration is required"))?;
                for (key, value) in alb {
                    if ![
                        "networkConfiguration",
                        "maxAlbCount",
                        "webACLArn",
                        "accessLogs",
                        "httpDesync",
                        "testTrafficRules",
                    ]
                    .contains(&key.as_str())
                    {
                        return Err(invalid(format!("Gateway property {key} cannot be updated")));
                    }
                    if key == "networkConfiguration" {
                        let network = value
                            .as_object()
                            .ok_or_else(|| invalid("Invalid networkConfiguration"))?;
                        for (field, value) in network {
                            if field != "inboundSecurityGroup" {
                                return Err(invalid(format!(
                                    "Network property {field} cannot be updated"
                                )));
                            }
                            doc["configuration"]["hostSharedAlb"][key][field] = value.clone();
                        }
                    } else {
                        doc["configuration"]["hostSharedAlb"][key] = value.clone();
                    }
                }
            }
            validate(&doc)?;
            doc["status"] = json!("UPDATE_COMPLETE");
            doc["updatedAt"] = json!(now());
            db.execute(
                "UPDATE ecs_gateways SET document=?1 WHERE arn=?2",
                params![doc.to_string(), required(&doc, "gatewayArn")?],
            )?;
            let mut result = summary(&doc);
            result["status"] = json!("UPDATE_IN_PROGRESS");
            Ok(result)
        }
        "DeleteGateway" => {
            let mut doc = load(db, ctx, required(input, "gateway")?)?;
            if doc["deletionProtection"] == true {
                return Err(Error::new(
                    "ClientException",
                    "Gateway deletion protection is enabled",
                ));
            }
            let resource = required(&doc, "gatewayArn")?;
            let associated: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM ecs_gateway_clusters WHERE gateway=?1 AND status IN ('ACTIVE','DISASSOCIATING'))",params![resource],|row|row.get(0))?;
            if associated {
                return Err(Error::new(
                    "ClientException",
                    "Disassociate all clusters before deleting the gateway",
                ));
            }
            db.execute("DELETE FROM ecs_gateways WHERE arn=?1", params![resource])?;
            doc["status"] = json!("DELETED");
            Ok(summary(&doc))
        }
        "ListGateways" => {
            let names = input
                .get("names")
                .map(|v| strings(v, 10))
                .transpose()?
                .unwrap_or_default();
            let statuses = input
                .get("status")
                .map(|v| strings(v, 5))
                .transpose()?
                .unwrap_or_default();
            if statuses.iter().any(|v| {
                ![
                    "ACTIVE",
                    "UPDATE_IN_PROGRESS",
                    "UPDATE_COMPLETE",
                    "UPDATE_FAILED",
                    "DELETED",
                ]
                .contains(&v.as_str())
            }) {
                return Err(invalid("Invalid gateway status"));
            }
            let mut statement = db.prepare(
                "SELECT document FROM ecs_gateways WHERE account=?1 AND region=?2 ORDER BY arn",
            )?;
            let rows = statement
                .query_map(params![ctx.account, ctx.region], |row| {
                    row.get::<_, String>(0)
                })?
                .collect::<Result<Vec<_>, _>>()?;
            let mut values = vec![];
            for raw in rows {
                let doc: Value = serde_json::from_str(&raw)?;
                if (!names.is_empty() && !names.iter().any(|v| doc["name"] == *v))
                    || (!statuses.is_empty() && !statuses.iter().any(|v| doc["status"] == *v))
                {
                    continue;
                }
                let mut value = summary(&doc);
                value["createdAt"] = doc["createdAt"].clone();
                values.push(value);
            }
            page(ctx, action, input, "gateways", values)
        }
        "TagResource" | "UntagResource" | "ListTagsForResource" => {
            let resource = required(input, "resourceArn")?;
            let mut doc = load(db, ctx, resource)?;
            if action == "ListTagsForResource" {
                return Ok(json!({"tags":doc["tags"]}));
            }
            let mut current = doc["tags"].as_array().cloned().unwrap_or_default();
            if action == "TagResource" {
                for tag in tags(&input["tags"])?.as_array().expect("tags") {
                    current.retain(|old| old["key"] != tag["key"]);
                    current.push(tag.clone());
                }
            } else {
                let keys = strings(&input["tagKeys"], 50)?;
                current.retain(|tag| !keys.iter().any(|key| tag["key"] == *key));
            }
            doc["tags"] = tags(&json!(current))?;
            db.execute(
                "UPDATE ecs_gateways SET document=?1 WHERE arn=?2",
                params![doc.to_string(), required(&doc, "gatewayArn")?],
            )?;
            Ok(json!({}))
        }
        _ => Err(Error::unsupported(action)),
    }
}

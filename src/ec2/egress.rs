use super::*;
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};

const KIND: &str = "egress-only-internet-gateway";

pub(super) fn handles(action: &str) -> bool {
    matches!(
        action,
        "CreateEgressOnlyInternetGateway"
            | "DescribeEgressOnlyInternetGateways"
            | "DeleteEgressOnlyInternetGateway"
    )
}

pub(super) fn control(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    match action {
        "CreateEgressOnlyInternetGateway" => {
            let vpc = required(input, "VpcId")?;
            for specification in indexed(input, "TagSpecification") {
                if required(&specification, "ResourceType")? != KIND {
                    return Err(invalid(
                        "CreateEgressOnlyInternetGateway only tags egress-only-internet-gateway resources",
                    ));
                }
            }
            let tags = tags(input, KIND)?;
            let creation_tags: BTreeMap<_, _> = tags
                .as_array()
                .into_iter()
                .flatten()
                .map(|t| (text(t, "key"), text(t, "value")))
                .collect();
            let request = json!({"vpcId":vpc,"tags":creation_tags});
            let token = input
                .get("ClientToken")
                .map(|v| {
                    v.as_str()
                        .filter(|v| !v.is_empty() && v.len() <= 64 && v.is_ascii())
                        .ok_or_else(|| invalid("Invalid ClientToken"))
                })
                .transpose()?;
            if let Some(token) = token {
                let old: Option<(String, String)> = db.query_row(
                    "SELECT id,attributes FROM ec2_resources WHERE account=?1 AND region=?2 AND kind=?3 AND json_extract(attributes,'$.clientToken')=?4",
                    params![ctx.account,ctx.region,KIND,token], |r| Ok((r.get(0)?,r.get(1)?)),
                ).optional()?;
                if let Some((id, attributes)) = old {
                    let attributes: Value = serde_json::from_str(&attributes)?;
                    if attributes["request"] != request {
                        return Err(Error::new(
                            "IdempotentParameterMismatch",
                            "ClientToken was used with different egress-only gateway parameters",
                        ));
                    }
                    return Ok(
                        json!({"clientToken":token,"egressOnlyInternetGateway":load(db,ctx,KIND,&id)?}),
                    );
                }
            }
            load(db, ctx, "vpc", vpc)?;
            let id = new_id("eigw");
            let gateway = json!({"egressOnlyInternetGatewayId":id,"attachmentSet":[{"vpcId":vpc,"state":"attached"}],"tagSet":tags});
            save(db, ctx, KIND, &id, &gateway)?;
            db.execute("UPDATE ec2_resources SET attributes=?5 WHERE account=?1 AND region=?2 AND kind=?3 AND id=?4",params![ctx.account,ctx.region,KIND,id,json!({"clientToken":token,"request":request}).to_string()])?;
            let mut result = json!({"egressOnlyInternetGateway":gateway});
            if let Some(token) = token {
                result["clientToken"] = json!(token);
            }
            Ok(result)
        }
        "DeleteEgressOnlyInternetGateway" => {
            let id = required(input, "EgressOnlyInternetGatewayId")?;
            load(db, ctx, KIND, id)?;
            remove(db, ctx, KIND, id)?;
            Ok(json!({"returnCode":true}))
        }
        "DescribeEgressOnlyInternetGateways" => {
            for filter in indexed(input, "Filter") {
                let name = required(&filter, "Name")?;
                if !matches!(
                    name,
                    "attachment.vpc-id"
                        | "attachment.state"
                        | "egress-only-internet-gateway-id"
                        | "tag-key"
                        | "tag-value"
                ) && !name.starts_with("tag:")
                {
                    return Err(invalid(&format!("Unsupported filter {name}")));
                }
            }
            let limit = input["MaxResults"]
                .as_str()
                .map(|v| {
                    v.parse::<usize>()
                        .ok()
                        .filter(|n| (5..=255).contains(n))
                        .ok_or_else(|| {
                            Error::new("InvalidMaxResults", "MaxResults must be between 5 and 255")
                        })
                })
                .transpose()?
                .unwrap_or(usize::MAX);
            let mut query = input.clone();
            query.as_object_mut().expect("request").remove("NextToken");
            query.as_object_mut().expect("request").remove("MaxResults");
            let scope = json!({"account":ctx.account,"region":ctx.region,"query":query});
            let mut rows = selected(db, ctx, KIND, "EgressOnlyInternetGatewayId", input)?;
            rows.sort_by(|a, b| {
                text(a, "egressOnlyInternetGatewayId").cmp(text(b, "egressOnlyInternetGatewayId"))
            });
            if let Some(token) = input["NextToken"].as_str() {
                let bad = || {
                    Error::new(
                        "InvalidNextToken",
                        "Invalid egress-only gateway continuation token",
                    )
                };
                let decoded = URL_SAFE_NO_PAD.decode(token).map_err(|_| bad())?;
                let cursor: Value = serde_json::from_slice(&decoded).map_err(|_| bad())?;
                let last = cursor["last"].as_str().ok_or_else(bad)?;
                if cursor["scope"] != scope
                    || !last
                        .strip_prefix("eigw-")
                        .is_some_and(|s| s.len() == 17 && s.bytes().all(|c| c.is_ascii_hexdigit()))
                {
                    return Err(bad());
                }
                rows.retain(|row| text(row, "egressOnlyInternetGatewayId") > last);
            }
            let more = rows.len() > limit;
            rows.truncate(limit);
            let mut response = json!({"egressOnlyInternetGatewaySet":rows});
            if more {
                response["nextToken"] = json!(URL_SAFE_NO_PAD.encode(json!({"scope":scope,"last":rows.last().expect("page")["egressOnlyInternetGatewayId"]}).to_string()));
            }
            Ok(response)
        }
        _ => Err(Error::unsupported(action)),
    }
}

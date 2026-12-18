use super::*;

fn member(parent: &str, key: &str) -> Option<&'static str> {
    if parent == "GeoRestrictions" && key == "Locations" {
        return Some("Location");
    }
    if key == "AliasICPRecordals" {
        return Some("AliasICPRecordal");
    }
    if key == "DistributionTenantList" {
        return Some("DistributionTenantSummary");
    }
    if matches!(key, "Domains" | "Parameters" | "ParameterDefinitions") {
        return Some("member");
    }
    if key == "ConnectionGroups" {
        return Some("ConnectionGroupSummary");
    }
    if key == "AnycastIps" {
        return Some("AnycastIp");
    }
    if key == "IpamCidrConfigs" {
        return Some("IpamCidrConfig");
    }
    if key == "EndPoints" {return Some("member");}
    if key == "Fields" {return Some("Field");}
    if key != "Items" {
        return None;
    }
    Some(match parent {
        "Aliases" => "CNAME",
        "StagingDistributionDnsNames" => "DnsName",
        "ContinuousDeploymentPolicyList" => "ContinuousDeploymentPolicySummary",
        "Origins" => "Origin",
        "OriginGroups" => "OriginGroup",
        "Members" => "OriginGroupMember",
        "StatusCodes" => "StatusCode",
        "CacheBehaviors" => "CacheBehavior",
        "AllowedMethods" | "CachedMethods" => "Method",
        "CustomErrorResponses" => "CustomErrorResponse",
        "CustomHeaders" => "OriginCustomHeader",
        "OriginSslProtocols" => "SslProtocol",
        "GeoRestriction" => "Location",
        "Headers" | "WhitelistedNames" | "QueryStringCacheKeys" | "QueryStrings" | "Cookies" => {
            "Name"
        }
        "TrustedSigners" => "AwsAccountNumber",
        "TrustedKeyGroups" | "ActiveTrustedKeyGroups" => "KeyGroup",
        "ActiveTrustedSigners" => "Signer",
        "KeyPairIds" => "KeyPairId",
        "LambdaFunctionAssociations" => "LambdaFunctionAssociation",
        "FunctionAssociations" => "FunctionAssociation",
        "Tags" => "Tag",
        "TagKeys" => "Key",
        "Paths" => "Path",
        "KeyValueStoreList" => "KeyValueStore",
        "FunctionList" => "FunctionSummary",
        "PublicKeyList" => "PublicKeySummary",
        "KeyGroupList" => "KeyGroupSummary",
        "KeyGroupConfig" => "PublicKey",
        "KeyValueStoreAssociations" => "KeyValueStoreAssociation",
        "DistributionList" => "DistributionSummary",
        "VpcOriginList" => "VpcOriginSummary",
        "DistributionIdList" => "DistributionId",
        "AnycastIpListCollection" => "AnycastIpListSummary",
        "RealtimeLogConfigs" => "RealtimeLogConfig",
        "InvalidationList" => "InvalidationSummary",
        "CachePolicyList" => "CachePolicySummary",
        "OriginRequestPolicyList" => "OriginRequestPolicySummary",
        "ResponseHeadersPolicyList" => "ResponseHeadersPolicySummary",
        "OriginAccessControlList" => "OriginAccessControlSummary",
        "CloudFrontOriginAccessIdentityList" => "CloudFrontOriginAccessIdentitySummary",
        "AccessControlAllowHeaders" | "AccessControlExposeHeaders" => "Header",
        "AccessControlAllowMethods" => "Method",
        "AccessControlAllowOrigins" => "Origin",
        "CustomHeadersConfig" => "ResponseHeadersPolicyCustomHeader",
        "RemoveHeadersConfig" => "ResponseHeadersPolicyRemoveHeader",
        _ => return None,
    })
}
pub(super) fn decode(body: &[u8]) -> Result<(String, Value), Error> {
    if body.is_empty() {
        return Ok((String::new(), json!({})));
    }
    let raw = std::str::from_utf8(body).map_err(|_| invalid("XML must be UTF-8"))?;
    let xml = roxmltree::Document::parse(raw).map_err(|_| invalid("Malformed XML"))?;
    let root = xml.root_element();
    Ok((root.tag_name().name().into(), node(root, "", 0)?))
}
fn node(node: roxmltree::Node<'_, '_>, parent: &str, depth: usize) -> Result<Value, Error> {
    if depth > 32 {
        return Err(invalid("XML nesting exceeds 32 levels"));
    }
    let key = node.tag_name().name();
    let children: Vec<_> = node
        .children()
        .filter(roxmltree::Node::is_element)
        .collect();
    if let Some(name) = member(parent, key) {
        if children.iter().any(|n| n.tag_name().name() != name) {
            return Err(invalid("Invalid XML list member"));
        }
        return children
            .into_iter()
            .map(|c| self::node(c, key, depth + 1))
            .collect::<Result<Vec<_>, _>>()
            .map(Value::Array);
    }
    if children.is_empty() && key == "Customizations" && node.text().is_none() {
        return Ok(json!({}));
    }
    if children.is_empty() {
        return Ok(json!(node.text().unwrap_or_default()));
    }
    let mut out = serde_json::Map::new();
    for child in children {
        if out
            .insert(
                child.tag_name().name().into(),
                self::node(child, key, depth + 1)?,
            )
            .is_some()
        {
            return Err(invalid("Duplicate XML field"));
        }
    }
    Ok(Value::Object(out))
}
fn escape(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&apos;")
}
pub(super) fn encode(root: &str, value: &Value) -> String {
    fn field(parent: &str, key: &str, value: &Value, out: &mut String) {
        if value.is_null() {
            return;
        }
        out.push_str(&format!("<{key}>"));
        let item = if parent == "DistributionList" && key == "Items"
            && value[0].get("OwnerAccountId").is_some()
        {
            Some("DistributionIdOwner")
        } else {
            member(parent, key)
        };
        contents(key, value, out, item);
        out.push_str(&format!("</{key}>"));
    }
    fn contents(key: &str, value: &Value, out: &mut String, item: Option<&str>) {
        match value {
            Value::Object(map) => {
                for (k, v) in map {
                    field(key, k, v, out);
                }
            }
            Value::Array(rows) => {
                for v in rows {
                    field(key, item.unwrap_or("member"), v, out);
                }
            }
            Value::String(s) => out.push_str(&escape(s)),
            _ => out.push_str(&value.to_string()),
        }
    }
    let mut out = format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?><{root} xmlns=\"http://cloudfront.amazonaws.com/doc/2020-05-31/\">"
    );
    contents(root, value, &mut out, None);
    out.push_str(&format!("</{root}>"));
    out
}

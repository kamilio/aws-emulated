//! Bucket analytics and optional Intelligent-Tiering archive configuration.
use super::*;
use roxmltree::Node;

pub(super) fn elements(node: Node<'_, '_>, allowed: &[&str], repeated: &[&str]) -> Result<(), Error> {
    let mut seen = BTreeSet::new();
    for child in node.children() {
        if child.is_text() && !child.text().unwrap_or_default().trim().is_empty() {
            return Err(invalid("Configuration containers cannot contain text"));
        }
        if child.is_element() {
            let name = child.tag_name().name();
            if !allowed.contains(&name) || (!repeated.contains(&name) && !seen.insert(name)) {
                return Err(invalid("Unknown or repeated configuration field"));
            }
        }
    }
    Ok(())
}
pub(super) fn child<'a, 'b>(node: Node<'a, 'b>, name: &str) -> Result<Node<'a, 'b>, Error> {
    node.children()
        .find(|n| n.has_tag_name(name))
        .ok_or_else(|| invalid(&format!("Missing {name}")))
}
pub(super) fn text<'a, 'b: 'a>(node: Node<'a, 'b>, name: &str) -> Result<&'a str, Error> {
    let node = child(node, name)?;
    if node.children().any(|n| n.is_element()) {
        return Err(invalid("Scalar configuration field contains elements"));
    }
    Ok(node.text().unwrap_or_default())
}
fn parse(ctx: &Context, body: &[u8], id: &str, tiering: bool) -> Result<Value, Error> {
    let document = xml(body)?;
    let root = document.root_element();
    let name = if tiering {
        "IntelligentTieringConfiguration"
    } else {
        "AnalyticsConfiguration"
    };
    if !root.has_tag_name(name) || text(root, "Id")? != id {
        return Err(invalid("Configuration Id must match the request ID"));
    }
    elements(
        root,
        if tiering {
            &["Id", "Filter", "Status", "Tiering"]
        } else {
            &["Id", "Filter", "StorageClassAnalysis"]
        },
        if tiering { &["Tiering"] } else { &[] },
    )?;
    let mut result = json!({"Id":id});
    if let Some(filter) = root.children().find(|n| n.has_tag_name("Filter")) {
        // Both S3 APIs use the same Prefix/Tag/And grammar as request metrics.
        for node in filter.descendants().filter(|n| n.is_element()) {
            if matches!(node.tag_name().name(), "Filter" | "And" | "Tag") && node.children().any(|n|n.is_text()&&!n.text().unwrap_or_default().trim().is_empty()) {return Err(invalid("Filter containers cannot contain text"));}
            if node.has_tag_name("Prefix") && node.text().unwrap_or_default().len()>1024 {return Err(invalid("Filter prefix exceeds 1024 bytes"));}

            if matches!(node.tag_name().name(), "Prefix" | "Key" | "Value")
                && node.children().any(|n| n.is_element())
            {
                return Err(invalid("Filter scalar contains elements"));
            }
        }
        result["Filter"] = metrics::parse_filter(filter)?;
    }
    if tiering {
        let status = text(root, "Status")?;
        if !matches!(status, "Enabled" | "Disabled") {
            return Err(invalid("Invalid Intelligent-Tiering Status"));
        }
        result["Status"] = json!(status);
        let mut tiers = Vec::new();
        let mut seen = BTreeSet::new();
        for tier in root.children().filter(|n| n.has_tag_name("Tiering")) {
            elements(tier, &["Days", "AccessTier"], &[])?;
            let access = text(tier, "AccessTier")?;
            let minimum = match access {
                "ARCHIVE_ACCESS" => 90,
                "DEEP_ARCHIVE_ACCESS" => 180,
                _ => return Err(invalid("Invalid AccessTier")),
            };
            let days = text(tier, "Days")?
                .parse::<u64>()
                .ok()
                .filter(|v| (minimum..=730).contains(v))
                .ok_or_else(|| {
                    invalid("Archive access days must be 90–730; deep archive days must be 180–730")
                })?;
            if !seen.insert(access) {
                return Err(invalid("Duplicate AccessTier"));
            }
            tiers.push(json!({"Days":days,"AccessTier":access}));
        }
        if tiers.is_empty() {
            return Err(invalid("At least one Tiering is required"));
        }
        let archive = tiers
            .iter()
            .find(|v| v["AccessTier"] == "ARCHIVE_ACCESS")
            .and_then(|v| v["Days"].as_u64());
        let deep = tiers
            .iter()
            .find(|v| v["AccessTier"] == "DEEP_ARCHIVE_ACCESS")
            .and_then(|v| v["Days"].as_u64());
        if archive.zip(deep).is_some_and(|(a, d)| d <= a) {
            return Err(invalid("Deep archive must follow archive access"));
        }
        result["Tierings"] = json!(tiers);
    } else {
        let analysis = child(root, "StorageClassAnalysis")?;
        elements(analysis, &["DataExport"], &[])?;
        result["StorageClassAnalysis"] = json!({});
        if let Some(export) = analysis.children().find(|n| n.has_tag_name("DataExport")) {
            elements(export, &["OutputSchemaVersion", "Destination"], &[])?;
            if text(export, "OutputSchemaVersion")? != "V_1" {
                return Err(invalid("OutputSchemaVersion must be V_1"));
            }
            let destination = child(export, "Destination")?;
            elements(destination, &["S3BucketDestination"], &[])?;
            let bucket = child(destination, "S3BucketDestination")?;
            elements(
                bucket,
                &["Format", "BucketAccountId", "Bucket", "Prefix"],
                &[],
            )?;
            if text(bucket, "Format")? != "CSV" {
                return Err(invalid("Analytics exports require CSV"));
            }
            let arn = text(bucket, "Bucket")?;
            let prefix = format!("arn:{}:s3:::", ctx.partition());
            let name = arn
                .strip_prefix(&prefix)
                .ok_or_else(|| invalid("Expected a bucket ARN"))?;
            if name.is_empty() || name.contains('/') || name.contains(':') {
                return Err(invalid("Expected a bucket ARN"));
            }
            let mut value = json!({"Format":"CSV","Bucket":arn});
            for key in ["BucketAccountId", "Prefix"] {
                if bucket.children().any(|n| n.has_tag_name(key)) {
                    let v = text(bucket, key)?;
                    if key == "BucketAccountId"
                        && (v.len() != 12 || !v.bytes().all(|b| b.is_ascii_digit()))
                    {
                        return Err(invalid("BucketAccountId must have 12 digits"));
                    }
                    value[key] = json!(v);
                }
            }
            result["StorageClassAnalysis"]["DataExport"] =
                json!({"OutputSchemaVersion":"V_1","Destination":{"S3BucketDestination":value}});
        }
    }
    Ok(result)
}
fn render(value: &Value, tiering: bool) -> String {
    let mut output = field("Id", value["Id"].as_str().unwrap());
    if let Some(filter) = value.get("Filter") {
        output.push_str(&format!(
            "<Filter>{}</Filter>",
            metrics::render_filter(filter)
        ));
    }
    if tiering {
        output.push_str(&field("Status", value["Status"].as_str().unwrap()));
        for tier in value["Tierings"].as_array().unwrap() {
            output.push_str(&format!(
                "<Tiering>{}{}</Tiering>",
                field("Days", &tier["Days"].to_string()),
                field("AccessTier", tier["AccessTier"].as_str().unwrap())
            ));
        }
    } else {
        output.push_str("<StorageClassAnalysis>");
        if let Some(export) = value["StorageClassAnalysis"].get("DataExport") {
            output.push_str("<DataExport><OutputSchemaVersion>V_1</OutputSchemaVersion><Destination><S3BucketDestination>");
            for key in ["Format", "BucketAccountId", "Bucket", "Prefix"] {
                if let Some(v) = export["Destination"]["S3BucketDestination"][key].as_str() {
                    output.push_str(&field(key, v));
                }
            }
            output.push_str("</S3BucketDestination></Destination></DataExport>");
        }
        output.push_str("</StorageClassAnalysis>");
    }
    output
}
pub(super) fn configuration(
    db: &Connection,
    ctx: &Context,
    method: &Method,
    bucket: &str,
    query: &BTreeMap<String, String>,
    config: &Value,
    body: &[u8],
) -> Result<Response, Error> {
    let tiering = query.contains_key("intelligent-tiering");
    let key = if tiering {
        "intelligent-tiering"
    } else {
        "analytics"
    };
    let name = if tiering {
        "IntelligentTieringConfiguration"
    } else {
        "AnalyticsConfiguration"
    };
    if query
        .keys()
        .any(|v| !auth_query(v) && v != key && v != "id" && v != "continuation-token")
    {
        return Err(invalid("Invalid configuration request parameters"));
    }
    let mut values = config[key].as_object().cloned().unwrap_or_default();
    if method == Method::GET && !query.contains_key("id") {
        let marker = if let Some(token) = query.get("continuation-token") {
            let bytes = URL_SAFE_NO_PAD
                .decode(token)
                .map_err(|_| invalid("Invalid continuation token"))?;
            let value: Value = serde_json::from_slice(&bytes)
                .map_err(|_| invalid("Invalid continuation token"))?;
            if value["bucket"] != bucket
                || value["identity"] != config["identity"]
                || value["kind"] != key
            {
                return Err(invalid(
                    "Continuation token belongs to another bucket or configuration type",
                ));
            }
            value["after"]
                .as_str()
                .ok_or_else(|| invalid("Invalid continuation token"))?
                .to_owned()
        } else {
            String::new()
        };
        let selected = values
            .iter()
            .filter(|(id, _)| id.as_str() > marker.as_str())
            .take(101)
            .collect::<Vec<_>>();
        let more = selected.len() > 100;
        let mut output = field("IsTruncated", if more { "true" } else { "false" });
        if let Some(token) = query.get("continuation-token") {
            output.push_str(&field("ContinuationToken", token));
        }
        for (_, value) in selected.iter().take(100) {
            output.push_str(&format!("<{name}>{}</{name}>", render(value, tiering)));
        }
        if more {
            let token=URL_SAFE_NO_PAD.encode(serde_json::to_vec(&json!({"bucket":bucket,"identity":config["identity"],"kind":key,"after":selected[99].0}))?);
            output.push_str(&field("NextContinuationToken", &token));
        }
        return Ok(xml_response(
            StatusCode::OK,
            &format!("List{name}sResult"),
            &output,
        ));
    }
    let id = query
        .get("id")
        .filter(|v| !v.is_empty() && v.chars().count() <= 64)
        .ok_or_else(|| invalid("Configuration Id requires 1 to 64 characters"))?;
    if query.contains_key("continuation-token") {
        return Err(invalid("ContinuationToken is only valid for listing"));
    }
    if method == Method::GET {
        let value = values.get(id).ok_or_else(|| {
            s3_error(
                StatusCode::NOT_FOUND,
                "NoSuchConfiguration",
                "Configuration does not exist",
            )
        })?;
        return Ok(xml_response(StatusCode::OK, name, &render(value, tiering)));
    }
    if method == Method::PUT {
        let value = parse(ctx, body, id, tiering)?;
        if values.len() >= 1000 && !values.contains_key(id) {
            return Err(s3_error(
                StatusCode::BAD_REQUEST,
                "TooManyConfigurations",
                "A bucket supports at most 1000 configurations of this type",
            ));
        }
        values.insert(id.clone(), value);
    } else if method == Method::DELETE {
        values.remove(id);
    } else {
        return Err(Error::unsupported("S3 configuration method"));
    }
    let mut updated = config.clone();
    updated[key] = json!(values);
    db.execute(
        "UPDATE s3_buckets SET configuration=?2 WHERE name=?1",
        params![bucket, updated.to_string()],
    )?;
    response(
        if method == Method::DELETE {
            StatusCode::NO_CONTENT
        } else {
            StatusCode::OK
        },
        &[],
        Vec::new(),
    )
}

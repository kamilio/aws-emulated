//! Bucket request metrics backed by the ordinary CloudWatch delivery outbox.
use super::*;
use axum::body::HttpBody;

pub(super) fn enabled(config: &Value) -> bool {
    config["metrics"]
        .as_object()
        .is_some_and(|values| !values.is_empty())
}
fn tag(node: roxmltree::Node<'_, '_>) -> Result<Value, Error> {
    let key = child_text(node, "Key").ok_or_else(|| invalid("Metrics tag Key is required"))?;
    let value = node
        .children()
        .find(|node| node.has_tag_name("Value"))
        .map(|node| node.text().unwrap_or_default())
        .ok_or_else(|| invalid("Metrics tag Value is required"))?;
    if key.is_empty()
        || key.chars().count() > 128
        || value.chars().count() > 256
        || node.children().filter(|n| n.is_element()).count() != 2
    {
        return Err(invalid("Invalid metrics tag"));
    }
    Ok(json!({"Key":key,"Value":value}))
}
fn parse(body: &[u8], identifier: &str) -> Result<Value, Error> {
    let document = xml(body)?;
    let root = document.root_element();
    if !root.has_tag_name("MetricsConfiguration") || child_text(root, "Id") != Some(identifier) {
        return Err(invalid("MetricsConfiguration Id must match the request ID"));
    }
    if document
        .descendants()
        .any(|node| node.has_tag_name("AccessPointArn"))
    {
        return Err(Error::unsupported("S3 metrics access-point filters"));
    }
    let mut result = json!({"Id":identifier});
    let mut names = BTreeSet::new();
    for node in root.children().filter(|n| n.is_element()) {
        if !names.insert(node.tag_name().name()) {
            return Err(invalid("Duplicate metrics field"));
        }
        match node.tag_name().name() {
            "Id" => {}
            "Filter" => {
                let values: Vec<_> = node.children().filter(|n| n.is_element()).collect();
                let [filter] = values.as_slice() else {
                    return Err(invalid("Metrics Filter requires one predicate"));
                };
                result["Filter"] = match filter.tag_name().name() {
                    "Prefix" => json!({"Prefix":filter.text().unwrap_or_default()}),
                    "Tag" => json!({"Tag":tag(*filter)?}),
                    "And" => {
                        let mut value = json!({});
                        let mut tags = Vec::new();
                        let mut keys = BTreeSet::new();
                        let mut count = 0;
                        for child in filter.children().filter(|n| n.is_element()) {
                            count += 1;
                            match child.tag_name().name() {
                                "Prefix" if value.get("Prefix").is_none() => {
                                    value["Prefix"] = json!(child.text().unwrap_or_default())
                                }
                                "Tag" => {
                                    let tag = tag(child)?;
                                    if !keys.insert(tag["Key"].as_str().unwrap().to_owned()) {
                                        return Err(invalid("Duplicate metrics tag key"));
                                    };
                                    tags.push(tag);
                                }
                                _ => return Err(invalid("Invalid metrics And predicate")),
                            }
                        }
                        if count < 2 {
                            return Err(invalid("Metrics And requires at least two predicates"));
                        }
                        if !tags.is_empty() {
                            value["Tags"] = json!(tags);
                        }
                        json!({"And":value})
                    }
                    _ => return Err(invalid("Unsupported metrics filter predicate")),
                };
            }
            _ => return Err(invalid("Unknown metrics configuration field")),
        }
    }
    Ok(result)
}
fn render(config: &Value) -> String {
    fn predicate(filter: &Value) -> String {
        let mut value = String::new();
        if let Some(prefix) = filter["Prefix"].as_str() {
            value.push_str(&field("Prefix", prefix));
        }
        for tag in filter
            .get("Tag")
            .into_iter()
            .chain(filter["Tags"].as_array().into_iter().flatten())
        {
            value.push_str(&format!(
                "<Tag>{}{}</Tag>",
                field("Key", tag["Key"].as_str().unwrap()),
                field("Value", tag["Value"].as_str().unwrap())
            ));
        }
        if let Some(and) = filter.get("And") {
            value.push_str(&format!("<And>{}</And>", predicate(and)));
        }
        value
    }
    let mut value = field("Id", config["Id"].as_str().unwrap());
    if let Some(filter) = config.get("Filter") {
        value.push_str(&format!("<Filter>{}</Filter>", predicate(filter)));
    }
    value
}
pub(super) fn configuration(
    db: &Connection,
    method: &Method,
    bucket: &str,
    query: &BTreeMap<String, String>,
    config: &Value,
    body: &[u8],
) -> Result<Response, Error> {
    if query.keys().any(|key| {
        !auth_query(key) && !matches!(key.as_str(), "metrics" | "id" | "continuation-token")
    }) {
        return Err(invalid("Invalid metrics request parameters"));
    }
    let mut values = config["metrics"].as_object().cloned().unwrap_or_default();
    let identifier = query.get("id");
    if method == Method::GET && identifier.is_none() {
        let marker = if let Some(token) = query.get("continuation-token") {
            let decoded = URL_SAFE_NO_PAD
                .decode(token)
                .map_err(|_| invalid("Invalid metrics continuation token"))?;
            let value: Value = serde_json::from_slice(&decoded)
                .map_err(|_| invalid("Invalid metrics continuation token"))?;
            if value["bucket"] != bucket || value["identity"] != config["identity"] {
                return Err(invalid(
                    "Metrics continuation token belongs to another bucket",
                ));
            }
            value["after"]
                .as_str()
                .ok_or_else(|| invalid("Invalid metrics continuation token"))?
                .to_owned()
        } else {
            String::new()
        };
        let selected: Vec<_> = values
            .iter()
            .filter(|(key, _)| key.as_str() > marker.as_str())
            .take(101)
            .collect();
        let more = selected.len() > 100;
        let mut output = field("IsTruncated", if more { "true" } else { "false" });
        if let Some(token) = query.get("continuation-token") {
            output.push_str(&field("ContinuationToken", token));
        }
        for (_, value) in selected.iter().take(100) {
            output.push_str(&format!(
                "<MetricsConfiguration>{}</MetricsConfiguration>",
                render(value)
            ));
        }
        if more {
            let token = URL_SAFE_NO_PAD.encode(serde_json::to_vec(
                &json!({"bucket":bucket,"identity":config["identity"],"after":selected[99].0}),
            )?);
            output.push_str(&field("NextContinuationToken", &token));
        }
        return Ok(xml_response(
            StatusCode::OK,
            "ListMetricsConfigurationsResult",
            &output,
        ));
    }
    let identifier = identifier
        .filter(|id| !id.is_empty() && id.chars().count() <= 64)
        .ok_or_else(|| invalid("Metrics Id requires 1 to 64 characters"))?;
    if query.contains_key("continuation-token") {
        return Err(invalid(
            "ContinuationToken is only valid when listing metrics configurations",
        ));
    }
    if method == Method::GET {
        let value = values.get(identifier).ok_or_else(|| {
            s3_error(
                StatusCode::NOT_FOUND,
                "NoSuchConfiguration",
                "Metrics configuration does not exist",
            )
        })?;
        return Ok(xml_response(
            StatusCode::OK,
            "MetricsConfiguration",
            &render(value),
        ));
    }
    if method == Method::PUT {
        let value = parse(body, identifier)?;
        if values.len() >= 1000 && !values.contains_key(identifier) {
            return Err(s3_error(
                StatusCode::BAD_REQUEST,
                "TooManyConfigurations",
                "A bucket supports at most 1000 metrics configurations",
            ));
        }
        values.insert(identifier.clone(), value);
    } else if method == Method::DELETE {
        values.remove(identifier);
    } else {
        return Err(Error::unsupported("S3 metrics configuration method"));
    }
    let mut updated = config.clone();
    updated["metrics"] = json!(values);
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
fn tags(
    db: &Connection,
    bucket: &str,
    key: &str,
    query: &BTreeMap<String, String>,
) -> Result<String, Error> {
    let row:Option<(bool,String)>=db.query_row("SELECT deleted,tags FROM s3_objects WHERE bucket=?1 AND key=?2 AND (?3 IS NULL OR version=?3) ORDER BY id DESC LIMIT 1",params![bucket,key,query.get("versionId")],|row|Ok((row.get(0)?,row.get(1)?))).optional()?;
    Ok(row
        .filter(|(deleted, _)| !*deleted)
        .map(|(_, tags)| tags)
        .unwrap_or_else(|| "<TagSet/>".into()))
}
fn needs_tags(config: &Value) -> bool {
    config["metrics"]
        .as_object()
        .into_iter()
        .flat_map(|values| values.values())
        .any(|value| {
            value["Filter"].get("Tag").is_some() || value["Filter"]["And"].get("Tags").is_some()
        })
}
pub(super) fn before_delete(
    db: &Connection,
    method: &Method,
    bucket: &str,
    key: &str,
    query: &BTreeMap<String, String>,
    config: &Value,
) -> Result<Option<String>, Error> {
    if method == Method::DELETE && !key.is_empty() && needs_tags(config) {
        tags(db, bucket, key, query).map(Some)
    } else {
        Ok(None)
    }
}
fn matches(filter: &Value, key: &str, tags: &BTreeMap<String, String>) -> bool {
    if filter.is_null() {
        return true;
    }
    if key.is_empty() {
        return filter
            .as_object()
            .is_some_and(|value| value.len() == 1 && filter["Prefix"] == "");
    }
    if filter["Prefix"]
        .as_str()
        .is_some_and(|prefix| !key.starts_with(prefix))
    {
        return false;
    }
    for tag in filter
        .get("Tag")
        .into_iter()
        .chain(filter["Tags"].as_array().into_iter().flatten())
    {
        if tags.get(tag["Key"].as_str().unwrap()).map(String::as_str) != tag["Value"].as_str() {
            return false;
        }
    }
    filter.get("And").is_none_or(|and| matches(and, key, tags))
}
#[allow(clippy::too_many_arguments)]
pub(super) fn record(
    db: &Connection,
    ctx: &Context,
    method: &Method,
    bucket: &str,
    region: &str,
    key: &str,
    query: &BTreeMap<String, String>,
    config: &Value,
    body: &[u8],
    response: &Response,
    before: Option<&str>,
) -> Result<(), Error> {
    if !enabled(config) {
        return Ok(());
    }
    let mut observations = vec![
        ("AllRequests", 1.0, "Count"),
        (
            "4xxErrors",
            u8::from(response.status().is_client_error()) as f64,
            "Count",
        ),
        (
            "5xxErrors",
            u8::from(response.status().is_server_error()) as f64,
            "Count",
        ),
    ];
    let listing = method == Method::GET
        && ((key.is_empty()
            && query.keys().all(|key| {
                auth_query(key)
                    || matches!(
                        key.as_str(),
                        "prefix"
                            | "delimiter"
                            | "list-type"
                            | "max-keys"
                            | "marker"
                            | "start-after"
                            | "continuation-token"
                            | "encoding-type"
                            | "versions"
                            | "key-marker"
                            | "version-id-marker"
                            | "uploads"
                    )
            }))
            || query.contains_key("uploadId"));
    if listing {
        observations.push(("ListRequests", 1.0, "Count"));
    } else if !key.is_empty() {
        if let Some(name) = match *method {
            Method::GET => Some("GetRequests"),
            Method::PUT => Some("PutRequests"),
            Method::HEAD => Some("HeadRequests"),
            Method::DELETE => Some("DeleteRequests"),
            Method::POST => Some("PostRequests"),
            _ => None,
        } {
            observations.push((name, 1.0, "Count"));
        }
    }
    if method == Method::POST && key.is_empty() && query.contains_key("delete") {
        observations.push(("DeleteRequests", 1.0, "Count"));
    }
    if !body.is_empty() || *method == Method::PUT || *method == Method::POST {
        observations.push(("BytesUploaded", body.len() as f64, "Bytes"));
    }
    let downloaded = if method == Method::HEAD {
        0
    } else {
        response.body().size_hint().exact().unwrap_or(0)
    };
    if downloaded > 0 {
        observations.push(("BytesDownloaded", downloaded as f64, "Bytes"));
    }
    emit(
        db,
        ctx,
        bucket,
        region,
        key,
        query,
        config,
        &observations,
        before,
    )
}
#[allow(clippy::too_many_arguments)]
fn emit(
    db: &Connection,
    ctx: &Context,
    bucket: &str,
    region: &str,
    key: &str,
    query: &BTreeMap<String, String>,
    config: &Value,
    observations: &[(&str, f64, &str)],
    before: Option<&str>,
) -> Result<(), Error> {
    let mut object_tags = BTreeMap::new();
    if !key.is_empty() && needs_tags(config) {
        let raw = match before {
            Some(value) => value.to_owned(),
            None => tags(db, bucket, key, query)?,
        };
        let document = xml(raw.as_bytes())?;
        for tag in document
            .descendants()
            .filter(|node| node.has_tag_name("Tag"))
        {
            object_tags.insert(
                child_text(tag, "Key").unwrap_or_default().to_owned(),
                child_text(tag, "Value").unwrap_or_default().to_owned(),
            );
        }
    }
    let timestamp = chrono::Utc::now().timestamp_millis() as f64 / 1000.0;
    let mut data = Vec::new();
    for (id, configuration) in config["metrics"].as_object().unwrap() {
        if !matches(&configuration["Filter"], key, &object_tags) {
            continue;
        }
        for (name, value, unit) in observations {
            data.push(json!({"MetricName":name,"Dimensions":[{"Name":"BucketName","Value":bucket},{"Name":"FilterId","Value":id}],"Timestamp":timestamp,"Unit":unit,"Value":value}));
        }
    }
    let ctx = Context {
        region: region.to_owned(),
        ..ctx.clone()
    };
    for chunk in data.chunks(1000) {
        crate::service_metrics::enqueue(
            db,
            &ctx,
            &json!({"Namespace":"AWS/S3","MetricData":chunk}),
        )?;
    }
    Ok(())
}

pub(super) fn copied(db: &Connection, ctx: &Context, headers: &HeaderMap) -> Result<(), Error> {
    let (bucket, key, version) = copy_location(headers)?;
    let (region, raw): (String, Option<String>) = db.query_row(
        "SELECT region,json_extract(configuration,'$.metrics') FROM s3_buckets WHERE name=?1",
        [&bucket],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    let Some(raw) = raw else { return Ok(()) };
    let config = json!({"metrics":serde_json::from_str::<Value>(&raw)?});
    if !enabled(&config) {
        return Ok(());
    }
    let mut query = BTreeMap::new();
    if let Some(version) = version {
        query.insert("versionId".into(), version);
    }
    // AWS counts the source of a successful CopyObject/UploadPartCopy as a GET.
    emit(
        db,
        ctx,
        &bucket,
        &region,
        &key,
        &query,
        &config,
        &[("GetRequests", 1.0, "Count")],
        None,
    )
}

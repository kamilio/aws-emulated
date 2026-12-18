use super::*;

pub(super) fn validate(
    db: &Connection,
    ctx: &Context,
    kind: &str,
    parent: &str,
    value: &mut Value,
    input: &Value,
    create: bool,
) -> Result<(), Error> {
    match kind {
        "portalproducts" => {
            fields(
                input,
                if create {
                    &["displayName", "description", "tags"]
                } else {
                    &["displayName", "description", "displayOrder"]
                },
            )?;
            text_field(value, "displayName", 1, 255, true)?;
            text_field(value, "description", 0, 1024, false)?;
            if value.get("description").is_none() {
                value["description"] = json!("");
            }
            if value.get("displayOrder").is_none() {
                value["displayOrder"] = json!({"contents":[],"productPageArns":[]});
            }
            if let Some(order) = input.get("displayOrder") {
                fields(order, &["contents", "productPageArns", "overviewPageArn"])?;
                let product = required(value, "portalProductId")?;
                let pages = super::list(db, ctx, "productpages", product)?;
                let endpoints = super::list(db, ctx, "productrestendpointpages", product)?;
                let check =
                    |arn: &Value, rows: &[(String, Value)], field: &str| -> Result<(), Error> {
                        if arn.as_str().is_none()
                            || !rows.iter().any(|(_, page)| page.get(field) == Some(arn))
                        {
                            return Err(invalid(
                                "Display order references a page outside this portal product",
                            ));
                        }
                        Ok(())
                    };
                if let Some(arn) = order.get("overviewPageArn") {
                    check(arn, &pages, "productPageArn")?;
                }
                if let Some(arns) = order.get("productPageArns") {
                    for arn in arns
                        .as_array()
                        .ok_or_else(|| invalid("productPageArns must be an array"))?
                    {
                        check(arn, &pages, "productPageArn")?;
                    }
                }
                if let Some(sections) = order.get("contents") {
                    for section in sections
                        .as_array()
                        .ok_or_else(|| invalid("contents must be an array"))?
                    {
                        fields(section, &["sectionName", "productRestEndpointPageArns"])?;
                        if !section["sectionName"].is_string() {
                            return Err(invalid("sectionName is required"));
                        }
                        for arn in section["productRestEndpointPageArns"]
                            .as_array()
                            .ok_or_else(|| {
                                invalid("productRestEndpointPageArns must be an array")
                            })?
                        {
                            check(arn, &endpoints, "productRestEndpointPageArn")?;
                        }
                    }
                }
            }
        }
        "productpages" => {
            fields(input, &["displayContent"])?;
            let content = &value["displayContent"];
            fields(content, &["title", "body"])?;
            text_field(content, "title", 1, 255, true)?;
            text_field(content, "body", 1, 32768, true)?;
        }
        "productrestendpointpages" => {
            fields(
                input,
                if create {
                    &["restEndpointIdentifier", "displayContent", "tryItState"]
                } else {
                    &["displayContent", "tryItState"]
                },
            )?;
            fields(&value["restEndpointIdentifier"], &["identifierParts"])?;
            let parts = &value["restEndpointIdentifier"]["identifierParts"];
            fields(parts, &["restApiId", "stage", "path", "method"])?;
            for (key, max) in [
                ("restApiId", 50),
                ("stage", 128),
                ("path", 4096),
                ("method", 20),
            ] {
                text_field(parts, key, 1, max, true)?;
            }
            if !parts["path"].as_str().unwrap().starts_with('/') {
                return Err(invalid("path must start with /"));
            }
            if value.get("tryItState").is_none() {
                value["tryItState"] = json!("ENABLED");
            }
            if !matches!(value["tryItState"].as_str(), Some("ENABLED" | "DISABLED")) {
                return Err(invalid("Invalid tryItState"));
            }
            if create
                && super::list(db, ctx, kind, parent)?.iter().any(|(_, page)| {
                    page["restEndpointIdentifier"] == value["restEndpointIdentifier"]
                })
            {
                return Err(conflict(
                    "REST endpoint already exists in this portal product",
                ));
            }
            if let Some(content) = input.get("displayContent") {
                fields(content, &["none", "overrides"])?;
                if content.get("none").is_some() == content.get("overrides").is_some() {
                    return Err(invalid(
                        "displayContent must contain exactly one of none or overrides",
                    ));
                }
                if let Some(none) = content.get("none") {
                    fields(none, &[])?;
                }
                if let Some(overrides) = content.get("overrides") {
                    fields(overrides, &["body", "endpoint", "operationName"])?;
                    for (key, max) in [("body", 32768), ("endpoint", 1024), ("operationName", 255)]
                    {
                        text_field(overrides, key, 1, max, false)?;
                    }
                }
                value["_displayOverrides"] = content.get("overrides").cloned().unwrap_or(json!({}));
            }
            let parts = &value["restEndpointIdentifier"]["identifierParts"];
            let api = required(parts, "restApiId")?;
            let stage = required(parts, "stage")?;
            let path = required(parts, "path")?;
            let endpoint = format!(
                "https://{api}.execute-api.{}.amazonaws.com/{stage}{path}",
                ctx.region
            );
            let method = required(parts, "method")?;
            let mut display = json!({"endpoint": endpoint});
            let tables: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='rest_gateway_apis')", [], |row| row.get(0))?;
            let snapshot: Option<String> = if tables {
                db.query_row(
                    "SELECT d.snapshot FROM rest_gateway_apis a JOIN rest_gateway_resources s ON s.api=a.id AND s.kind='stages' AND s.id=?4 JOIN rest_gateway_resources d ON d.api=a.id AND d.kind='deployments' AND d.id=json_extract(s.document,'$.deploymentId') WHERE a.id=?1 AND a.account=?2 AND a.region=?3",
                    params![api, ctx.account, ctx.region, stage], |row| row.get(0),
                ).optional()?.flatten()
            } else {
                None
            };
            let snapshot: Value = snapshot
                .as_deref()
                .map(serde_json::from_str)
                .transpose()?
                .unwrap_or(Value::Null);
            let operation = snapshot["resources"]
                .as_array()
                .and_then(|nodes| nodes.iter().find(|node| node["path"] == path))
                .and_then(|node| node["resourceMethods"].get(method));
            let available = operation.is_some();
            if let Some(name) = operation.and_then(|operation| operation.get("operationName")) {
                display["operationName"] = name.clone();
            }
            value["rawDisplayContent"] = json!(display.to_string());
            if let Some(overrides) = value.get("_displayOverrides") {
                control::merge(&mut display, overrides);
            }
            value["displayContent"] = display;
            value["status"] = json!(if available { "AVAILABLE" } else { "FAILED" });
            if available {
                value.as_object_mut().unwrap().remove("statusException");
            } else {
                value["statusException"] = json!({"exception":"NotFoundException","message":"The referenced REST API endpoint could not be found in the deployed stage"});
            }
        }
        _ => return Err(invalid("Unknown portal product resource")),
    }
    Ok(())
}

pub(super) fn project(kind: &str, value: &mut Value, list: bool, get: bool) {
    if kind == "productpages" && list {
        value["pageTitle"] = value["displayContent"]["title"].clone();
        value.as_object_mut().unwrap().remove("displayContent");
    }
    if kind == "portalproducts" && list {
        value.as_object_mut().unwrap().remove("displayOrder");
    }
    if kind == "productrestendpointpages" {
        if list {
            value["endpoint"] = value["displayContent"]["endpoint"].clone();
            if let Some(name) = value["displayContent"].get("operationName").cloned() {
                value["operationName"] = name;
            }
            value.as_object_mut().unwrap().remove("displayContent");
        }
        if list || !get {
            value.as_object_mut().unwrap().remove("rawDisplayContent");
        }
    }
    value
        .as_object_mut()
        .unwrap()
        .retain(|key, _| !key.starts_with('_'));
}

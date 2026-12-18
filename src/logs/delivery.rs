//! Vended-log delivery configuration. CloudFront and EventBridge consume these bindings locally.
use super::*;
mod templates;
mod validation;

const SOURCE: &str = "delivery-source";
const DESTINATION: &str = "delivery-destination";
const POLICY: &str = "delivery-destination-policy";
const DELIVERY: &str = "delivery";

pub(super) fn arn(ctx: &Context, kind: &str, name: &str) -> String {
    format!(
        "arn:{}:logs:{}:{}:{kind}:{name}",
        ctx.partition(),
        ctx.region,
        ctx.account
    )
}
fn arn_parts(value: &str) -> Option<Vec<&str>> {
    let parts: Vec<_> = value.splitn(6, ':').collect();
    (parts.len() == 6 && parts[0] == "arn").then_some(parts)
}
pub(super) fn is_resource(value: &str) -> bool {
    arn_parts(value).is_some_and(|p| {
        p[2] == "logs"
            && p[5]
                .split_once(':')
                .is_some_and(|(kind, _)| matches!(kind, SOURCE | DESTINATION | DELIVERY))
    })
}
fn resource<'a>(ctx: &Context, value: &'a str) -> Option<(&'a str, &'a str)> {
    let parts = arn_parts(value)?;
    if parts[1] != ctx.partition()
        || parts[2] != "logs"
        || parts[3] != ctx.region
        || parts[4] != ctx.account
    {
        return None;
    }
    let (kind, name) = parts[5].split_once(':')?;
    matches!(kind, SOURCE | DESTINATION | DELIVERY).then_some((kind, name))
}
fn missing(kind: &str) -> Error {
    let what = match kind {
        SOURCE => "Delivery Source",
        DESTINATION => "Delivery Destination",
        POLICY => "Delivery Destination Policy",
        _ => "Delivery",
    };
    Error::new(
        "ResourceNotFoundException",
        format!("Requested {what} does not exist in this account."),
    )
}
fn validation(message: impl Into<String>) -> Error {
    Error::new("ValidationException", message)
}
fn conflict(message: impl Into<String>) -> Error {
    Error::new("ConflictException", message)
}
fn get(db: &Connection, ctx: &Context, kind: &str, name: &str) -> Result<Value, Error> {
    let raw: Option<String> = db.query_row(
        "SELECT document FROM logs_delivery_resources WHERE account=?1 AND region=?2 AND kind=?3 AND name=?4",
        params![ctx.account, ctx.region, kind, name], |r| r.get(0)).optional()?;
    Ok(serde_json::from_str(&raw.ok_or_else(|| missing(kind))?)?)
}
pub(super) fn tags(db: &Connection, ctx: &Context, value: &str) -> Result<Value, Error> {
    let Some((kind, name)) = resource(ctx, value) else {
        return Ok(json!({}));
    };
    let raw: Option<String> = db.query_row(
        "SELECT tags FROM logs_delivery_resources WHERE account=?1 AND region=?2 AND kind=?3 AND name=?4",
        params![ctx.account, ctx.region, kind, name], |r| r.get(0)).optional()?;
    Ok(serde_json::from_str(raw.as_deref().unwrap_or("{}"))?)
}
fn put(
    db: &Connection,
    ctx: &Context,
    kind: &str,
    name: &str,
    document: &Value,
    input: &Value,
) -> Result<(), Error> {
    // Omitted/null tags preserve the previous tags; explicit tags replace them.
    let tags = input
        .get("tags")
        .filter(|v| !v.is_null())
        .map(Value::to_string);
    db.execute("INSERT INTO logs_delivery_resources(account,region,kind,name,document,tags) VALUES(?1,?2,?3,?4,?5,COALESCE(?6,'{}')) ON CONFLICT(account,region,kind,name) DO UPDATE SET document=excluded.document,tags=COALESCE(?6,logs_delivery_resources.tags)",
        params![ctx.account,ctx.region,kind,name,document.to_string(),tags])?;
    Ok(())
}

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    validation::check(action, input)?;
    match action {
        "PutDeliverySource" => {
            let name = input["name"].as_str().expect("validated name");
            let source = input["resourceArn"].as_str().expect("validated ARN");
            let parts = arn_parts(source).ok_or_else(|| {
                validation("resourceArn must be the ARN of the resource that sends the logs.")
            })?;
            let mut doc = json!({"name":name,"arn":arn(ctx,SOURCE,name),"resourceArns":[source],"service":parts[2],"logType":input["logType"]});
            if input["deliverySourceConfiguration"]
                .as_object()
                .is_some_and(|v| !v.is_empty())
            {
                doc["deliverySourceConfiguration"] = input["deliverySourceConfiguration"].clone();
            }
            put(db, ctx, SOURCE, name, &doc, input)?;
            Ok(json!({"deliverySource":doc}))
        }
        "PutDeliveryDestination" => {
            let name = input["name"].as_str().expect("validated name");
            let target =
                input["deliveryDestinationConfiguration"]["destinationResourceArn"].as_str();
            let requested = input["deliveryDestinationType"].as_str();
            let kind = match target.filter(|v| !v.trim().is_empty()) {
                None if requested == Some("XRAY") => "XRAY",
                None => {
                    return Err(validation(
                        "deliveryDestinationConfiguration is required unless deliveryDestinationType is XRAY.",
                    ));
                }
                Some(value) => {
                    let parts = arn_parts(value)
                        .ok_or_else(|| validation("destinationResourceArn must be an ARN."))?;
                    let kind = match parts[2] {
                        "logs" => "CWL",
                        "s3" => "S3",
                        "firehose" => "FH",
                        _ => {
                            return Err(validation(
                                "destinationResourceArn must be a log group, an S3 bucket or a Firehose delivery stream.",
                            ));
                        }
                    };
                    if requested.is_some_and(|v| v != kind) {
                        return Err(validation(format!(
                            "deliveryDestinationType {} does not match the destination resource.",
                            requested.unwrap()
                        )));
                    }
                    kind
                }
            };
            let mut doc =
                json!({"name":name,"arn":arn(ctx,DESTINATION,name),"deliveryDestinationType":kind});
            if let Some(role) = input["roleArn"].as_str() {
                if kind != "XRAY" {
                    return Err(validation("roleArn is only supported for X-Ray delivery destinations."));
                }
                let prefix = format!("arn:{}:iam::{}:role/", ctx.partition(), ctx.account);
                if !role.strip_prefix(&prefix).is_some_and(|name| !name.is_empty()) {
                    return Err(validation("Expected a role ARN in the destination account."));
                }
                doc["roleArn"] = json!(role);
            }
            if let Some(target) = target {
                doc["deliveryDestinationConfiguration"] = json!({"destinationResourceArn":target});
            }
            if !input["outputFormat"].is_null() {
                doc["outputFormat"] = input["outputFormat"].clone();
            }
            put(db, ctx, DESTINATION, name, &doc, input)?;
            Ok(json!({"deliveryDestination":doc}))
        }
        "PutDeliveryDestinationPolicy" | "GetDeliveryDestinationPolicy" | "DeleteDeliveryDestinationPolicy" => {
            let name = required(input, "deliveryDestinationName")?;
            get(db, ctx, DESTINATION, name)?;
            if action == "DeleteDeliveryDestinationPolicy" {
                get(db, ctx, POLICY, name)?;
                db.execute("DELETE FROM logs_delivery_resources WHERE account=?1 AND region=?2 AND kind=?3 AND name=?4",
                    params![ctx.account,ctx.region,POLICY,name])?;
                return Ok(json!({}));
            }
            if action == "GetDeliveryDestinationPolicy" {
                return Ok(json!({"policy":get(db, ctx, POLICY, name)?}));
            }
            let raw = required(input, "deliveryDestinationPolicy")?;
            validation::policy(raw)?;
            let doc = json!({"deliveryDestinationPolicy":raw});
            put(db, ctx, POLICY, name, &doc, &json!({}))?;
            Ok(json!({"policy":doc}))
        }
        "DescribeConfigurationTemplates" => templates::describe(ctx,input),
        "CreateDelivery" => create(db, ctx, input),
        "UpdateDeliveryConfiguration" => {
            let id = input["id"].as_str().expect("validated id");
            let mut doc = get(db, ctx, DELIVERY, id)?;
            if doc["deliveryDestinationType"] == "S3"
                && let Some(suffix) = input["s3DeliveryConfiguration"]["suffixPath"].as_str()
            {
                let source = get(db, ctx, SOURCE, required(&doc, "deliverySourceName")?)?;
                templates::check_suffix(&source, suffix)?;
            }
            configure(&mut doc, input);
            put(db, ctx, DELIVERY, id, &doc, &json!({}))?;
            Ok(json!({}))
        }
        "GetDeliverySource" | "GetDeliveryDestination" | "GetDelivery" => {
            let (kind, field, wrapper) = match action {
                "GetDeliverySource" => (SOURCE, "name", "deliverySource"),
                "GetDeliveryDestination" => (DESTINATION, "name", "deliveryDestination"),
                _ => (DELIVERY, "id", "delivery"),
            };
            Ok(json!({wrapper:get(db,ctx,kind,input[field].as_str().expect("validated name"))?}))
        }
        "DeleteDeliverySource" | "DeleteDeliveryDestination" | "DeleteDelivery" => {
            let (kind, field) = match action {
                "DeleteDeliverySource" => (SOURCE, "name"),
                "DeleteDeliveryDestination" => (DESTINATION, "name"),
                _ => (DELIVERY, "id"),
            };
            let name = input[field].as_str().expect("validated name");
            get(db, ctx, kind, name)?;
            if kind != DELIVERY {
                let in_use: bool = if kind == SOURCE {
                    db.query_row("SELECT EXISTS(SELECT 1 FROM logs_delivery_resources WHERE kind='delivery'
                        AND account=?1 AND region=?2 AND json_extract(document,'$.deliverySourceName')=?3)",
                        params![ctx.account,ctx.region,name], |r| r.get(0))?
                } else {
                    db.query_row("SELECT EXISTS(SELECT 1 FROM logs_delivery_resources WHERE kind='delivery'
                        AND json_extract(document,'$.deliveryDestinationArn')=?1)",
                        [arn(ctx,kind,name)], |r| r.get(0))?
                };
                if in_use {
                    let what = if kind == SOURCE {
                        "source"
                    } else {
                        "destination"
                    };
                    return Err(conflict(format!(
                        "Delivery {what} {name} is used by a delivery; delete the delivery first."
                    )));
                }
            }
            db.execute("DELETE FROM logs_delivery_resources WHERE account=?1 AND region=?2 AND name=?4 AND (kind=?3 OR (?3=?5 AND kind=?6))",params![ctx.account,ctx.region,kind,name,DESTINATION,POLICY])?;
            Ok(json!({}))
        }
        "DescribeDeliverySources" | "DescribeDeliveryDestinations" | "DescribeDeliveries" => {
            describe(db, ctx, action, input)
        }
        "TagResource" | "UntagResource" | "ListTagsForResource" => tag(db, ctx, action, input),
        _ => Err(Error::unsupported(action)),
    }
}
fn create(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let name = input["deliverySourceName"]
        .as_str()
        .expect("validated name");
    let source = get(db, ctx, SOURCE, name)?;
    let destination_arn = input["deliveryDestinationArn"]
        .as_str()
        .expect("validated ARN");
    let account = arn_parts(destination_arn).filter(|parts| parts[4].len() == 12 && parts[4].bytes().all(|b| b.is_ascii_digit()))
        .ok_or_else(|| missing(DESTINATION))?[4];
    let owner = Context { account: account.into(), ..ctx.clone() };
    let (kind, destination_name) = resource(&owner, destination_arn)
        .filter(|(kind, _)| *kind == DESTINATION)
        .ok_or_else(|| missing(DESTINATION))?;
    let destination = get(db, &owner, kind, destination_name)?;
    if account != ctx.account {
        let denied = || Error::new("AccessDeniedException", "Destination policy does not allow logs:CreateDelivery");
        let doc = get(db, &owner, POLICY, destination_name).map_err(|e| if e.code == "ResourceNotFoundException" { denied() } else { e })?;
        let policy = serde_json::from_str(required(&doc, "deliveryDestinationPolicy")?)?;
        if !authorization::allows_delivery(db, ctx, account, destination_arn, &policy)? {
            return Err(denied());
        }
    }
    let taken: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM logs_delivery_resources WHERE account=?1 AND region=?2 AND kind='delivery' AND json_extract(document,'$.deliverySourceName')=?3 AND json_extract(document,'$.deliveryDestinationArn')=?4)",params![ctx.account,ctx.region,name,destination_arn],|r|r.get(0))?;
    if taken {
        return Err(conflict(format!(
            "A delivery from {name} to {destination_name} already exists."
        )));
    }
    let id = loop {
        let id = uuid::Uuid::new_v4().simple().to_string()[..16].to_owned();
        let exists: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM logs_delivery_resources WHERE account=?1 AND region=?2 AND kind='delivery' AND name=?3)",params![ctx.account,ctx.region,id],|r|r.get(0))?;
        if !exists {
            break id;
        }
    };
    let mut doc = json!({"id":id,"arn":arn(ctx,DELIVERY,&id),"deliverySourceName":name,"deliveryDestinationArn":destination_arn,"deliveryDestinationType":destination["deliveryDestinationType"]});
    templates::apply(ctx, &source, &destination, &mut doc)?;
    if doc["deliveryDestinationType"] == "S3"
        && let Some(suffix) = input["s3DeliveryConfiguration"]["suffixPath"].as_str()
    {
        templates::check_suffix(&source, suffix)?;
    }
    configure(&mut doc, input);
    put(db, ctx, DELIVERY, &id, &doc, input)?;
    Ok(json!({"delivery":doc}))
}
fn configure(doc: &mut Value, input: &Value) {
    for field in ["recordFields", "fieldDelimiter"] {
        if !input[field].is_null() {
            if input[field].as_array().is_some_and(Vec::is_empty) || input[field] == "" {
                doc.as_object_mut().expect("document").remove(field);
            } else {
                doc[field] = input[field].clone();
            }
        }
    }
    for field in ["enableHiveCompatiblePath", "suffixPath"] {
        if !input["s3DeliveryConfiguration"][field].is_null() {
            if doc["s3DeliveryConfiguration"].is_null() {
                doc["s3DeliveryConfiguration"] = json!({});
            }
            doc["s3DeliveryConfiguration"][field] = input["s3DeliveryConfiguration"][field].clone();
        }
    }
}
fn describe(db: &Connection, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    let (kind, member, filter) = match action {
        "DescribeDeliverySources" => (SOURCE, "deliverySources", "resourceArns"),
        "DescribeDeliveryDestinations" => (DESTINATION, "deliveryDestinations", "names"),
        _ => (DELIVERY, "deliveries", "deliverySourceNames"),
    };
    let mut normalized = input.clone();
    normalized
        .as_object_mut()
        .expect("validated input")
        .retain(|_, value| !value.is_null());
    let input = &normalized;
    let scope = scope(ctx, action, input, ctx.partition());
    let cursor = token(input, &scope).map_err(|_| validation("Invalid Next Token."))?;
    let after = match &cursor {
        Some(cursor) => cursor["key"]
            .as_str()
            .ok_or_else(|| validation("Invalid Next Token."))?,
        None => "",
    };
    let maximum = input["limit"].as_u64().unwrap_or(50) as usize;
    let mut statement = db.prepare("SELECT name,document FROM logs_delivery_resources WHERE account=?1 AND region=?2 AND kind=?3 AND name>?4 ORDER BY name")?;
    let rows = statement.query_map(params![ctx.account, ctx.region, kind, after], |r| {
        Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
    })?;
    let mut items = Vec::new();
    let mut last = String::new();
    let mut next = None;
    for row in rows {
        let (name, raw) = row?;
        let mut doc: Value = serde_json::from_str(&raw)?;
        if let Some(filters) = input[filter].as_array() {
            let matches = match kind {
                SOURCE => doc["resourceArns"]
                    .as_array()
                    .is_some_and(|v| v.iter().any(|v| filters.contains(v))),
                DESTINATION => filters.contains(&doc["name"]),
                _ => filters.contains(&doc["deliverySourceName"]),
            };
            if !matches {
                continue;
            }
        }
        if items.len() == maximum {
            next = Some(encode(&scope, json!({"key":last})));
            break;
        }
        if kind == DELIVERY {
            for field in ["recordFields", "fieldDelimiter", "s3DeliveryConfiguration"] {
                doc.as_object_mut().expect("document").remove(field);
            }
        }
        items.push(doc);
        last = name;
    }
    let mut response = json!({member:items});
    if let Some(next) = next {
        response["nextToken"] = json!(next);
    }
    Ok(response)
}
fn tag(db: &Connection, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    let value = input["resourceArn"]
        .as_str()
        .ok_or_else(|| validation("Invalid resourceArn"))?;
    let (kind, name) = resource(ctx, value).ok_or_else(|| validation("Invalid resourceArn"))?;
    get(db, ctx, kind, name)?;
    let mut tags = tags(db, ctx, value)?;
    if action == "ListTagsForResource" {
        return Ok(json!({"tags":tags}));
    }
    if action == "TagResource" {
        validation::tags(&input["tags"])?;
        for (key, value) in input["tags"].as_object().expect("validated tags") {
            tags[key] = value.clone();
        }
        if tags.as_object().expect("tags").len() > 50 {
            return Err(validation("A resource can have at most 50 tags."));
        }
    } else {
        validation::tag_keys(&input["tagKeys"])?;
        for key in input["tagKeys"].as_array().expect("validated keys") {
            tags.as_object_mut()
                .expect("tags")
                .remove(key.as_str().expect("validated key"));
        }
    }
    db.execute("UPDATE logs_delivery_resources SET tags=?5 WHERE account=?1 AND region=?2 AND kind=?3 AND name=?4",params![ctx.account,ctx.region,kind,name,tags.to_string()])?;
    Ok(json!({}))
}

pub(super) fn targets(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Option<Vec<String>>, Error> {
    let name = input["name"].as_str().unwrap_or_default();
    let id = input["id"].as_str().unwrap_or_default();
    let resources = match action {
        "PutDeliverySource" | "GetDeliverySource" => vec![arn(ctx, SOURCE, name)],
        "PutDeliveryDestination" | "GetDeliveryDestination" | "DeleteDeliveryDestination" => {
            vec![arn(ctx, DESTINATION, name)]
        }
        "PutDeliveryDestinationPolicy" | "GetDeliveryDestinationPolicy" | "DeleteDeliveryDestinationPolicy" =>
            vec![arn(ctx, DESTINATION, input["deliveryDestinationName"].as_str().unwrap_or_default())],
        // AWS's service reference authorizes source deletion on its delivery destinations.
        "DeleteDeliverySource" => {
            let mut statement = db.prepare("SELECT DISTINCT json_extract(document,'$.deliveryDestinationArn') FROM logs_delivery_resources WHERE account=?1 AND region=?2 AND kind='delivery' AND json_extract(document,'$.deliverySourceName')=?3")?;
            let resources = statement
                .query_map(params![ctx.account, ctx.region, name], |r| {
                    r.get::<_, String>(0)
                })?
                .collect::<Result<Vec<_>, _>>()?;
            if resources.is_empty() {
                vec!["*".into()]
            } else {
                resources
            }
        }
        "CreateDelivery" => vec![
            arn(ctx, DELIVERY, "*"),
            arn(
                ctx,
                SOURCE,
                input["deliverySourceName"].as_str().unwrap_or_default(),
            ),
            input["deliveryDestinationArn"]
                .as_str()
                .unwrap_or_default()
                .into(),
        ],
        "GetDelivery" | "DeleteDelivery" | "UpdateDeliveryConfiguration" => {
            let exists: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM logs_delivery_resources WHERE account=?1 AND region=?2 AND kind='delivery' AND name=?3)",params![ctx.account,ctx.region,id],|r|r.get(0))?;
            vec![arn(ctx, DELIVERY, if exists { id } else { "*" })]
        }
        "DescribeDeliverySources" | "DescribeDeliveryDestinations" | "DescribeDeliveries" => {
            vec!["*".into()]
        }
        "TagResource" | "UntagResource" | "ListTagsForResource"
            if input["resourceArn"].as_str().is_some_and(is_resource) =>
        {
            vec![input["resourceArn"].as_str().expect("ARN").into()]
        }
        _ => return Ok(None),
    };
    Ok(Some(resources))
}

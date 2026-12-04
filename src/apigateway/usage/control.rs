use super::*;

pub(in crate::apigateway) fn dispatch(
    db: &Connection,
    ctx: &Context,
    method: &Method,
    uri: &Uri,
    parts: &[&str],
    input: &Value,
) -> Result<(StatusCode, Value), Error> {
    let kind = parts[0];
    let q = query(uri);
    if parts.len() == 1 {
        return match *method {
            Method::POST => {
                let value = if kind == "apikeys" {
                    create_key(db, ctx, input)?
                } else {
                    create_plan(db, ctx, input)?
                };
                Ok((StatusCode::CREATED, value))
            }
            Method::GET => {
                let include = flag(&q, "includeValues")?;
                let mut values = all(db, ctx, kind)?;
                if kind == "apikeys" {
                    values.retain(|v| {
                        q.get("name")
                            .is_none_or(|name| v["name"].as_str().is_some_and(|s| s.contains(name)))
                            && q.get("customerId").is_none_or(|id| v["customerId"] == *id)
                    });
                    for value in &mut values {
                        if !include {
                            value.as_object_mut().expect("key").remove("value");
                        }
                    }
                } else if let Some(key) = q.get("keyId") {
                    load(db, ctx, "apikeys", key)?;
                    let mut selected = Vec::new();
                    for value in values {
                        if linked(db, ctx, required(&value, "id")?)?.contains(key) {
                            selected.push(value);
                        }
                    }
                    values = selected;
                }
                Ok((StatusCode::OK, page(ctx, uri, values)?))
            }
            _ => Err(Error::unsupported("Usage plan operation")),
        };
    }
    let identifier = parts[1];
    let mut value = load(db, ctx, kind, identifier)?;
    if parts.len() == 2 {
        return match *method {
            Method::GET => {
                if kind == "apikeys" && !flag(&q, "includeValue")? {
                    value.as_object_mut().expect("key").remove("value");
                }
                Ok((StatusCode::OK, value))
            }
            Method::DELETE => {
                db.execute(
                    "DELETE FROM rest_gateway_usage_resources WHERE id=?1 AND account=?2 AND region=?3",
                    params![identifier,ctx.account,ctx.region],
                )?;
                Ok((StatusCode::ACCEPTED, json!({})))
            }
            Method::PATCH => {
                if kind == "apikeys" {
                    patch_key(db, ctx, &mut value, input)?;
                } else {
                    patch_plan(&mut value, input)?;
                    validate_plan(db, ctx, &value)?;
                    overlap(db, ctx, &value, &linked(db, ctx, identifier)?)?;
                }
                save(db, ctx, kind, &value)?;
                Ok((StatusCode::OK, value))
            }
            _ => Err(Error::unsupported("Usage plan operation")),
        };
    }
    if kind != "usageplans" {
        return Err(missing());
    }
    if parts.len() == 3 && parts[2] == "usage" && *method == Method::GET {
        return Ok((StatusCode::OK, report(db, ctx, uri, &value)?));
    }
    if parts[2] != "keys" {
        return Err(missing());
    }
    if parts.len() == 3 {
        return match *method {
            Method::POST => {
                if input["keyType"] != "API_KEY" {
                    return Err(invalid("keyType must be API_KEY"));
                }
                Ok((
                    StatusCode::CREATED,
                    attach(db, ctx, &value, required(input, "keyId")?)?,
                ))
            }
            Method::GET => {
                let mut rows = Vec::new();
                for key in linked(db, ctx, identifier)? {
                    rows.push(plan_key(&load(db, ctx, "apikeys", &key)?));
                }
                if let Some(name) = q.get("name") {
                    rows.retain(|v| v["name"].as_str().is_some_and(|s| s.contains(name)));
                }
                Ok((StatusCode::OK, page(ctx, uri, rows)?))
            }
            _ => Err(Error::unsupported("Usage plan key operation")),
        };
    }
    let key = parts[3];
    association(db, ctx, identifier, key)?;
    if parts.len() == 5 && parts[4] == "usage" && *method == Method::PATCH {
        return Ok((StatusCode::OK, update(db, ctx, &value, key, input)?));
    }
    if parts.len() != 4 {
        return Err(missing());
    }
    match *method {
        Method::GET => Ok((StatusCode::OK, plan_key(&load(db, ctx, "apikeys", key)?))),
        Method::DELETE => {
            db.execute(
                "DELETE FROM rest_gateway_plan_keys WHERE plan=?1 AND key=?2 AND account=?3 AND region=?4",
                params![identifier, key,ctx.account,ctx.region],
            )?;
            Ok((StatusCode::ACCEPTED, json!({})))
        }
        _ => Err(Error::unsupported("Usage plan key operation")),
    }
}
pub(super) fn create_key(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let mut value = input.clone();
    if input
        .get("generateDistinctId")
        .is_some_and(|v| !v.is_boolean())
    {
        return Err(invalid("generateDistinctId must be a boolean"));
    }
    for key in ["name", "description", "customerId"] {
        if value.get(key).is_some_and(|v| !v.is_string()) {
            return Err(invalid(format!("Invalid {key}")));
        }
    }
    if value["name"]
        .as_str()
        .is_some_and(|s| s.chars().count() > 1024)
    {
        return Err(invalid("API key name exceeds 1024 characters"));
    }
    if value.get("value").is_none() {
        value["value"] = json!(uuid::Uuid::new_v4().simple().to_string());
    }
    let secret = required(&value, "value")?;
    if !(20..=128).contains(&secret.len()) || !secret.bytes().all(|b| b.is_ascii_alphanumeric()) {
        return Err(invalid(
            "API key value must be 20-128 alphanumeric characters",
        ));
    }
    if all(db, ctx, "apikeys")?
        .iter()
        .any(|v| v["value"] == secret)
    {
        return Err(conflict("API key value already exists"));
    }
    value["id"] = json!(if input["generateDistinctId"] == false {
        secret.to_owned()
    } else {
        id()
    });
    value
        .as_object_mut()
        .expect("key")
        .remove("generateDistinctId");
    value["enabled"] = input.get("enabled").cloned().unwrap_or(json!(false));
    if !value["enabled"].is_boolean() {
        return Err(invalid("enabled must be a boolean"));
    }
    value["tags"] = input.get("tags").cloned().unwrap_or(json!({}));
    validation::tags(&value["tags"])?;
    let mut stages = Vec::new();
    if let Some(input) = input.get("stageKeys") {
        for stage in input
            .as_array()
            .ok_or_else(|| invalid("Invalid stageKeys"))?
        {
            let aid = required(stage, "restApiId")?;
            let name = required(stage, "stageName")?;
            api(db, ctx, aid)?;
            resource(db, aid, "stages", name)?;
            stages.push(format!("{aid}/{name}"));
        }
    }
    stages.sort();
    stages.dedup();
    value["stageKeys"] = json!(stages);
    value["createdDate"] = now();
    value["lastUpdatedDate"] = value["createdDate"].clone();
    save(db, ctx, "apikeys", &value)?;
    Ok(value)
}
fn patch_key(
    db: &Connection,
    ctx: &Context,
    value: &mut Value,
    input: &Value,
) -> Result<(), Error> {
    for op in operations(input)? {
        let path = required(op, "path")?;
        if !matches!(op["op"].as_str(), Some("add" | "replace" | "remove")) {
            return Err(invalid("Unsupported API key patch operation"));
        }
        match path {
            "/name" | "/description" | "/customerId" if op["op"] == "replace" => {
                value[&path[1..]] = json!(op["value"].as_str().unwrap_or(""));
            }
            "/enabled" if op["op"] == "replace" => {
                value["enabled"] = json!(
                    required(op, "value")?
                        .parse::<bool>()
                        .map_err(|_| invalid("Invalid enabled value"))?
                );
            }
            "/stages" if op["op"] == "add" || op["op"] == "remove" => {
                let stage = required(op, "value")?;
                let (aid, name) = stage
                    .split_once('/')
                    .ok_or_else(|| invalid("Invalid stage"))?;
                let stages = value["stageKeys"].as_array_mut().expect("stageKeys");
                if op["op"] == "add" {
                    api(db, ctx, aid)?;
                    resource(db, aid, "stages", name)?;
                    if !stages.contains(&json!(stage)) {
                        stages.push(json!(stage));
                    }
                } else {
                    stages.retain(|v| v != stage);
                }
            }
            _ => return Err(invalid("Invalid API key patch path")),
        }
    }
    if value["name"]
        .as_str()
        .is_some_and(|s| s.chars().count() > 1024)
    {
        return Err(invalid("API key name exceeds 1024 characters"));
    }
    value["lastUpdatedDate"] = now();
    Ok(())
}
fn create_plan(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let mut value = input.clone();
    value["id"] = json!(id());
    value
        .as_object_mut()
        .expect("plan")
        .entry("apiStages")
        .or_insert(json!([]));
    value
        .as_object_mut()
        .expect("plan")
        .entry("tags")
        .or_insert(json!({}));
    normalize(&mut value);
    validate_plan(db, ctx, &value)?;
    save(db, ctx, "usageplans", &value)?;
    Ok(value)
}
fn normalize(value: &mut Value) {
    for stage in value["apiStages"].as_array_mut().into_iter().flatten() {
        for settings in stage
            .get_mut("throttle")
            .and_then(Value::as_object_mut)
            .into_iter()
            .flat_map(|v| v.values_mut())
        {
            if let Some(fields) = settings.as_object_mut() {
                fields.entry("rateLimit").or_insert(json!(0));
                fields.entry("burstLimit").or_insert(json!(0));
            }
        }
    }
    if let Some(q) = value.get_mut("quota").and_then(Value::as_object_mut) {
        q.entry("offset").or_insert(json!(0));
    }
    if let Some(t) = value.get_mut("throttle").and_then(Value::as_object_mut) {
        t.entry("rateLimit").or_insert(json!(0));
        t.entry("burstLimit").or_insert(json!(0));
    }
}
fn validate_plan(db: &Connection, ctx: &Context, value: &Value) -> Result<(), Error> {
    if required(value, "name")?.len() > 1024 {
        return Err(invalid("Usage plan name exceeds 1024 characters"));
    }
    if value.get("description").is_some_and(|v| !v.is_string()) {
        return Err(invalid("Invalid description"));
    }
    validation::tags(&value["tags"])?;
    if let Some(t) = value.get("throttle") {
        throttle(t)?;
    }
    if let Some(q) = value.get("quota")
        && (!q.is_object()
            || q["limit"]
                .as_i64()
                .is_none_or(|v| v < 0 || v > i32::MAX as i64)
            || q["offset"]
                .as_i64()
                .is_none_or(|v| v < 0 || v > i32::MAX as i64)
            || !matches!(q["period"].as_str(), Some("DAY" | "WEEK" | "MONTH")))
    {
        return Err(invalid("Invalid usage plan quota"));
    }
    let mut seen = std::collections::BTreeSet::new();
    for stage in value["apiStages"]
        .as_array()
        .ok_or_else(|| invalid("Invalid apiStages"))?
    {
        let aid = required(stage, "apiId")?;
        let name = required(stage, "stage")?;
        if !seen.insert((aid, name)) {
            return Err(conflict("Duplicate API stage"));
        }
        api(db, ctx, aid)?;
        resource(db, aid, "stages", name)?;
        if let Some(methods) = stage.get("throttle") {
            let methods = methods
                .as_object()
                .ok_or_else(|| invalid("Invalid stage throttle"))?;
            if !methods.is_empty() && value.get("throttle").is_none() {
                return Err(invalid("Method throttles require a usage plan throttle"));
            }
            for (path, settings) in methods {
                method_path(path)?;
                throttle(settings)?;
            }
        }
    }
    Ok(())
}
fn throttle(value: &Value) -> Result<(), Error> {
    if !value.is_object()
        || value["rateLimit"]
            .as_f64()
            .is_none_or(|v| !v.is_finite() || v < 0.0)
        || value["burstLimit"]
            .as_i64()
            .is_none_or(|v| v < 0 || v > i32::MAX as i64)
    {
        return Err(invalid("Invalid usage plan throttle"));
    }
    Ok(())
}
fn method_path(path: &str) -> Result<(), Error> {
    let (resource, method) = path
        .rsplit_once('/')
        .ok_or_else(|| invalid("Invalid method throttle path"))?;
    if !resource.starts_with('/') && !resource.is_empty() {
        return Err(invalid("Invalid method throttle resource"));
    }
    validation::verb(method)
}
fn operations(input: &Value) -> Result<&Vec<Value>, Error> {
    input["patchOperations"]
        .as_array()
        .ok_or_else(|| invalid("patchOperations must be an array"))
}
fn patch_plan(value: &mut Value, input: &Value) -> Result<(), Error> {
    for op in operations(input)? {
        let operation = required(op, "op")?;
        let path = required(op, "path")?;
        if !matches!(operation, "add" | "replace" | "remove") {
            return Err(invalid("Unsupported usage plan patch operation"));
        }
        if path == "/apiStages" && matches!(operation, "add" | "remove") {
            let spec = required(op, "value")?;
            let (api, stage) = spec
                .split_once(':')
                .ok_or_else(|| invalid("Invalid API stage"))?;
            let stages = value["apiStages"].as_array_mut().expect("stages");
            if operation == "add" {
                if stages
                    .iter()
                    .any(|s| s["apiId"] == api && s["stage"] == stage)
                {
                    return Err(conflict("API stage already associated"));
                }
                stages.push(json!({"apiId":api,"stage":stage}));
            } else {
                stages.retain(|s| s["apiId"] != api || s["stage"] != stage);
            }
            continue;
        }
        if let Some(path) = path.strip_prefix("/apiStages/") {
            let (spec, path) = path
                .split_once("/throttle")
                .ok_or_else(|| invalid("Invalid stage patch"))?;
            let (api, stage) = spec
                .split_once(':')
                .ok_or_else(|| invalid("Invalid stage patch"))?;
            let stage = value["apiStages"]
                .as_array_mut()
                .expect("stages")
                .iter_mut()
                .find(|s| s["apiId"] == api && s["stage"] == stage)
                .ok_or_else(|| invalid("Stage is not associated"))?;
            if path.is_empty() {
                if operation == "remove" {
                    stage.as_object_mut().expect("stage").remove("throttle");
                } else {
                    stage["throttle"] = serde_json::from_str(required(op, "value")?)
                        .map_err(|_| invalid("Invalid throttle JSON"))?;
                }
            } else {
                let path = path
                    .strip_prefix('/')
                    .ok_or_else(|| invalid("Invalid throttle path"))?
                    .replace("~1", "/")
                    .replace("~0", "~");
                if stage.get("throttle").is_none() {
                    stage["throttle"] = json!({});
                }
                if !stage["throttle"].is_object() {
                    return Err(invalid("Invalid throttle map"));
                }
                if operation == "remove" {
                    method_path(&path)?;
                    stage["throttle"]
                        .as_object_mut()
                        .ok_or_else(|| invalid("Invalid throttle"))?
                        .remove(&path);
                } else {
                    let (path, field) = path
                        .rsplit_once('/')
                        .ok_or_else(|| invalid("Invalid throttle path"))?;
                    method_path(path)?;
                    if stage["throttle"].get(path).is_none() {
                        stage["throttle"][path] = json!({"rateLimit":0,"burstLimit":0});
                    }
                    if !stage["throttle"][path].is_object() {
                        return Err(invalid("Invalid method throttle"));
                    }
                    stage["throttle"][path][field] = number(field, required(op, "value")?)?;
                }
            }
            continue;
        }
        let parts = path.trim_start_matches('/').split('/').collect::<Vec<_>>();
        match parts.as_slice() {
            ["name" | "description"] if operation == "replace" => {
                value[parts[0]] = json!(op["value"].as_str().unwrap_or(""));
            }
            ["quota" | "throttle"] if operation == "remove" => {
                value.as_object_mut().expect("plan").remove(parts[0]);
            }
            ["quota", "limit" | "offset" | "period"] | ["throttle", "rateLimit" | "burstLimit"]
                if operation != "remove" =>
            {
                if value.get(parts[0]).is_none() {
                    value[parts[0]] = json!({});
                }
                value[parts[0]][parts[1]] = if parts[1] == "period" {
                    json!(required(op, "value")?)
                } else {
                    number(parts[1], required(op, "value")?)?
                };
            }
            _ => return Err(invalid("Invalid usage plan patch path")),
        }
    }
    normalize(value);
    Ok(())
}
fn number(field: &str, text: &str) -> Result<Value, Error> {
    match field {
        "rateLimit" => text
            .parse::<f64>()
            .ok()
            .filter(|v| v.is_finite())
            .map(|v| json!(v))
            .ok_or_else(|| invalid("Invalid rate limit")),
        "burstLimit" | "limit" | "offset" => text
            .parse::<i64>()
            .map(|v| json!(v))
            .map_err(|_| invalid("Invalid integer limit")),
        _ => Err(invalid("Invalid throttle field")),
    }
}
pub(in crate::apigateway) fn tags(
    db: &Connection,
    ctx: &Context,
    method: &Method,
    uri: &Uri,
    input: &Value,
    kind: &str,
    identifier: &str,
) -> Result<(StatusCode, Value), Error> {
    let mut value = load(db, ctx, kind, identifier)?;
    match *method {
        Method::GET => return Ok((StatusCode::OK, json!({"tags":value["tags"]}))),
        Method::PUT => {
            validation::tags(&input["tags"])?;
            for (k, v) in input["tags"].as_object().expect("tags") {
                value["tags"][k] = v.clone();
            }
            validation::tags(&value["tags"])?;
        }
        Method::DELETE => {
            for (_, k) in url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
                .filter(|(k, _)| k == "tagKeys")
            {
                value["tags"]
                    .as_object_mut()
                    .expect("tags")
                    .remove(k.as_ref());
            }
        }
        _ => return Err(Error::unsupported("Usage plan tags")),
    }
    save(db, ctx, kind, &value)?;
    Ok((StatusCode::NO_CONTENT, json!({})))
}

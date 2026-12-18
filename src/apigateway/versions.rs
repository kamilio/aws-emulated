use super::*;

const KIND: &str = "documentationversions";

pub(super) fn check_stage(db: &Connection, aid: &str, stage: &Value) -> Result<(), Error> {
    if let Some(version) = stage["documentationVersion"].as_str() {
        resource(db, aid, KIND, version)?;
    }
    Ok(())
}

pub(super) fn export(db: &Connection, aid: &str, version: &str) -> Result<Value, Error> {
    let raw: String = db
        .query_row(
            "SELECT snapshot FROM rest_gateway_resources WHERE api=?1 AND kind=?2 AND id=?3",
            params![aid, KIND, version],
            |r| r.get(0),
        )
        .optional()?
        .ok_or_else(missing)?;
    Ok(serde_json::from_str(&raw)?)
}

pub(super) fn control(
    db: &Connection,
    ctx: &Context,
    aid: &str,
    method: &Method,
    uri: &Uri,
    p: &[&str],
    input: &Value,
) -> Result<(StatusCode, Value), Error> {
    if p.len() == 4 {
        if *method == Method::GET {
            return Ok((
                StatusCode::OK,
                page_by(ctx, uri, resources(db, aid, KIND)?, "version")?,
            ));
        }
        if *method != Method::POST {
            return Err(missing());
        }
        let version = required(input, "documentationVersion")?;
        if version.contains('/') || version.trim().is_empty() {
            return Err(invalid("Invalid documentation version"));
        }
        let mut value = json!({"version":version,"createdDate":now()});
        if let Some(description) = input.get("description") {
            value["description"] = description.clone();
        }
        let mut parts = resources(db, aid, "documentationparts")?;
        for part in &mut parts {
            part.as_object_mut()
                .expect("documentation part")
                .remove("id");
            part["properties"] = serde_json::from_str(required(part, "properties")?)?;
        }
        let snapshot = json!({"version":version,"documentationParts":parts});
        if db.execute("INSERT INTO rest_gateway_resources(api,kind,id,document,snapshot) VALUES(?1,?2,?3,?4,?5) ON CONFLICT(api,kind,id) DO NOTHING",
            params![aid,KIND,version,value.to_string(),snapshot.to_string()])?==0 {
            return Err(conflict("Documentation version already exists"));
        }
        if let Some(name) = input["stageName"].as_str() {
            let mut stage = resource(db, aid, "stages", name)?;
            stage["documentationVersion"] = json!(version);
            stage["lastUpdatedDate"] = now();
            save(db, aid, "stages", name, &stage)?;
        }
        return Ok((StatusCode::CREATED, value));
    }
    if p.len() != 5 {
        return Err(missing());
    }
    let version = p[4];
    let mut value = resource(db, aid, KIND, version)?;
    match *method {
        Method::GET => Ok((StatusCode::OK, value)),
        Method::PATCH => {
            for op in input["patchOperations"]
                .as_array()
                .filter(|ops| !ops.is_empty())
                .ok_or_else(|| invalid("patchOperations is required"))?
            {
                if op["op"] != "replace" || op["path"] != "/description" || !op["value"].is_string()
                {
                    return Err(invalid("Only replace /description is supported"));
                }
                value["description"] = op["value"].clone();
            }
            save(db, aid, KIND, version, &value)?;
            Ok((StatusCode::OK, value))
        }
        Method::DELETE => {
            if resources(db, aid, "stages")?
                .iter()
                .any(|s| s["documentationVersion"] == version)
            {
                return Err(conflict("Documentation version is associated with a stage"));
            }
            delete(db, aid, KIND, version)?;
            Ok((StatusCode::ACCEPTED, json!({})))
        }
        _ => Err(missing()),
    }
}

// Only annotate entities in the deployed API. A documentation part may refer
// to a path or response that has not yet been deployed.
pub(super) fn annotate(document: &mut Value, snapshot: &Value) {
    let mut parts: Vec<_> = snapshot["documentationParts"]
        .as_array()
        .into_iter()
        .flatten()
        .collect();
    parts.sort_by_key(|part| {
        let loc = &part["location"];
        (
            loc["path"].as_str().unwrap_or("").len(),
            loc["method"] != "*",
            loc["statusCode"] != "*",
        )
    });
    for part in parts {
        let loc = &part["location"];
        let props = &part["properties"];
        if loc["type"] == "API" {
            if let Some(description) = props.get("description") {
                document["info"]["description"] = description.clone();
            }
            if let Some(info) = props["info"].as_object() {
                document["info"]
                    .as_object_mut()
                    .expect("API info")
                    .extend(info.clone());
            }
            continue;
        }
        let Some(path) = loc["path"].as_str() else {
            continue;
        };
        for (route, methods) in document["paths"].as_object_mut().expect("paths") {
            if path != "/"
                && route != path
                && !route
                    .strip_prefix(path)
                    .is_some_and(|suffix| suffix.starts_with('/'))
            {
                continue;
            }
            for (key, operation) in methods.as_object_mut().expect("methods") {
                let verb = if key == "x-amazon-apigateway-any-method" {
                    "ANY"
                } else {
                    key.as_str()
                };
                if !loc["method"]
                    .as_str()
                    .is_some_and(|m| m == "*" || m.eq_ignore_ascii_case(verb))
                {
                    continue;
                }
                match loc["type"].as_str() {
                    Some("METHOD") => {
                        for field in [
                            "description",
                            "summary",
                            "tags",
                            "externalDocs",
                            "deprecated",
                        ] {
                            if let Some(v) = props.get(field) {
                                operation[field] = v.clone();
                            }
                        }
                    }
                    Some("RESPONSE" | "RESPONSE_HEADER") => {
                        for (code, response) in
                            operation["responses"].as_object_mut().expect("responses")
                        {
                            if loc["statusCode"] != "*" && loc["statusCode"] != code.as_str() {
                                continue;
                            }
                            let target = if let Some(name) = loc["name"].as_str() {
                                let Some(header) =
                                    response.get_mut("headers").and_then(|h| h.get_mut(name))
                                else {
                                    continue;
                                };
                                header
                            } else {
                                response
                            };
                            if let Some(v) = props.get("description") {
                                target["description"] = v.clone();
                            }
                        }
                    }
                    Some(kind @ ("QUERY_PARAMETER" | "PATH_PARAMETER" | "REQUEST_HEADER")) => {
                        let place = match kind {
                            "QUERY_PARAMETER" => "query",
                            "PATH_PARAMETER" => "path",
                            _ => "header",
                        };
                        for param in operation
                            .get_mut("parameters")
                            .and_then(Value::as_array_mut)
                            .into_iter()
                            .flatten()
                        {
                            if param["in"] == place
                                && param["name"] == loc["name"]
                                && let Some(v) = props.get("description")
                            {
                                param["description"] = v.clone();
                            }
                        }
                    }
                    _ => {}
                }
            }
        }
    }
}

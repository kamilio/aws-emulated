//! Experiment definitions reuse AppConfig's scoped resource catalog and hosted flags.
use super::*;

fn string<'a>(v: &'a Value, key: &str, min: usize, max: usize) -> Result<&'a str, Error> {
    v[key]
        .as_str()
        .filter(|s| (min..=max).contains(&s.chars().count()))
        .ok_or_else(|| invalid(format!("Invalid {key}")))
}
fn flag_name(value: &str, max: usize) -> bool {
    !value.is_empty()
        && value.len() <= max
        && value.as_bytes()[0].is_ascii_lowercase()
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}
fn attribute(value: &Value) -> bool {
    let Some(fields) = value.as_object().filter(|v| v.len() == 1) else {
        return false;
    };
    fields.iter().all(|(k, v)| match k.as_str() {
        "StringValue" => v.as_str().is_some_and(|s| s.chars().count() <= 1024),
        "NumberValue" => v.as_f64().is_some_and(f64::is_finite),
        "BooleanValue" => v.is_boolean(),
        "StringArray" => v.as_array().is_some_and(|a| {
            a.len() <= 25
                && a.iter()
                    .all(|v| v.as_str().is_some_and(|s| s.chars().count() <= 1024))
        }),
        "NumberArray" => v.as_array().is_some_and(|a| {
            a.len() <= 25 && a.iter().all(|v| v.as_f64().is_some_and(f64::is_finite))
        }),
        _ => false,
    })
}
fn treatment(value: &mut Value, key: &str) -> Result<f64, Error> {
    if !value.is_object() {
        return Err(invalid("Treatment must be an object"));
    }
    let weight = value["Weight"]
        .as_f64()
        .filter(|n| n.is_finite() && *n >= 0.0)
        .ok_or_else(|| invalid("Treatment Weight must be nonnegative"))?;
    if value.get("Description").is_some() {
        string(value, "Description", 0, 1024)?;
    }
    if !value["FlagValue"]["Enabled"].is_boolean() {
        return Err(invalid("FlagValue.Enabled must be boolean"));
    }
    if let Some(attributes) = value["FlagValue"].get("AttributeValues") {
        let attributes = attributes
            .as_object()
            .filter(|v| v.len() <= 25)
            .ok_or_else(|| invalid("Invalid AttributeValues"))?;
        for (name, value) in attributes {
            if name == "enabled" || !flag_name(name, 64) || !attribute(value) {
                return Err(invalid("Invalid feature flag attribute"));
            }
        }
    }
    value["Key"] = json!(key);
    Ok(weight)
}
fn validate(doc: &mut Value) -> Result<(), Error> {
    let name = string(doc, "Name", 1, 64)?;
    if name.starts_with("AWS.") || name.chars().any(char::is_control) {
        return Err(invalid("Invalid experiment definition Name"));
    }
    let flag = string(doc, "FlagKey", 2, 65)?;
    if !flag_name(flag, 65) {
        return Err(invalid("Invalid FlagKey"));
    }
    if !feature_flags::valid_rule(string(doc, "AudienceRule", 1, 16384)?) {
        return Err(invalid("Invalid AudienceRule expression"));
    }
    for key in ["Hypothesis", "AudienceDescription", "LaunchCriteria"] {
        if doc.get(key).is_some() {
            string(doc, key, 0, 1024)?;
        }
    }
    let mut weight = treatment(&mut doc["Control"], "c")?;
    let treatments = doc["Treatments"]
        .as_array_mut()
        .filter(|v| (1..=5).contains(&v.len()))
        .ok_or_else(|| invalid("Treatments requires 1 to 5 entries"))?;
    for (index, value) in treatments.iter_mut().enumerate() {
        weight += treatment(value, &format!("t{}", index + 1))?;
    }
    if !weight.is_finite() || weight <= 0.0 {
        return Err(invalid(
            "Total treatment weight must be positive and finite",
        ));
    }
    Ok(())
}
// AWS's hosted flag constraint schema uses `elements`; JSON Schema uses `items`.
fn constraint_schema(constraints: &Value) -> Result<Value, Error> {
    let kind = required(constraints, "type")?;
    if !matches!(kind, "string" | "number" | "boolean" | "array") {
        return Err(invalid("Invalid hosted flag attribute type"));
    }
    let mut schema = json!({"type":kind});
    for key in ["minimum", "maximum", "pattern", "enum"] {
        if let Some(value) = constraints.get(key) {
            schema[key] = value.clone();
        }
    }
    if let Some(elements) = constraints.get("elements") {
        schema["items"] = constraint_schema(elements)?;
    }
    Ok(schema)
}
/// Validate against the selected hosted version, both at definition time and run start.
pub(super) fn validate_flag(definition: &Value, hosted: &Value) -> Result<(), Error> {
    let key = required(definition, "FlagKey")?;
    let flag = hosted["flags"]
        .get(key)
        .filter(|v| v.is_object())
        .ok_or_else(|| invalid("FlagKey does not exist in the hosted configuration"))?;
    let mut constraints = std::collections::BTreeMap::new();
    if let Some(attributes) = flag.get("attributes") {
        let attributes = attributes
            .as_object()
            .ok_or_else(|| invalid("Invalid hosted flag attributes"))?;
        for (name, attribute) in attributes {
            let rule = attribute.get("constraints");
            let validator = rule
                .map(|rule| {
                    let schema = constraint_schema(rule)?;
                    jsonschema::validator_for(&schema)
                        .map_err(|_| invalid("Invalid hosted flag attribute constraints"))
                })
                .transpose()?;
            constraints.insert(
                name.as_str(),
                (rule.is_some_and(|v| v["required"] == true), validator),
            );
        }
    }
    for treatment in definition["Treatments"]
        .as_array()
        .into_iter()
        .flatten()
        .chain(std::iter::once(&definition["Control"]))
    {
        let value = &treatment["FlagValue"];
        let attributes = value.get("AttributeValues").and_then(Value::as_object);
        if value["Enabled"] == true {
            for (name, (required, _)) in &constraints {
                if *required && attributes.is_none_or(|values| !values.contains_key(*name)) {
                    return Err(invalid(format!("Missing required flag attribute {name}")));
                }
            }
        }
        for (name, value) in attributes.into_iter().flatten() {
            let (_, validator) = constraints
                .get(name.as_str())
                .ok_or_else(|| invalid(format!("Undeclared flag attribute {name}")))?;
            if !attribute(value) {
                return Err(invalid("Invalid feature flag attribute"));
            }
            let raw = value.as_object().unwrap().values().next().unwrap();
            if validator.as_ref().is_some_and(|v| !v.is_valid(raw)) {
                return Err(invalid(format!(
                    "Flag attribute {name} violates its hosted constraints"
                )));
            }
        }
    }
    Ok(())
}
fn references(db: &Connection, ctx: &Context, parent: &str, doc: &Value) -> Result<(), Error> {
    let profile_key = path(
        "configurationprofile",
        parent,
        required(doc, "ConfigurationProfileId")?,
    );
    let profile = get(db, ctx, &profile_key)?;
    get(
        db,
        ctx,
        &path("environment", parent, required(doc, "EnvironmentId")?),
    )?;
    if profile["Type"] != "AWS.AppConfig.FeatureFlags" || profile["LocationUri"] != "hosted" {
        return Err(invalid(
            "Experiments require hosted feature flag configurations",
        ));
    }
    let bytes:Option<Vec<u8>>=db.query_row("SELECT content FROM appconfig_versions WHERE account=?1 AND region=?2 AND profile=?3 ORDER BY number DESC LIMIT 1",params![ctx.account,ctx.region,profile_key],|r|r.get(0)).optional()?;
    let flags: Value = serde_json::from_slice(
        &bytes.ok_or_else(|| invalid("Feature flag has no hosted configuration version"))?,
    )
    .map_err(|_| invalid("Invalid feature flag document"))?;
    validate_flag(doc, &flags)
}
fn matches_identifier(
    db: &Connection,
    ctx: &Context,
    kind: &str,
    parent: &str,
    id: &str,
    filter: Option<&str>,
) -> Result<bool, Error> {
    let Some(filter) = filter else {
        return Ok(true);
    };
    if filter == id {
        return Ok(true);
    }
    match get(db, ctx, &path(kind, parent, id)) {
        Ok(resource) => Ok(resource["Name"] == filter),
        Err(e) if e.code == "ResourceNotFoundException" => Ok(false),
        Err(e) => Err(e),
    }
}
fn list(db: &Connection, ctx: &Context, q: &Query) -> Result<Value, Error> {
    for field in [
        "application_identifier",
        "configuration_profile_identifier",
        "environment_identifier",
    ] {
        if query(q, field).is_some_and(|s| s.is_empty() || s.len() > 2048) {
            return Err(invalid(format!("Invalid {field}")));
        }
    }
    let status = query(q, "status");
    if status.is_some_and(|s| !matches!(s, "ACTIVE" | "IDLE" | "ARCHIVED")) {
        return Err(invalid("Invalid experiment definition status"));
    }
    if query(q, "next_token").is_some_and(|s| s.is_empty() || s.len() > 2048) {
        return Err(invalid("Invalid next_token"));
    }
    let mut stmt=db.prepare("SELECT document FROM appconfig_resources WHERE account=?1 AND region=?2 AND kind='experimentdefinition'")?;
    let documents = stmt
        .query_map(params![ctx.account, ctx.region], |r| r.get::<_, String>(0))?
        .collect::<Result<Vec<_>, _>>()?;
    let mut values = vec![];
    for raw in documents {
        let doc: Value = serde_json::from_str(&raw)?;
        if status.map_or(doc["Status"] == "ARCHIVED", |s| doc["Status"] != s) {
            continue;
        }
        let app = required(&doc, "ApplicationId")?;
        let parent = path("application", "", app);
        if !matches_identifier(
            db,
            ctx,
            "application",
            "",
            app,
            query(q, "application_identifier"),
        )? || !matches_identifier(
            db,
            ctx,
            "configurationprofile",
            &parent,
            required(&doc, "ConfigurationProfileId")?,
            query(q, "configuration_profile_identifier"),
        )? || !matches_identifier(
            db,
            ctx,
            "environment",
            &parent,
            required(&doc, "EnvironmentId")?,
            query(q, "environment_identifier"),
        )? {
            continue;
        }
        let mut summary = json!({"_cursor":format!("{app}/{}",id(&doc))});
        for key in [
            "ApplicationId",
            "Id",
            "Name",
            "Hypothesis",
            "Status",
            "ConfigurationProfileId",
            "EnvironmentId",
            "FlagKey",
            "CreatedAt",
            "UpdatedAt",
        ] {
            if let Some(value) = doc.get(key) {
                summary[key] = value.clone();
            }
        }
        values.push(summary);
    }
    let filters = q
        .iter()
        .filter(|(k, _)| k != "max_results" && k != "next_token")
        .map(|(k, v)| (k, v))
        .collect::<std::collections::BTreeMap<_, _>>();
    let mut result = page(
        values,
        ctx,
        &format!("experimentdefinitions:{}", serde_json::to_string(&filters)?),
        "_cursor",
        q,
    )?;
    for item in result["Items"].as_array_mut().unwrap() {
        item.as_object_mut().unwrap().remove("_cursor");
    }
    Ok(result)
}
pub(super) fn http(
    db: &Connection,
    ctx: &Context,
    method: &Method,
    p: &[&str],
    q: &Query,
    body: &[u8],
) -> Result<Response, Error> {
    if p == ["experimentdefinitions"] && *method == Method::GET {
        return Ok(json_response(200, list(db, ctx, q)?));
    }
    if p.len() < 3 || p.len() > 4 || p[0] != "applications" || p[2] != "experimentdefinitions" {
        return Err(Error::unsupported("AppConfig experiment definition route"));
    }
    let app = resolve(db, ctx, "application", "", p[1])?;
    let parent = path("application", "", id(&app));
    if p.len() == 3 && *method == Method::POST {
        let input = input(body)?;
        let profile = resolve(
            db,
            ctx,
            "configurationprofile",
            &parent,
            required(&input, "ConfigurationProfileIdentifier")?,
        )?;
        let env = resolve(
            db,
            ctx,
            "environment",
            &parent,
            required(&input, "EnvironmentIdentifier")?,
        )?;
        let identifier = uuid::Uuid::new_v4().simple().to_string()[..7].to_owned();
        let time = chrono::Utc::now().to_rfc3339();
        let mut doc = json!({"ApplicationId":id(&app),"Id":identifier,"Status":"IDLE","ConfigurationProfileId":id(&profile),"EnvironmentId":id(&env),"CreatedAt":time,"UpdatedAt":time});
        for key in [
            "Name",
            "FlagKey",
            "Control",
            "Treatments",
            "AudienceRule",
            "Hypothesis",
            "AudienceDescription",
            "LaunchCriteria",
        ] {
            if let Some(value) = input.get(key) {
                doc[key] = value.clone();
            }
        }
        validate(&mut doc)?;
        references(db, ctx, &parent, &doc)?;
        if rows(db, ctx, "experimentdefinition", &parent)?
            .iter()
            .any(|v| v["Name"] == doc["Name"])
        {
            return Err(conflict("Experiment definition name already exists"));
        }
        let tags = resources::tag_map(input.get("Tags").unwrap_or(&json!({})))?;
        db.execute("INSERT INTO appconfig_resources(account,region,path,parent,kind,document,tags) VALUES(?1,?2,?3,?4,'experimentdefinition',?5,?6)",params![ctx.account,ctx.region,path("experimentdefinition",&parent,&identifier),parent,doc.to_string(),tags.to_string()])?;
        return Ok(json_response(201, doc));
    }
    if p.len() != 4 {
        return Err(Error::unsupported("AppConfig experiment definition method"));
    }
    let mut doc = resolve(db, ctx, "experimentdefinition", &parent, p[3])?;
    let key = path("experimentdefinition", &parent, id(&doc));
    match method.as_str() {
        "GET" => Ok(json_response(200, doc)),
        "PATCH" => {
            if doc["Status"] != "IDLE" {
                return Err(conflict("Only idle experiment definitions can be updated"));
            }
            let input = input(body)?;
            for field in [
                "Control",
                "Treatments",
                "AudienceRule",
                "Hypothesis",
                "AudienceDescription",
                "LaunchCriteria",
            ] {
                if let Some(value) = input.get(field) {
                    doc[field] = value.clone();
                }
            }
            validate(&mut doc)?;
            references(db, ctx, &parent, &doc)?;
            doc["UpdatedAt"] = json!(chrono::Utc::now().to_rfc3339());
            save(db, ctx, &key, &doc)?;
            Ok(json_response(200, doc))
        }
        "DELETE" => {
            let kind = query(q, "delete_type").unwrap_or("ARCHIVE");
            if !matches!(kind, "ARCHIVE" | "DESTROY") {
                return Err(invalid("Invalid DeleteType"));
            }
            if doc["Status"] == "ACTIVE" {
                return Err(conflict(
                    "An active experiment definition cannot be deleted",
                ));
            }
            if kind == "ARCHIVE" {
                if doc["Status"] != "ARCHIVED" {
                    doc["Status"] = json!("ARCHIVED");
                    doc["UpdatedAt"] = json!(chrono::Utc::now().to_rfc3339());
                    save(db, ctx, &key, &doc)?;
                }
            } else {
                db.execute(
                    "DELETE FROM appconfig_resources WHERE account=?1 AND region=?2 AND path=?3",
                    params![ctx.account, ctx.region, key],
                )?;
            }
            Ok(empty())
        }
        _ => Err(Error::unsupported("AppConfig experiment definition method")),
    }
}

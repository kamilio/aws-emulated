use super::*;
use std::collections::BTreeMap;

pub(super) fn validate(alias: &str) -> Result<(), Error> {
    if alias.is_empty()
        || alias.len() > 128
        || alias.bytes().all(|b| b.is_ascii_digit())
        || !alias
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        return Err(invalid(
            "Alias must contain 1 to 128 letters, digits, hyphens or underscores and cannot be entirely numeric",
        ));
    }
    Ok(())
}

pub(super) fn get(db: &Connection, ctx: &Context, name: &str, alias: &str) -> Result<Value, Error> {
    let document: String = db.query_row("SELECT document FROM lambda_aliases WHERE account=?1 AND region=?2 AND name=?3 AND alias=?4", params![ctx.account,ctx.region,name,alias], |r| r.get(0))
        .optional()?.ok_or_else(||not_found("Alias not found"))?;
    Ok(serde_json::from_str(&document)?)
}

pub(super) fn version(
    db: &Connection,
    ctx: &Context,
    name: &str,
    qualifier: &str,
    weighted: bool,
) -> Result<String, Error> {
    if weighted && qualifier == "$LATEST" && scaling::managed(db, ctx, name, qualifier)? {
        if !exists(db, ctx, name, "$LATEST.PUBLISHED")? {
            return Err(conflict("Publish a managed version before invoking it"));
        }
        return Ok("$LATEST.PUBLISHED".into());
    }
    if matches!(qualifier, "$LATEST" | "$LATEST.PUBLISHED") || qualifier.bytes().all(|b| b.is_ascii_digit()) {
        return Ok(qualifier.into());
    }
    let alias = get(db, ctx, name, qualifier)?;
    if weighted
        && let Some((version, weight)) = alias["RoutingConfig"]["AdditionalVersionWeights"]
            .as_object()
            .and_then(|weights| weights.iter().next())
    {
        let random = u32::from_be_bytes(
            uuid::Uuid::new_v4().as_bytes()[..4]
                .try_into()
                .expect("random bytes"),
        );
        if f64::from(random) / (f64::from(u32::MAX) + 1.0) < weight.as_f64().expect("weight") {
            return Ok(version.clone());
        }
    }
    Ok(required(&alias, "FunctionVersion")?.into())
}

#[allow(clippy::too_many_arguments)]
pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    name: &str,
    method: &Method,
    alias: Option<&str>,
    query: &BTreeMap<String, String>,
    input: &Value,
) -> Result<Response, Error> {
    match (method.as_str(), alias) {
        ("GET", None) => {
            let mut statement = db.prepare("SELECT document FROM lambda_aliases WHERE account=?1 AND region=?2 AND name=?3 ORDER BY alias")?;
            let mut values = Vec::new();
            for row in statement.query_map(params![ctx.account, ctx.region, name], |r| {
                r.get::<_, String>(0)
            })? {
                let value: Value = serde_json::from_str(&row?)?;
                if query
                    .get("FunctionVersion")
                    .is_none_or(|version| value["FunctionVersion"] == *version)
                {
                    values.push(value);
                }
            }
            Ok(axum::Json(page(values, "Aliases", query)?).into_response())
        }
        ("GET", Some(alias)) => Ok(axum::Json(get(db, ctx, name, alias)?).into_response()),
        ("DELETE", Some(alias)) => {
            get(db, ctx, name, alias)?;
            let tx = db.unchecked_transaction()?;
            remove_targets(&tx, ctx, name, Some(alias))?;
            tx.execute("DELETE FROM lambda_aliases WHERE account=?1 AND region=?2 AND name=?3 AND alias=?4", params![ctx.account,ctx.region,name,alias])?;
            tx.commit()?;
            Ok(StatusCode::NO_CONTENT.into_response())
        }
        ("POST", None) | ("PUT", Some(_)) => {
            let alias = match alias {
                Some(alias) => alias,
                None => required(input, "Name")?,
            };
            validate(alias)?;
            let previous = match get(db, ctx, name, alias) {
                Ok(value) => Some(value),
                Err(error) if error.status == StatusCode::NOT_FOUND => None,
                Err(error) => return Err(error),
            };
            if *method == Method::POST && previous.is_some() {
                return Err(conflict("Alias already exists"));
            }
            if *method == Method::PUT && previous.is_none() {
                return Err(not_found("Alias not found"));
            }
            if let Some(previous) = &previous {
                revision(previous, input.get("RevisionId").and_then(Value::as_str))?;
            }
            let mut value = previous.unwrap_or_else(
                || json!({"AliasArn":function_arn(ctx,name,alias),"Name":alias,"Description":""}),
            );
            for field in ["FunctionVersion", "Description", "RoutingConfig"] {
                if let Some(field_value) = input.get(field) {
                    value[field] = field_value.clone();
                }
            }
            let primary = required(&value, "FunctionVersion")?;
            if primary == "$LATEST" || !primary.bytes().all(|b| b.is_ascii_digit()) {
                return Err(invalid("Aliases must reference published numeric versions"));
            }
            let (function, _, _) = load(db, ctx, name, primary, false)?;
            if value["Description"].as_str().is_none_or(|s| s.len() > 256) {
                return Err(invalid("Description must be at most 256 bytes"));
            }
            let routing = value.get("RoutingConfig").cloned().unwrap_or(json!({}));
            let routing = routing
                .as_object()
                .ok_or_else(|| invalid("RoutingConfig must be an object"))?;
            if routing.keys().any(|key| key != "AdditionalVersionWeights") {
                return Err(invalid("Invalid routing configuration"));
            }
            let weights = routing
                .get("AdditionalVersionWeights")
                .cloned()
                .unwrap_or(json!({}));
            let weights = weights
                .as_object()
                .ok_or_else(|| invalid("AdditionalVersionWeights must be an object"))?;
            if weights.len() > 1 {
                return Err(invalid("Only one additional version is supported"));
            }
            for (version, weight) in weights {
                if version.is_empty()
                    || !version.bytes().all(|b| b.is_ascii_digit())
                    || version == primary
                    || weight.as_f64().is_none_or(|v| !(0.0..=1.0).contains(&v))
                {
                    return Err(invalid(
                        "Routing weights require a distinct published version and a weight between 0 and 1",
                    ));
                }
                let (other, _, _) = load(db, ctx, name, version, false)?;
                if other["Role"] != function["Role"]
                    || other["DeadLetterConfig"] != function["DeadLetterConfig"]
                {
                    return Err(invalid(
                        "Weighted versions must use the same execution role and dead-letter configuration",
                    ));
                }
            }
            if weights.is_empty() {
                value
                    .as_object_mut()
                    .expect("alias")
                    .remove("RoutingConfig");
            } else {
                value["RoutingConfig"] = json!({"AdditionalVersionWeights":weights});
            }
            let tx = db.unchecked_transaction()?;
            concurrency::alias_update(&tx, ctx, name, alias, &value)?;
            value["RevisionId"] = json!(uuid::Uuid::new_v4().to_string());
            tx.execute("INSERT INTO lambda_aliases(account,region,name,alias,document) VALUES(?1,?2,?3,?4,?5) ON CONFLICT(account,region,name,alias) DO UPDATE SET document=excluded.document", params![ctx.account,ctx.region,name,alias,value.to_string()])?;
            tx.commit()?;
            Ok((
                if *method == Method::POST {
                    StatusCode::CREATED
                } else {
                    StatusCode::OK
                },
                axum::Json(value),
            )
                .into_response())
        }
        _ => Err(Error::unsupported("Lambda aliases method")),
    }
}

pub(super) fn protects(
    db: &Connection,
    ctx: &Context,
    name: &str,
    version: &str,
) -> Result<bool, Error> {
    Ok(db.query_row("SELECT EXISTS(SELECT 1 FROM lambda_aliases a WHERE account=?1 AND region=?2 AND name=?3 AND (json_extract(document,'$.FunctionVersion')=?4 OR EXISTS(SELECT 1 FROM json_each(a.document,'$.RoutingConfig.AdditionalVersionWeights') WHERE key=?4)))", params![ctx.account,ctx.region,name,version], |r|r.get(0))?)
}

pub(super) fn timeout(
    db: &Connection,
    ctx: &Context,
    name: &str,
    qualifier: &str,
) -> Result<i64, Error> {
    let timeout: Option<i64> = db.query_row("SELECT MAX(json_extract(f.configuration,'$.Timeout')) FROM lambda_functions f LEFT JOIN lambda_aliases a ON a.account=f.account AND a.region=f.region AND a.name=f.name AND a.alias=?4 WHERE f.account=?1 AND f.region=?2 AND f.name=?3 AND (f.version=?4 OR f.version=json_extract(a.document,'$.FunctionVersion') OR EXISTS(SELECT 1 FROM json_each(a.document,'$.RoutingConfig.AdditionalVersionWeights') WHERE key=f.version))",params![ctx.account,ctx.region,name,qualifier],|row|row.get(0))?;
    timeout.ok_or_else(|| not_found("Mapping function no longer exists"))
}

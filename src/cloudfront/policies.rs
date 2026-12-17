use super::*;

// AWS-managed IDs and settings from the pinned Floci catalog and AWS Developer Guide.
fn managed(kind: &str) -> &'static [Value] {
    static CATALOG: std::sync::LazyLock<Value> = std::sync::LazyLock::new(|| {
        serde_json::from_str(include_str!("managed.json"))
            .expect("valid managed CloudFront policies")
    });
    CATALOG[kind]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or_default()
}

fn names(kind: &str) -> Option<(&'static str, &'static str, &'static str)> {
    match kind {
        "cache-policy" => Some(("CachePolicy", "CachePolicyConfig", "CachePolicyList")),
        "origin-request-policy" => Some((
            "OriginRequestPolicy",
            "OriginRequestPolicyConfig",
            "OriginRequestPolicyList",
        )),
        "response-headers-policy" => Some((
            "ResponseHeadersPolicy",
            "ResponseHeadersPolicyConfig",
            "ResponseHeadersPolicyList",
        )),
        _ => None,
    }
}
pub(super) fn load(
    db: &Connection,
    ctx: &Context,
    kind: &str,
    id: &str,
) -> Result<(Value, String), Error> {
    let (name, _, _) = names(kind).ok_or_else(|| Error::unsupported(kind))?;
    if let Some(policy) = managed(kind).iter().find(|policy| text(policy, "Id") == id) {
        return Ok((policy.clone(), "E23ZP02F085DFQ".into()));
    }
    let row:Option<(String,String)>=db.query_row("SELECT document,etag FROM cloudfront_policies WHERE partition=?1 AND account=?2 AND kind=?3 AND id=?4",params![ctx.partition(),ctx.account,kind,id],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    let (doc, version) = row.ok_or_else(|| {
        error(
            &format!("NoSuch{name}"),
            "The specified policy does not exist",
            StatusCode::NOT_FOUND,
        )
    })?;
    Ok((serde_json::from_str(&doc)?, version))
}
pub(super) fn config(db: &Connection, ctx: &Context, kind: &str, id: &str) -> Result<Value, Error> {
    if id.is_empty() {
        return Ok(Value::Null);
    }
    let (_, key, _) = names(kind).ok_or_else(|| Error::unsupported(kind))?;
    Ok(load(db, ctx, kind, id)?.0[key].clone())
}
fn validate(kind: &str, input: &mut Value) -> Result<(), Error> {
    let name = required(input, "Name")?;
    if name.len() > 128 || name.chars().any(char::is_whitespace) {
        return Err(invalid("Invalid policy name"));
    }
    if matches!(kind, "origin-request-policy" | "response-headers-policy")
        && text(input, "Comment").chars().count() > 128
    {
        return Err(invalid("Policy comments cannot exceed 128 characters"));
    }
    control::quantity(input)?;
    if kind == "cache-policy" {
        let min = number(&input["MinTTL"]).ok_or_else(|| invalid("MinTTL is required"))?;
        control::defaults(
            input,
            json!({"DefaultTTL":86400u64.max(min),"MaxTTL":31536000u64.max(min),"Comment":""}),
        );
        let default = number(&input["DefaultTTL"]).ok_or_else(|| invalid("Invalid DefaultTTL"))?;
        let max = number(&input["MaxTTL"]).ok_or_else(|| invalid("Invalid MaxTTL"))?;
        if min > default || default > max {
            return Err(invalid(
                "TTL values must satisfy MinTTL <= DefaultTTL <= MaxTTL",
            ));
        }
        if (min > 0 || default > 0 || max > 0)
            && !input["ParametersInCacheKeyAndForwardedToOrigin"].is_object()
        {
            return Err(invalid(
                "Cache parameters are required when caching is enabled",
            ));
        }
    }
    let selections = if kind == "cache-policy" {
        &input["ParametersInCacheKeyAndForwardedToOrigin"]
    } else {
        &*input
    };
    if kind == "origin-request-policy" || kind == "cache-policy" && !selections.is_null() {
        for (key, behavior, list) in [
            ("HeadersConfig", "HeaderBehavior", "Headers"),
            ("CookiesConfig", "CookieBehavior", "Cookies"),
            ("QueryStringsConfig", "QueryStringBehavior", "QueryStrings"),
        ] {
            let mode = required(&selections[key], behavior)?;
            let allowed = if key == "HeadersConfig" && kind == "cache-policy" {
                vec!["none", "whitelist"]
            } else if key == "HeadersConfig" {
                vec![
                    "none",
                    "whitelist",
                    "allViewer",
                    "allViewerAndWhitelistCloudFront",
                    "allExcept",
                ]
            } else {
                vec!["none", "whitelist", "all", "allExcept"]
            };
            if !allowed.contains(&mode) {
                return Err(invalid(format!("Invalid {behavior}")));
            }
            if matches!(
                mode,
                "whitelist" | "allExcept" | "allViewerAndWhitelistCloudFront"
            ) && items(&selections[key][list]).is_empty()
            {
                return Err(invalid(format!("{list} must not be empty")));
            }
        }
    }
    if kind == "response-headers-policy" {
        if let Some(timing) = input.get("ServerTimingHeadersConfig") {
            boolean(&timing["Enabled"])?;
            if let Some(rate) = timing.get("SamplingRate") {
                let rate = rate.as_f64().or_else(|| rate.as_str()?.parse::<f64>().ok());
                if !rate.is_some_and(|rate| (0.0..=100.0).contains(&rate)) {
                    return Err(invalid("SamplingRate must be between 0 and 100"));
                }
            }
        }
        for row in items(&input["CustomHeadersConfig"]) {
            let header = required(row, "Header")?;
            let value = text(row, "Value");
            if matches!(
                header.to_ascii_lowercase().as_str(),
                "content-length"
                    | "transfer-encoding"
                    | "connection"
                    | "trailer"
                    | "te"
                    | "upgrade"
            ) || header.parse::<axum::http::HeaderName>().is_err()
                || value.parse::<axum::http::HeaderValue>().is_err()
            {
                return Err(invalid("Invalid response header"));
            }
            boolean(&row["Override"])?;
        }
    }
    Ok(())
}
fn references(value: &Value, key: &str, id: &str) -> bool {
    match value {
        Value::Object(m) => m
            .iter()
            .any(|(k, v)| k == key && v.as_str() == Some(id) || references(v, key, id)),
        Value::Array(a) => a.iter().any(|v| references(v, key, id)),
        _ => false,
    }
}
#[allow(clippy::too_many_arguments)]
pub(super) fn dispatch(
    db: &Connection,
    ctx: &Context,
    method: &Method,
    segments: &[&str],
    query: &Value,
    headers: &HeaderMap,
    root: &str,
    mut input: Value,
) -> Result<Output, Error> {
    let kind = segments[0];
    let (name, config_key, list_name) = names(kind).ok_or_else(|| Error::unsupported(kind))?;
    match (method.as_str(), &segments[1..]) {
        ("POST", []) | ("PUT", [_]) => {
            if root != config_key {
                return Err(invalid(format!("Expected {config_key}")));
            }
            let updating = method == Method::PUT;
            let id = if updating {
                segments[1].to_string()
            } else {
                etag()
            };
            if updating {
                if managed(kind).iter().any(|policy| text(policy, "Id") == id) {
                    return Err(Error::new(
                        "IllegalUpdate",
                        "AWS managed policies cannot be updated",
                    ));
                }
                let (_, version) = load(db, ctx, kind, &id)?;
                control::check_match(headers, &version)?;
            }
            validate(kind, &mut input)?;
            if managed(kind)
                .iter()
                .any(|policy| text(&policy[config_key], "Name") == text(&input, "Name"))
            {
                return Err(error(
                    &format!("{name}AlreadyExists"),
                    "A managed policy with that name exists",
                    StatusCode::CONFLICT,
                ));
            }
            if db.query_row("SELECT EXISTS(SELECT 1 FROM cloudfront_policies WHERE partition=?1 AND account=?2 AND kind=?3 AND name=?4 AND id<>?5)",params![ctx.partition(),ctx.account,kind,text(&input,"Name"),id],|r|r.get::<_,bool>(0))? {return Err(error(&format!("{name}AlreadyExists"),"A policy with that name exists",StatusCode::CONFLICT));}
            let version = etag();
            let doc = json!({"Id":id,"LastModifiedTime":now(),config_key:input});
            db.execute("INSERT INTO cloudfront_policies(partition,account,kind,id,name,document,etag) VALUES(?1,?2,?3,?4,?5,?6,?7) ON CONFLICT(partition,account,kind,id) DO UPDATE SET name=excluded.name,document=excluded.document,etag=excluded.etag",params![ctx.partition(),ctx.account,kind,id,text(&input,"Name"),doc.to_string(),version])?;
            let out = Output::new(name, doc).version(version);
            Ok(if updating {
                out
            } else {
                out.created(format!("/2020-05-31/{kind}/{id}"))
            })
        }
        ("GET", []) => {
            let kind_filter = text(query, "Type");
            if !matches!(kind_filter, "" | "custom" | "managed") {
                return Err(invalid("Type must be custom or managed"));
            }
            let mut stmt=db.prepare("SELECT document FROM cloudfront_policies WHERE partition=?1 AND account=?2 AND kind=?3 ORDER BY id")?;
            let mut rows = stmt
                .query_map(params![ctx.partition(), ctx.account, kind], |r| {
                    r.get::<_, String>(0)
                })?
                .map(|r| Ok(serde_json::from_str(&r?)?))
                .collect::<Result<Vec<Value>, Error>>()?;
            if kind_filter == "managed" {
                rows.clear();
            }
            if kind_filter != "custom" {
                rows.extend(managed(kind).iter().cloned());
            }
            rows.sort_by(|a, b| text(a, "Id").cmp(text(b, "Id")));
            let mut page = control::page(rows, query)?;
            if let Some(rows) = page["Items"].as_array_mut() {
                for row in rows {
                    let kind = if managed(kind).iter().any(|policy| policy["Id"] == row["Id"]) {
                        "managed"
                    } else {
                        "custom"
                    };
                    *row = json!({"Type":kind,name:row.clone()});
                }
            }
            page.as_object_mut().unwrap().remove("Marker");
            page.as_object_mut().unwrap().remove("IsTruncated");
            Ok(Output::new(list_name, page))
        }
        ("GET", [id]) => {
            let (doc, version) = load(db, ctx, kind, id)?;
            Ok(Output::new(name, doc).version(version))
        }
        ("GET", [id, "config"]) => {
            let (doc, version) = load(db, ctx, kind, id)?;
            Ok(Output::new(config_key, doc[config_key].clone()).version(version))
        }
        ("DELETE", [id]) => {
            if managed(kind).iter().any(|policy| text(policy, "Id") == *id) {
                return Err(Error::new(
                    "IllegalDelete",
                    "AWS managed policies cannot be deleted",
                ));
            }
            let (_, version) = load(db, ctx, kind, id)?;
            control::check_match(headers, &version)?;
            for doc in control::all(db, ctx)? {
                if references(&doc, &format!("{name}Id"), id) {
                    return Err(error(
                        &format!("{name}InUse"),
                        "The policy is attached to a distribution",
                        StatusCode::CONFLICT,
                    ));
                }
            }
            db.execute("DELETE FROM cloudfront_policies WHERE partition=?1 AND account=?2 AND kind=?3 AND id=?4",params![ctx.partition(),ctx.account,kind,id])?;
            Ok(Output::empty(StatusCode::NO_CONTENT))
        }
        _ => Err(Error::unsupported(kind)),
    }
}

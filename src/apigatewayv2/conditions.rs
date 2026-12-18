use super::*;

#[cfg(any(feature = "apigatewayv2", test))]
pub(super) fn validate(conditions: &Value) -> Result<(), Error> {
    let conditions = conditions
        .as_array()
        .ok_or_else(|| invalid("conditions must be an array"))?;
    let mut headers = 0;
    let mut paths = 0;
    for condition in conditions {
        let object = condition
            .as_object()
            .ok_or_else(|| invalid("Invalid routing condition"))?;
        if object.len() != 1 {
            return Err(invalid("Each condition must match headers or a base path"));
        }
        if let Some(value) = object.get("matchHeaders") {
            headers += 1;
            let items = value
                .get("anyOf")
                .and_then(Value::as_array)
                .filter(|items| items.len() == 1)
                .ok_or_else(|| invalid("matchHeaders.anyOf must contain one header"))?;
            let name = items[0]
                .get("header")
                .and_then(Value::as_str)
                .unwrap_or_default();
            let glob = items[0]
                .get("valueGlob")
                .and_then(Value::as_str)
                .unwrap_or_default();
            let lower = name.to_ascii_lowercase();
            let forbidden = [
                "authorization",
                "connection",
                "content-encoding",
                "content-length",
                "content-location",
                "forwarded",
                "keep-alive",
                "origin",
                "proxy-authenticate",
                "proxy-authorization",
                "te",
                "trailers",
                "transfer-encoding",
                "upgrade",
                "x-apigw-api-id",
                "x-forwarded-for",
                "x-forwarded-host",
                "x-forwarded-proto",
                "x-restapi",
                "via",
            ];
            if name.is_empty()
                || name.len() >= 40
                || name.contains('*')
                || axum::http::HeaderName::from_bytes(name.as_bytes()).is_err()
                || forbidden.contains(&lower.as_str())
                || ["access-control-", "apigw-", "x-amz-", "x-amzn-"]
                    .iter()
                    .any(|p| lower.starts_with(p))
            {
                return Err(invalid("Invalid routing header name"));
            }
            let inner = glob.strip_prefix('*').unwrap_or(glob);
            let inner = inner.strip_suffix('*').unwrap_or(inner);
            if glob.is_empty()
                || glob.len() >= 128
                || inner.contains('*')
                || !glob
                    .bytes()
                    .all(|b| b.is_ascii_graphic() || b == b' ' || b == b'\t')
                || (glob.starts_with('*') && glob.ends_with('*') && glob.len() >= 40)
            {
                return Err(invalid("Invalid routing header value glob"));
            }
        } else if let Some(value) = object.get("matchBasePaths") {
            paths += 1;
            let items = value
                .get("anyOf")
                .and_then(Value::as_array)
                .filter(|items| items.len() == 1)
                .ok_or_else(|| invalid("matchBasePaths.anyOf must contain one base path"))?;
            let path = items[0].as_str().unwrap_or_default();
            if path.is_empty()
                || path.len() >= 128
                || !path
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"$-_.+!*'()/".contains(&b))
            {
                return Err(invalid("Invalid routing base path"));
            }
        } else {
            return Err(invalid("Unknown routing condition"));
        }
    }
    if headers > 2 || paths > 1 {
        return Err(invalid(
            "At most two header conditions and one base path condition are allowed",
        ));
    }
    Ok(())
}

pub(super) fn matches<'a>(
    conditions: &Value,
    headers: &HeaderMap,
    path: &'a str,
    strip: bool,
) -> Option<&'a str> {
    let mut result = path;
    for condition in conditions.as_array()? {
        if let Some(value) = condition.get("matchHeaders") {
            for header in value.get("anyOf")?.as_array()? {
                let name = header.get("header")?.as_str()?;
                let glob = header.get("valueGlob")?.as_str()?;
                let leading = glob.starts_with('*');
                let trailing = glob.ends_with('*');
                let needle = glob.trim_matches('*');
                // Multiple field lines form a comma-separated field value.
                let values = headers
                    .get_all(name)
                    .iter()
                    .map(|v| v.to_str())
                    .collect::<Result<Vec<_>, _>>()
                    .ok()?;
                if values.is_empty() {
                    return None;
                }
                let value = values.join(",");
                let matched = match (leading, trailing) {
                    (true, true) => value.contains(needle),
                    (true, false) => value.ends_with(needle),
                    (false, true) => value.starts_with(needle),
                    (false, false) => value == needle,
                };
                if !matched {
                    return None;
                }
            }
        } else if let Some(value) = condition.get("matchBasePaths") {
            let base = value.get("anyOf")?.as_array()?.first()?.as_str()?;
            let suffix = path.strip_prefix('/')?.strip_prefix(base)?;
            if !suffix.is_empty() && !suffix.starts_with('/') {
                return None;
            }
            if strip {
                result = if suffix.is_empty() { "/" } else { suffix };
            }
        } else {
            return None;
        }
    }
    result.starts_with('/').then_some(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn header_conditions_are_literal_and_combined() {
        let conditions = json!([
            {"matchHeaders":{"anyOf":[{"header":"X-Version","valueGlob":"b*"}]}},
            {"matchHeaders":{"anyOf":[{"header":"x-version","valueGlob":"*a"}]}}
        ]);
        assert!(validate(&conditions).is_ok());
        let mut headers = HeaderMap::new();
        headers.insert("x-version", "beta".parse().unwrap());
        assert_eq!(
            matches(&conditions, &headers, "/pets", false),
            Some("/pets")
        );
        headers.insert("x-version", "Beta".parse().unwrap());
        assert_eq!(matches(&conditions, &headers, "/pets", false), None);
        assert_eq!(
            matches(&conditions, &HeaderMap::new(), "/pets", false),
            None
        );
    }

    #[test]
    fn paths_match_case_and_strip_only_the_base() {
        let conditions = json!([{"matchBasePaths":{"anyOf":["PetStore/dogs"]}}]);
        let headers = HeaderMap::new();
        assert!(validate(&conditions).is_ok());
        assert_eq!(
            matches(&conditions, &headers, "/PetStore/dogs", true),
            Some("/")
        );
        assert_eq!(
            matches(&conditions, &headers, "/PetStore/dogs/one", true),
            Some("/one")
        );
        assert_eq!(
            matches(&conditions, &headers, "/PetStore/dogs/one", false),
            Some("/PetStore/dogs/one")
        );
        assert_eq!(matches(&conditions, &headers, "/petstore/dogs", true), None);
        assert_eq!(
            matches(&conditions, &headers, "/PetStore/dogstuff", true),
            None
        );
        assert_eq!(
            matches(&json!([]), &headers, "/anything", true),
            Some("/anything")
        );
    }

    #[test]
    fn invalid_conditions_are_rejected() {
        for conditions in [
            json!(null),
            json!([{}]),
            json!([{"matchHeaders":{"anyOf":[]}}]),
            json!([{"matchBasePaths":{"anyOf":["a", "b"]}}]),
            json!([{"matchBasePaths":{"anyOf":["a"]}}, {"matchBasePaths":{"anyOf":["b"]}}]),
            json!([{"matchHeaders":{"anyOf":[{"header":"Authorization","valueGlob":"*"}]}}]),
            json!([{"matchHeaders":{"anyOf":[{"header":"x-amz-test","valueGlob":"*"}]}}]),
            json!([{"matchHeaders":{"anyOf":[{"header":"x-test","valueGlob":"a*b"}]}}]),
        ] {
            assert!(validate(&conditions).is_err(), "{conditions}");
        }
    }
}

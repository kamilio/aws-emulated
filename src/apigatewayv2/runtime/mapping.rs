use super::*;

fn path<'a>(value: &'a Value, mut path: &str) -> Option<&'a Value> {
    let mut value = value;
    while !path.is_empty() {
        if let Some(rest) = path.strip_prefix('.') {
            let end = rest.find(['.', '[']).unwrap_or(rest.len());
            if end == 0 {
                return None;
            }
            value = value.get(&rest[..end])?;
            path = &rest[end..];
        } else if let Some(rest) = path.strip_prefix('[') {
            let end = rest.find(']')?;
            let key = &rest[..end];
            value = if let Some(key) = key.strip_prefix('\'').and_then(|s| s.strip_suffix('\'')) {
                value.get(key)?
            } else {
                value.get(key.parse::<usize>().ok()?)?
            };
            path = &rest[end + 1..];
        } else {
            return None;
        }
    }
    Some(value)
}

fn string(value: &Value) -> String {
    value
        .as_str()
        .map(str::to_owned)
        .unwrap_or_else(|| value.to_string())
}

pub(super) fn select(expression: &str, body: &str, status: u16) -> Option<String> {
    if expression == "$default" {
        return Some(expression.into());
    }
    let mut result = String::new();
    let mut remaining = expression;
    while let Some(start) = remaining.find('$') {
        result.push_str(&remaining[..start]);
        remaining = &remaining[start + 1..];
        let braced = remaining.starts_with('{');
        let token = if braced {
            remaining = &remaining[1..];
            &remaining[..remaining.find('}')?]
        } else {
            let end = remaining
                .find(|c: char| !(c.is_ascii_alphanumeric() || "_.[]'".contains(c)))
                .unwrap_or(remaining.len());
            &remaining[..end]
        };
        let value = if token == "integration.response.statuscode" {
            status.to_string()
        } else if let Some(key) = token.strip_prefix("request.body") {
            string(path(&serde_json::from_str::<Value>(body).ok()?, key)?)
        } else {
            return None;
        };
        result.push_str(&value);
        remaining = &remaining[token.len() + usize::from(braced)..];
    }
    result.push_str(remaining);
    Some(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn route_selection() {
        let body = r#"{"action":{"name":"send"},"items":["one"]}"#;
        assert_eq!(
            select("$request.body.action.name", body, 200).as_deref(),
            Some("send")
        );
        assert_eq!(
            select(
                "${request.body.action.name}/${request.body.items[0]}",
                body,
                200
            )
            .as_deref(),
            Some("send/one")
        );
        assert_eq!(
            select("$integration.response.statuscode", "", 403).as_deref(),
            Some("403")
        );
        assert_eq!(
            select("$default", "invalid", 200).as_deref(),
            Some("$default")
        );
        assert_eq!(select("$request.body.missing", body, 200), None);
        assert_eq!(select("$request.body.action", "invalid", 200), None);
        assert_eq!(select("${request.body.action", body, 200), None);
    }

    #[test]
    fn mapping_templates() {
        let render = |template: &str, body: &str| {
            crate::gateway::template::render(
                body,
                template,
                &json!({"connectionId":"c","routeKey":"r","stage":"s"}),
                &Value::Null,
                &HeaderMap::new(),
                &Uri::from_static("/"),
            )
        };
        let body = r#"{"message":"hello","items":[7]}"#;
        assert_eq!(render("literal", "").unwrap(), "literal");
        assert_eq!(render("$input.body", body).unwrap(), body);
        assert_eq!(
            render(
                r#"{"text":$input.json('$.message'),"n":$input.path('$.items[0]')}"#,
                body
            )
            .unwrap(),
            r#"{"text":"hello","n":7}"#
        );
        assert_eq!(render("${context.connectionId}/$context.routeKey/$context.stage: $input.path('$.message')", body).unwrap(), "c/r/s: hello");
        assert!(render("$input.json('$.message')", "invalid").is_err());
        assert!(render("$input.path('$.missing')", body).is_err());
        assert!(render("$input.json('$.message'", body).is_err());
        assert!(render("$context.unknown", body).is_err());
    }
}

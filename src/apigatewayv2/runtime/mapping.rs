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

pub(super) fn render(
    template: &str,
    body: &str,
    connection: &str,
    route: &str,
    stage: &str,
) -> Result<String, Error> {
    let mut result = String::new();
    let mut remaining = template;
    while let Some(start) = remaining.find('$') {
        result.push_str(&remaining[..start]);
        remaining = &remaining[start + 1..];
        let braced = remaining.starts_with('{');
        if braced {
            remaining = &remaining[1..];
        }
        let end = remaining
            .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_' || c == '.'))
            .unwrap_or(remaining.len());
        let token = &remaining[..end];
        remaining = &remaining[end..];
        match token {
            "input.body" => result.push_str(body),
            "context.connectionId" => result.push_str(connection),
            "context.routeKey" => result.push_str(route),
            "context.stage" => result.push_str(stage),
            "input.json" | "input.path" => {
                remaining = remaining
                    .strip_prefix('(')
                    .ok_or_else(|| invalid("Invalid mapping template function"))?
                    .trim_start();
                let quote = remaining
                    .chars()
                    .next()
                    .filter(|c| *c == '\'' || *c == '"')
                    .ok_or_else(|| invalid("Mapping template JSON path must be quoted"))?;
                remaining = &remaining[1..];
                let end = remaining
                    .find(quote)
                    .ok_or_else(|| invalid("Unterminated mapping template JSON path"))?;
                let key = remaining[..end]
                    .strip_prefix('$')
                    .ok_or_else(|| invalid("Invalid mapping template JSON path"))?;
                let value: Value = serde_json::from_str(body)
                    .map_err(|_| invalid("Mapping template requires a JSON body"))?;
                let value = path(&value, key)
                    .ok_or_else(|| invalid("Mapping template JSON path was not found"))?;
                result.push_str(&if token == "input.json" {
                    value.to_string()
                } else {
                    string(value)
                });
                remaining = remaining[end + 1..]
                    .trim_start()
                    .strip_prefix(')')
                    .ok_or_else(|| invalid("Invalid mapping template function"))?;
            }
            _ => return Err(invalid("Unsupported mapping template variable")),
        }
        if braced {
            remaining = remaining
                .strip_prefix('}')
                .ok_or_else(|| invalid("Unterminated mapping template variable"))?;
        }
    }
    result.push_str(remaining);
    Ok(result)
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
        let body = r#"{"message":"hello","items":[7]}"#;
        assert_eq!(render("literal", "", "c", "r", "s").unwrap(), "literal");
        assert_eq!(render("$input.body", body, "c", "r", "s").unwrap(), body);
        assert_eq!(
            render(
                r#"{"text":$input.json('$.message'),"n":$input.path('$.items[0]')}"#,
                body,
                "c",
                "r",
                "s"
            )
            .unwrap(),
            r#"{"text":"hello","n":7}"#
        );
        assert_eq!(render("${context.connectionId}/$context.routeKey/$context.stage: $input.path('$.message')", body, "c", "r", "s").unwrap(), "c/r/s: hello");
        assert!(render("$input.json('$.message')", "invalid", "c", "r", "s").is_err());
        assert!(render("$input.path('$.missing')", body, "c", "r", "s").is_err());
        assert!(render("$input.json('$.message'", body, "c", "r", "s").is_err());
        assert!(render("$context.unknown", body, "c", "r", "s").is_err());
    }
}

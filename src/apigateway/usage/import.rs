use super::*;
use std::collections::BTreeMap;

pub(in crate::apigateway) fn is_import(method: &Method, uri: &Uri) -> bool {
    *method == Method::POST
        && uri.path() == "/apikeys"
        && query(uri).get("mode").is_some_and(|v| v == "import")
}

// AWS permits both single- and double-quoted plan-list cells in the same file.
// Quotes at the beginning of a cell delimit it; doubled delimiters escape a quote.
fn records(body: &[u8]) -> Result<Vec<Vec<String>>, Error> {
    if body.len() > 6 * 1024 * 1024 {
        return Err(invalid("API key imports must not exceed 6 MiB"));
    }
    let text = std::str::from_utf8(body)
        .map_err(|_| invalid("CSV must be UTF-8"))?
        .trim_start_matches('\u{feff}');
    let mut rows = Vec::new();
    let mut row = Vec::new();
    let mut field = String::new();
    let mut quote = None;
    let mut closed = false;
    let mut chars = text.chars().peekable();
    while let Some(c) = chars.next() {
        if let Some(q) = quote {
            if c == q {
                if chars.peek() == Some(&q) {
                    chars.next();
                    field.push(q);
                } else {
                    quote = None;
                    closed = true;
                }
            } else {
                field.push(c);
            }
            continue;
        }
        match c {
            ',' => {
                row.push(field.trim().to_owned());
                field.clear();
                closed = false;
            }
            '\r' | '\n' => {
                if c == '\r' && chars.peek() == Some(&'\n') {
                    chars.next();
                }
                row.push(field.trim().to_owned());
                field.clear();
                if closed || row.len() > 1 || row.iter().any(|v| !v.is_empty()) {
                    rows.push(std::mem::take(&mut row));
                } else {
                    row.clear();
                }
                closed = false;
            }
            '"' | '\'' if !closed && field.trim().is_empty() => {
                field.clear();
                quote = Some(c);
            }
            c if closed && c.is_whitespace() => {}
            _ if closed => return Err(invalid("Unexpected character after a quoted CSV field")),
            _ => field.push(c),
        }
    }
    if quote.is_some() {
        return Err(invalid("Unclosed CSV quote"));
    }
    if !row.is_empty() || !field.is_empty() || closed {
        row.push(field.trim().to_owned());
        if closed || row.len() > 1 || row.iter().any(|v| !v.is_empty()) {
            rows.push(row);
        }
    }
    Ok(rows)
}

pub(in crate::apigateway) fn import(
    store: &Store,
    ctx: &Context,
    uri: &Uri,
    body: &[u8],
) -> Result<Value, Error> {
    let q = query(uri);
    if q.get("format").is_none_or(|v| v != "csv") {
        return Err(invalid("API key import format must be csv"));
    }
    let fail = flag(&q, "failonwarnings")?;
    let rows = records(body)?;
    let header = rows.first().ok_or_else(|| invalid("CSV body is empty"))?;
    let mut columns = BTreeMap::new();
    for (index, name) in header.iter().enumerate() {
        columns.entry(name.to_ascii_lowercase()).or_insert(index);
    }
    // Retain Floci's value-column alias while preferring AWS's documented Key column.
    if !columns.contains_key("key")
        && let Some(index) = columns.get("value").copied()
    {
        columns.insert("key".into(), index);
    }
    for name in ["name", "key"] {
        if !columns.contains_key(name) {
            return Err(invalid(format!("Missing required CSV column {name}")));
        }
    }
    let mut warnings = Vec::new();
    let mut entries = Vec::new();
    let mut positions = BTreeMap::new();
    for (index, row) in rows.iter().enumerate().skip(1) {
        let cell = |name: &str| {
            columns
                .get(name)
                .and_then(|i| row.get(*i))
                .map(String::as_str)
                .unwrap_or("")
        };
        let name = cell("name");
        let secret = cell("key");
        let reason = if row.len() > header.len() {
            Some("More cells than header columns")
        } else if name.is_empty() {
            Some("API key name is required")
        } else if name.chars().count() > 1024 {
            Some("API key name exceeds 1024 characters")
        } else if !(20..=128).contains(&secret.len())
            || !secret.bytes().all(|b| b.is_ascii_alphanumeric())
        {
            Some("API key value must be 20-128 alphanumeric characters")
        } else {
            None
        };
        if let Some(reason) = reason {
            warnings.push((index, format!("Skipped invalid record: {index}. {reason}")));
            continue;
        }
        let enabled = match cell("enabled").to_ascii_lowercase().as_str() {
            "" | "true" => true,
            "false" => false,
            _ => {
                warnings.push((
                    index,
                    format!("Record {index}: invalid Enabled value; using the default true"),
                ));
                true
            }
        };
        let plans = cell("usageplanids")
            .split(',')
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .map(str::to_owned)
            .collect::<Vec<_>>();
        let entry = (
            index,
            json!({"name":name,"value":secret,"description":cell("description"),"enabled":enabled}),
            plans,
        );
        if let Some(position) = positions.get(secret).copied() {
            entries[position] = entry;
        } else {
            positions.insert(secret.to_owned(), entries.len());
            entries.push(entry);
        }
    }
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let mut ids = Vec::new();
    for (index, input, plans) in entries {
        let existing:Option<String>=tx.query_row("SELECT document FROM rest_gateway_usage_resources WHERE account=?1 AND region=?2 AND kind='apikeys' AND json_extract(document,'$.value')=?3",params![ctx.account,ctx.region,required(&input,"value")?],|r|r.get(0)).optional()?;
        let value = if let Some(raw) = existing {
            let mut value: Value = serde_json::from_str(&raw)?;
            for field in ["name", "description", "enabled"] {
                value[field] = input[field].clone();
            }
            value["lastUpdatedDate"] = now();
            save(&tx, ctx, "apikeys", &value)?;
            value
        } else {
            control::create_key(&tx, ctx, &input)?
        };
        let key = required(&value, "id")?;
        for pid in plans {
            let result = (|| {
                let plan = load(&tx, ctx, "usageplans", &pid)?;
                if !linked(&tx, ctx, &pid)?.iter().any(|id| id == key) {
                    attach(&tx, ctx, &plan, key)?;
                }
                Ok::<_, Error>(())
            })();
            if let Err(error) = result {
                if matches!(
                    error.code.as_str(),
                    "NotFoundException" | "ConflictException"
                ) {
                    // Do not include the key's value, name or arbitrary CSV cells in errors.
                    warnings.push((
                        index,
                        format!(
                            "Record {index}: could not associate a usage plan ({})",
                            error.code
                        ),
                    ));
                } else {
                    return Err(error);
                }
            }
        }
        ids.push(key.to_owned());
    }
    warnings.sort_by_key(|(row, _)| *row);
    let warnings = warnings
        .into_iter()
        .map(|(_, message)| message)
        .collect::<Vec<_>>();
    if fail && !warnings.is_empty() {
        return Err(invalid(format!(
            "API key import rolled back due to warnings:\n{}",
            warnings.join("\n")
        )));
    }
    tx.commit()?;
    Ok(json!({"ids":ids,"warnings":warnings}))
}

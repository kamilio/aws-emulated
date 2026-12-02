use super::*;

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    match action {
        "PutQueryDefinition" => put(db, ctx, input),
        "DescribeQueryDefinitions" => describe(db, ctx, input),
        "DeleteQueryDefinition" => {
            let id = text(input, "queryDefinitionId", 1, 256)?;
            if db.execute(
                "DELETE FROM logs_query_definitions WHERE account=?1 AND region=?2 AND id=?3",
                params![ctx.account, ctx.region, id],
            )? == 0
            {
                return Err(missing());
            }
            // Retry tokens outlive deletion: a lost create reply must not recreate a deleted query.
            Ok(json!({"success":true}))
        }
        _ => Err(Error::unsupported(action)),
    }
}

fn text<'a>(input: &'a Value, key: &str, min: usize, max: usize) -> Result<&'a str, Error> {
    let value = optional(input, key)?.ok_or_else(|| invalid(format!("{key} is required")))?;
    if !(min..=max).contains(&value.chars().count()) {
        return Err(invalid(format!("Invalid {key} length")));
    }
    Ok(value)
}

fn language(input: &Value) -> Result<Option<&str>, Error> {
    let value = optional(input, "queryLanguage")?;
    if value.is_some_and(|v| !matches!(v, "CWLI" | "SQL" | "PPL")) {
        return Err(invalid("Invalid queryLanguage"));
    }
    Ok(value)
}

fn put(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let name = text(input, "name", 1, 255)?;
    let query = text(input, "queryString", 1, 10000)?;
    let language = language(input)?.unwrap_or("CWLI");
    let id = input
        .get("queryDefinitionId")
        .map(|_| text(input, "queryDefinitionId", 1, 256))
        .transpose()?;
    let client_token = input
        .get("clientToken")
        .map(|_| text(input, "clientToken", 36, 128))
        .transpose()?;
    if client_token.is_some_and(|v| v.chars().any(char::is_whitespace)) {
        return Err(invalid("clientToken must not contain whitespace"));
    }
    let empty = Vec::new();
    let groups = match input.get("logGroupNames") {
        None => &empty,
        Some(value) => value
            .as_array()
            .ok_or_else(|| invalid("logGroupNames must be an array"))?,
    };
    // Definitions may refer to groups that have not been created yet.
    for value in groups {
        let name = value
            .as_str()
            .ok_or_else(|| invalid("Invalid logGroupNames"))?;
        if name.is_empty()
            || name.len() > 512
            || !name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b".-_/#".contains(&b))
        {
            return Err(invalid("Invalid log group name"));
        }
    }
    let parameters = match input.get("parameters") {
        None => &empty,
        Some(value) => value
            .as_array()
            .ok_or_else(|| invalid("parameters must be an array"))?,
    };
    if parameters.len() > 20 || (!parameters.is_empty() && language != "CWLI") {
        return Err(invalid(
            "At most 20 query parameters are supported, only for CWLI",
        ));
    }
    let mut normalized_parameters = Vec::new();
    for value in parameters {
        let name = text(value, "name", 1, 128)?;
        if !name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
            || name.as_bytes()[0].is_ascii_digit()
        {
            return Err(invalid("Invalid query parameter name"));
        }
        let mut parameter = json!({"name":name});
        for (key, max) in [("defaultValue", 1024), ("description", 512)] {
            if value.get(key).is_some() {
                parameter[key] = json!(text(value, key, 0, max)?);
            }
        }
        normalized_parameters.push(parameter);
    }
    let request = json!({"queryDefinitionId":id,"name":name,"queryString":query,
        "queryLanguage":language,"logGroupNames":groups,"parameters":normalized_parameters});
    if let Some(token) = client_token {
        let saved: Option<(String, String)> = db.query_row(
            "SELECT request,definition_id FROM logs_query_definition_tokens WHERE account=?1 AND region=?2 AND token=?3",
            params![ctx.account,ctx.region,token], |r| Ok((r.get(0)?,r.get(1)?)),
        ).optional()?;
        if let Some((original, id)) = saved {
            if serde_json::from_str::<Value>(&original)? != request {
                return Err(invalid(
                    "clientToken was already used for a different query definition",
                ));
            }
            return Ok(json!({"queryDefinitionId":id}));
        }
    }
    let mut document = request.clone();
    let definition_id = id
        .map(str::to_owned)
        .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
    document["queryDefinitionId"] = json!(definition_id);
    document["lastModified"] = json!(now());
    if id.is_some() {
        if db.execute(
            "UPDATE logs_query_definitions SET document=?4 WHERE account=?1 AND region=?2 AND id=?3",
            params![ctx.account,ctx.region,definition_id,document.to_string()],
        )? == 0 {
            return Err(missing());
        }
    } else {
        db.execute(
            "INSERT INTO logs_query_definitions(id,account,region,document) VALUES(?1,?2,?3,?4)",
            params![definition_id, ctx.account, ctx.region, document.to_string()],
        )?;
    }
    if let Some(token) = client_token {
        db.execute("INSERT INTO logs_query_definition_tokens(account,region,token,request,definition_id) VALUES(?1,?2,?3,?4,?5)",
            params![ctx.account,ctx.region,token,request.to_string(),definition_id])?;
    }
    Ok(json!({"queryDefinitionId":definition_id}))
}

fn describe(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let language = language(input)?;
    let prefix = input
        .get("queryDefinitionNamePrefix")
        .map(|_| text(input, "queryDefinitionNamePrefix", 1, 255))
        .transpose()?;
    let maximum = input
        .get("maxResults")
        .map(|v| {
            v.as_u64()
                .filter(|v| (1..=1000).contains(v))
                .ok_or_else(|| invalid("Invalid maxResults"))
        })
        .transpose()?
        .unwrap_or(1000) as usize;
    let mut filters = input.clone();
    filters.as_object_mut().expect("input").remove("maxResults");
    let scope = scope(ctx, "DescribeQueryDefinitions", &filters, "");
    let after = token(input, &scope)?
        .map(|v| text(&v, "key", 1, 256).map(str::to_owned))
        .transpose()?;
    let mut statement = db.prepare("SELECT document FROM logs_query_definitions WHERE account=?1 AND region=?2 AND id>?3 ORDER BY id")?;
    let rows = statement.query_map(
        params![ctx.account, ctx.region, after.unwrap_or_default()],
        |r| r.get::<_, String>(0),
    )?;
    let mut definitions = Vec::new();
    let mut next = None;
    for row in rows {
        let document = row?;
        let document: Value = serde_json::from_str(&document)?;
        if language.is_some_and(|v| document["queryLanguage"] != v)
            || prefix.is_some_and(|v| !document["name"].as_str().unwrap_or_default().starts_with(v))
        {
            continue;
        }
        if definitions.len() == maximum {
            let last: &Value = &definitions[maximum - 1];
            next = Some(encode(&scope, json!({"key":last["queryDefinitionId"]})));
            break;
        }
        definitions.push(document);
    }
    let mut response = json!({"queryDefinitions":definitions});
    if let Some(next) = next {
        response["nextToken"] = json!(next);
    }
    Ok(response)
}

fn missing() -> Error {
    Error::new(
        "ResourceNotFoundException",
        "The specified query definition does not exist",
    )
}

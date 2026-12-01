use super::*;

pub(super) fn select(
    db: &Connection,
    ctx: &Context,
    input: &Value,
) -> Result<(Vec<String>, Option<String>), Error> {
    if input.get("SecretIdList").is_some() == input.get("Filters").is_some() {
        return Err(invalid("Supply exactly one of SecretIdList and Filters"));
    }
    let mut next = None;
    let ids = if let Some(ids) = input.get("SecretIdList") {
        if input.get("MaxResults").is_some() || input.get("NextToken").is_some() {
            return Err(invalid("Pagination requires Filters"));
        }
        let ids = ids
            .as_array()
            .filter(|ids| (1..=20).contains(&ids.len()))
            .ok_or_else(|| invalid("SecretIdList requires 1 to 20 identifiers"))?;
        let mut seen = BTreeSet::new();
        ids.iter()
            .map(|id| {
                let id = id
                    .as_str()
                    .filter(|id| !id.is_empty() && id.len() <= 2048)
                    .ok_or_else(|| invalid("Invalid secret identifier"))?;
                if !seen.insert(id) {
                    return Err(Error::new(
                        "InvalidRequestException",
                        "SecretIdList must not contain duplicate identifiers",
                    ));
                }
                Ok(id.to_owned())
            })
            .collect::<Result<Vec<_>, _>>()?
    } else {
        let filters = validate_filters(&input["Filters"])?;
        let limit = match input.get("MaxResults") {
            None => 20,
            Some(value) => value
                .as_u64()
                .filter(|limit| (1..=20).contains(limit))
                .ok_or_else(|| invalid("MaxResults must be 1 to 20"))?
                as usize,
        };
        let offset = match input.get("NextToken") {
            None => 0,
            Some(value) => value
                .as_str()
                .filter(|token| !token.is_empty() && token.bytes().all(|c| c.is_ascii_digit()))
                .and_then(|token| token.parse::<usize>().ok())
                .ok_or_else(|| Error::new("InvalidNextTokenException", "Invalid next token"))?,
        };
        let mut statement = db.prepare(
            "SELECT document FROM secrets WHERE account=?1 AND region=?2
             AND json_extract(document,'$.DeletedDate') IS NULL
             ORDER BY json_extract(document,'$.CreatedDate'),name",
        )?;
        let mut rows = statement.query(params![ctx.account, ctx.region])?;
        let mut ids = Vec::new();
        let mut matched = 0;
        while let Some(row) = rows.next()? {
            let secret: Value = serde_json::from_str(&row.get::<_, String>(0)?)?;
            let mut matches = true;
            for filter in filters {
                matches &= matches_filter(&secret, filter)?;
            }
            if !matches {
                continue;
            }
            if matched >= offset {
                if ids.len() == limit {
                    next = Some(matched.to_string());
                    break;
                }
                ids.push(required(&secret, "ARN")?.to_owned());
            }
            matched += 1;
        }
        ids
    };
    Ok((ids, next))
}

pub(super) fn get(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let (ids, next) = select(db, ctx, input)?;
    let mut values = Vec::new();
    let mut errors = Vec::new();
    for id in ids {
        // A failed access-metadata write must not retain half of a read while
        // successful entries in the same batch still commit.
        db.execute_batch("SAVEPOINT secret_batch_read")?;
        match get_secret_value(db, ctx, &json!({"SecretId":id})) {
            Ok(value) => {
                db.execute_batch("RELEASE SAVEPOINT secret_batch_read")?;
                values.push(value);
            }
            Err(error) => {
                db.execute_batch(
                    "ROLLBACK TO SAVEPOINT secret_batch_read; RELEASE SAVEPOINT secret_batch_read",
                )?;
                let code = if error.code == "InternalError" {
                    "InternalServiceError"
                } else {
                    &error.code
                };
                errors.push(json!({"SecretId":id,"ErrorCode":code,"Message":error.message}));
            }
        }
    }
    let mut result = json!({"SecretValues":values,"Errors":errors});
    if let Some(next) = next {
        result["NextToken"] = json!(next);
    }
    Ok(result)
}

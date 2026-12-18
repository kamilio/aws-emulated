use super::*;

pub(super) fn describe(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let batches = action == "DescribeImportTaskBatches";
    let page_size = if batches && input.get("limit").is_none_or(Value::is_null) {
        10
    } else {
        limit(input, 50)?
    };
    let import_id = match input.get("importId").filter(|v| !v.is_null()) {
        Some(value) => {
            let id = value
                .as_str()
                .filter(|id| {
                    !id.is_empty()
                        && id.len() <= 256
                        && id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
                })
                .ok_or_else(|| invalid("Invalid importId"))?;
            Some(id)
        }
        None if batches => return Err(invalid("importId is required")),
        None => None,
    };
    let valid_status = |value: &Value| {
        value
            .as_str()
            .is_some_and(|s| matches!(s, "IN_PROGRESS" | "CANCELLED" | "COMPLETED" | "FAILED"))
    };
    if !batches {
        if let Some(value) = input.get("importStatus").filter(|v| !v.is_null()) {
            if !valid_status(value) {
                return Err(invalid("Invalid importStatus"));
            }
        }
        if input
            .get("importSourceArn")
            .is_some_and(|v| !v.is_null() && !v.is_string())
        {
            return Err(invalid("Invalid importSourceArn"));
        }
    }
    let statuses = if batches {
        input
            .get("batchImportStatus")
            .filter(|v| !v.is_null())
            .map(|value| {
                let values = value
                    .as_array()
                    .ok_or_else(|| invalid("Invalid batchImportStatus"))?;
                if !values.iter().all(valid_status) {
                    return Err(invalid("Invalid batchImportStatus"));
                }
                Ok::<_, Error>(value.to_string())
            })
            .transpose()?
    } else {
        None
    };
    let scope = scope(ctx, action, input, "");
    let cursor = token(input, &scope)?;
    if batches {
        let source: Option<String> = db
            .query_row(
                "SELECT source FROM logs_imports WHERE id=?1 AND account=?2 AND region=?3",
                params![import_id, ctx.account, ctx.region],
                |r| r.get(0),
            )
            .optional()?;
        let source = source
            .ok_or_else(|| Error::new("ResourceNotFoundException", "Import task does not exist"))?;
        let after = cursor
            .as_ref()
            .map(|v| {
                v["number"]
                    .as_i64()
                    .filter(|n| *n >= 0)
                    .ok_or_else(invalid_next_token)
            })
            .transpose()?;
        let mut stmt = db.prepare(
            "SELECT number,document FROM logs_import_batches WHERE task=?1 AND (?2 IS NULL OR number>?2) AND (?3 IS NULL OR status IN (SELECT value FROM json_each(?3))) ORDER BY number LIMIT ?4",
        )?;
        let rows = stmt
            .query_map(
                params![import_id, after, statuses, (page_size + 1) as i64],
                |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?)),
            )?
            .collect::<Result<Vec<_>, _>>()?;
        let more = rows.len() > page_size;
        let mut result = json!({"importSourceArn":source,"importId":import_id,"importBatches":[]});
        if more {
            result["nextToken"] = json!(encode(&scope, json!({"number":rows[page_size - 1].0})));
        }
        result["importBatches"] = Value::Array(
            rows.into_iter()
                .take(page_size)
                .map(|(_, document)| serde_json::from_str(&document))
                .collect::<Result<Vec<Value>, _>>()?,
        );
        Ok(result)
    } else {
        let after = cursor
            .as_ref()
            .map(|v| {
                let created = v["created"].as_i64().ok_or_else(invalid_next_token)?;
                let id = v["id"].as_str().ok_or_else(invalid_next_token)?;
                Ok::<_, Error>((created, id))
            })
            .transpose()?;
        let watermark = cursor
            .as_ref()
            .map(|v| v["watermark"].as_i64().ok_or_else(invalid_next_token))
            .transpose()?
            .unwrap_or_else(now);
        let mut stmt = db.prepare(
            "SELECT created,id,document FROM logs_imports WHERE account=?1 AND region=?2 AND created<=?3 AND (?4 IS NULL OR id=?4) AND (?5 IS NULL OR status=?5) AND (?6 IS NULL OR source=?6) AND (?7 IS NULL OR created<?7 OR (created=?7 AND id>?8)) ORDER BY created DESC,id LIMIT ?9",
        )?;
        let rows = stmt
            .query_map(
                params![
                    ctx.account,
                    ctx.region,
                    watermark,
                    import_id,
                    input["importStatus"].as_str(),
                    input["importSourceArn"].as_str(),
                    after.map(|v| v.0),
                    after.map(|v| v.1),
                    (page_size + 1) as i64,
                ],
                |r| {
                    Ok((
                        r.get::<_, i64>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                    ))
                },
            )?
            .collect::<Result<Vec<_>, _>>()?;
        let more = rows.len() > page_size;
        let mut result = json!({"imports":[]});
        if more {
            let (created, id, _) = &rows[page_size - 1];
            result["nextToken"] = json!(encode(
                &scope,
                json!({"created":created,"id":id,"watermark":watermark})
            ));
        }
        result["imports"] = Value::Array(
            rows.into_iter()
                .take(page_size)
                .map(|(_, _, document)| serde_json::from_str(&document))
                .collect::<Result<Vec<Value>, _>>()?,
        );
        Ok(result)
    }
}

//! Account configuration only. Classic metrics and Firehose streams remain independent.
use super::*;

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let stored: Option<String> = db
        .query_row(
            "SELECT document FROM cloudwatch_enrichment WHERE account=?1 AND region=?2",
            params![ctx.account, ctx.region],
            |row| row.get(0),
        )
        .optional()?;
    let previous: Value = match stored {
        Some(raw) => serde_json::from_str(&raw)?,
        None => json!({"Status":"Stopped"}),
    };
    let running = previous["Status"] == "Running";
    if action == "GetOTelEnrichment" {
        return Ok(previous);
    }
    if action == "UpdateOTelEnrichment" && !running {
        let mut error = Error::new("ResourceNotFoundException", "Enrichment is not running");
        error.status = axum::http::StatusCode::NOT_FOUND;
        return Err(error);
    }
    let timestamp = now();
    let mut config = if action == "StopOTelEnrichment" {
        if !running {
            return Ok(json!({}));
        }
        json!({"Status":"Stopped","UpdatedAt":timestamp})
    } else {
        let mut next = json!({"Status":"Running","UpdatedAt":timestamp,"CreatedAt":previous["CreatedAt"].as_f64().unwrap_or(timestamp)});
        let mut count = 0;
        for field in ["IncludeFilters", "ExcludeFilters"] {
            let filters = streams::filters(input, field)
                .map_err(|e| Error::new("ValidationException", e.message))?;
            let list = filters.as_array().expect("validated filters");
            count += list.len();
            if count > 100
                || list.iter().any(|f| {
                    f["MetricNames"]
                        .as_array()
                        .is_some_and(|names| names.len() > 100)
                })
            {
                return Err(Error::new(
                    "ValidationException",
                    "Enrichment allows 100 filters in total and 100 metric names per filter",
                ));
            }
            if !list.is_empty() {
                next[field] = filters;
            }
        }
        if running && action == "StartOTelEnrichment" {
            let mut response = previous;
            response.as_object_mut().unwrap().remove("Status");
            return Ok(response);
        }
        next
    };
    db.execute(
        "INSERT INTO cloudwatch_enrichment(account,region,document) VALUES(?1,?2,?3)
        ON CONFLICT(account,region) DO UPDATE SET document=excluded.document",
        params![ctx.account, ctx.region, config.to_string()],
    )?;
    if action == "StopOTelEnrichment" {
        return Ok(json!({}));
    }
    config.as_object_mut().unwrap().remove("Status");
    Ok(config)
}

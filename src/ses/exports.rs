//! Durable local SES exports. Downloads use five-minute local URLs.
use super::*;
use axum::response::{IntoResponse, Response};
use std::sync::Weak;

const KIND: &str = "export-job";

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if action == "CreateExportJob" {
        let source = &input["ExportDataSource"];
        let kind = match (
            source.get("MetricsDataSource"),
            source.get("MessageInsightsDataSource"),
        ) {
            (Some(v), None) => {
                metrics::validate(v)?;
                "METRICS_DATA"
            }
            (None, Some(v)) => {
                insights::validate(v)?;
                "MESSAGE_INSIGHTS"
            }
            _ => return Err(invalid("Specify one export data source")),
        };
        let destination = &input["ExportDestination"];
        if destination.get("S3Url").is_some()
            || !matches!(required(destination, "DataFormat")?, "CSV" | "JSON")
        {
            return Err(invalid("Specify CSV or JSON without an S3Url"));
        }
        let id = uuid::Uuid::new_v4().to_string();
        let job = json!({"JobId":id,"JobStatus":"CREATED","CreatedTimestamp":now(),"ExportSourceType":kind,
            "ExportDataSource":source,"ExportDestination":destination});
        save(db, ctx, KIND, &id, &job)?;
        return Ok(json!({"JobId":id}));
    }
    if action == "ListExportJobs" {
        let mut jobs = tenants::resources(db, ctx, KIND)?;
        for (key, allowed) in [
            (
                "ExportSourceType",
                &["METRICS_DATA", "MESSAGE_INSIGHTS"][..],
            ),
            (
                "JobStatus",
                &["CREATED", "PROCESSING", "COMPLETED", "CANCELLED", "FAILED"][..],
            ),
        ] {
            if input.get(key).is_some() {
                let value = required(input, key)?;
                if !allowed.contains(&value) {
                    return Err(invalid(format!("Invalid {key}")));
                }
                jobs.retain(|j| j[key] == value);
            }
        }
        jobs.sort_by(|a, b| {
            b["CreatedTimestamp"]
                .as_f64()
                .partial_cmp(&a["CreatedTimestamp"].as_f64())
                .unwrap()
        });
        for job in &mut jobs {
            job.as_object_mut().unwrap().retain(|k, _| {
                matches!(
                    k.as_str(),
                    "JobId"
                        | "JobStatus"
                        | "ExportSourceType"
                        | "CreatedTimestamp"
                        | "CompletedTimestamp"
                )
            });
        }
        return tenants::page(ctx, action, input, "ExportJobs", jobs);
    }
    let id = required(input, "JobId")?;
    let mut job = load(db, ctx, KIND, id)?;
    if action == "CancelExportJob" {
        if !matches!(job["JobStatus"].as_str(), Some("CREATED" | "PROCESSING")) {
            return Err(invalid("Export job has already finished"));
        }
        job["JobStatus"] = json!("CANCELLED");
        job["CompletedTimestamp"] = json!(now());
        save(db, ctx, KIND, id, &job)?;
        return Ok(json!({}));
    }
    if job["JobStatus"] == "COMPLETED" {
        let link = uuid::Uuid::new_v4().to_string();
        db.execute("DELETE FROM ses_export_links WHERE expires<=?1", [now()])?;
        db.execute(
            "INSERT INTO ses_export_links(id,job,expires) VALUES(?1,?2,?3)",
            params![link, id, now() + 300.0],
        )?;
        job["ExportDestination"]["S3Url"] = json!(format!(
            "{}/v2/email/export-files/{link}",
            ctx.endpoint.trim_end_matches('/')
        ));
    }
    Ok(job)
}

pub(super) fn download(store: &Store, id: &str) -> Result<Response, Error> {
    let file:Option<(String,Vec<u8>)>=store.lock()?.query_row(
        "SELECT format,body FROM ses_export_links JOIN ses_export_files USING(job) WHERE id=?1 AND expires>?2",
        params![id,now()],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    let Some((format, body)) = file else {
        return Ok(axum::http::StatusCode::NOT_FOUND.into_response());
    };
    let mime = if format == "CSV" {
        "text/csv; charset=utf-8"
    } else {
        "application/x-ndjson"
    };
    Ok((
        [("content-type", mime), ("cache-control", "no-store")],
        body,
    )
        .into_response())
}

fn encode(rows: &[Value], format: &str) -> Result<Vec<u8>, Error> {
    let mut body = Vec::new();
    if format == "CSV" {
        if let Some(first) = rows.first() {
            let keys: Vec<_> = first.as_object().unwrap().keys().collect();
            let mut csv = csv::Writer::from_writer(&mut body);
            let error = |e: csv::Error| Error::internal(e.to_string());
            csv.write_record(&keys).map_err(error)?;
            for row in rows {
                csv.write_record(keys.iter().map(|k| {
                    let value = &row[k.as_str()];
                    value
                        .as_str()
                        .map(str::to_owned)
                        .unwrap_or_else(|| value.to_string())
                }))
                .map_err(error)?;
            }
            csv.flush().map_err(|e| Error::internal(e.to_string()))?;
        }
    } else {
        for row in rows {
            serde_json::to_writer(&mut body, row)?;
            body.push(b'\n');
        }
    }
    Ok(body)
}

fn progress(store: &Store) -> Result<(), Error> {
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let pending:Option<(String,String,String,String)>=tx.query_row(
        "SELECT account,region,name,document FROM ses_resources WHERE kind='export-job'
        AND json_extract(document,'$.JobStatus') IN ('CREATED','PROCESSING') ORDER BY created LIMIT 1",[],
        |r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).optional()?;
    let Some((account, region, id, document)) = pending else {
        return Ok(());
    };
    let ctx = Context {
        account,
        region,
        identity: None,
        access_key: String::new(),
        endpoint: String::new(),
    };
    let mut job: Value = serde_json::from_str(&document)?;
    if job["JobStatus"] == "CREATED" {
        job["JobStatus"] = json!("PROCESSING");
    } else {
        let source = &job["ExportDataSource"];
        let result = if let Some(metrics) = source.get("MetricsDataSource") {
            metrics::export(&tx, &ctx, metrics).map(|rows| (rows.len(), rows))
        } else {
            insights::export(&tx, &ctx, &source["MessageInsightsDataSource"])
        };
        match result {
            Ok((processed, rows)) => {
                let format = required(&job["ExportDestination"], "DataFormat")?;
                let body = encode(&rows, format)?;
                tx.execute(
                    "INSERT INTO ses_export_files(job,format,body) VALUES(?1,?2,?3)",
                    params![id, format, body],
                )?;
                job["Statistics"] =
                    json!({"ProcessedRecordsCount":processed,"ExportedRecordsCount":rows.len()});
                job["JobStatus"] = json!("COMPLETED");
            }
            Err(e) => {
                job["JobStatus"] = json!("FAILED");
                job["FailureInfo"] = json!({"ErrorMessage":e.message});
            }
        }
        job["CompletedTimestamp"] = json!(now());
    }
    save(&tx, &ctx, KIND, &id, &job)?;
    tx.commit()?;
    Ok(())
}

/// Resume unfinished exports after startup, including jobs already in PROCESSING.
pub async fn run_exports(store: Weak<Store>) {
    loop {
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        let Some(store) = store.upgrade() else { break };
        match tokio::task::spawn_blocking(move || progress(&store)).await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => tracing::error!(%error,"SES export progress failed"),
            Err(error) => tracing::error!(%error,"SES export worker failed"),
        }
    }
}

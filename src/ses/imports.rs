//! Local imports finish within the request transaction. A job and its changes
//! become visible together, including any failed-record object in S3.
use super::*;

const KIND: &str = "import-job";

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    match action {
        "GetImportJob" => load(db, ctx, KIND, required(input, "JobId")?),
        "ListImportJobs" => {
            let filter = match input.get("ImportDestinationType").and_then(Value::as_str) {
                None => None,
                Some("SUPPRESSION_LIST") => Some("SuppressionListDestination"),
                Some("CONTACT_LIST") => Some("ContactListDestination"),
                _ => return Err(invalid("Invalid ImportDestinationType")),
            };
            let mut jobs = tenants::resources(db, ctx, KIND)?;
            jobs.retain(|job| filter.is_none_or(|key| job["ImportDestination"].get(key).is_some()));
            jobs.sort_by(|a, b| {
                b["CreatedTimestamp"]
                    .as_f64()
                    .partial_cmp(&a["CreatedTimestamp"].as_f64())
                    .unwrap()
            });
            for job in &mut jobs {
                for key in ["ImportDataSource", "FailureInfo", "CompletedTimestamp"] {
                    job.as_object_mut().unwrap().remove(key);
                }
            }
            tenants::page(ctx, action, input, "ImportJobs", jobs)
        }
        "CreateImportJob" => create_job(db, ctx, input),
        _ => Err(Error::unsupported(action)),
    }
}

fn create_job(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let destination = &input["ImportDestination"];
    let operation = match (
        destination.get("ContactListDestination"),
        destination.get("SuppressionListDestination"),
    ) {
        (Some(list), None) => {
            let id = required(list, "ContactListName")?;
            load(db, ctx, "contact-list", id).map_err(|e| {
                if e.code == "NotFoundException" {
                    invalid("Contact list does not exist")
                } else {
                    e
                }
            })?;
            required(list, "ContactListImportAction")?
        }
        (None, Some(list)) => required(list, "SuppressionListImportAction")?,
        _ => return Err(invalid("Specify exactly one import destination")),
    };
    if !matches!(operation, "PUT" | "DELETE") {
        return Err(invalid("Invalid import action"));
    }
    let source = &input["ImportDataSource"];
    let format = required(source, "DataFormat")?;
    if !matches!(format, "CSV" | "JSON") {
        return Err(invalid("Invalid import format"));
    }
    let (bucket, key) = required(source, "S3Url")?
        .strip_prefix("s3://")
        .and_then(|s| s.split_once('/'))
        .filter(|(b, k)| !b.is_empty() && !k.is_empty())
        .ok_or_else(|| invalid("Expected s3://bucket/key"))?;
    let id = uuid::Uuid::new_v4().to_string();
    let mut job = json!({"JobId":id,"ImportDestination":destination,"ImportDataSource":source,
        "CreatedTimestamp":now(),"ProcessedRecordsCount":0,"FailedRecordsCount":0});
    db.execute_batch("SAVEPOINT ses_import")?;
    let result = crate::s3::source_object(db, ctx, bucket, key, None, 100 * 1024 * 1024)
        .and_then(|bytes| import_rows::apply(db, ctx, destination, format, &bytes));
    match result {
        Ok((processed, failed, count)) => {
            job["ProcessedRecordsCount"] = json!(processed);
            job["FailedRecordsCount"] = json!(count);
            job["JobStatus"] = json!("COMPLETED");
            if count > 0 {
                let report = format!("ses-import-failures/{id}.{}", format.to_ascii_lowercase());
                crate::s3::put_delivery_object(
                    db, ctx, bucket, &report, &failed, None, None, None,
                )?;
                job["FailureInfo"] =
                    json!({"FailedRecordsS3Url":format!("s3://{bucket}/{report}")});
            }
        }
        Err(e) if e.status.is_client_error() => {
            db.execute_batch("ROLLBACK TO ses_import")?;
            job["JobStatus"] = json!("FAILED");
            job["FailureInfo"] = json!({"ErrorMessage":e.message});
        }
        Err(e) => return Err(e),
    }
    db.execute_batch("RELEASE ses_import")?;
    job["CompletedTimestamp"] = json!(now());
    save(db, ctx, KIND, &id, &job)?;
    Ok(json!({"JobId":id}))
}

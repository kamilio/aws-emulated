//! Local export task admission and lifecycle. Parquet/S3 transfer is unavailable.
use super::*;
const KIND: &str = "export-task";
const LIMITATION: &str = "Local RDS does not implement Parquet export or transfer to S3; no data was exported. IAM and KMS access were not evaluated.";

pub(super) fn handle(db: &Connection, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    let mut tasks = list(db, ctx, KIND)?;
    let now = chrono::Utc::now();
    for task in &mut tasks {
        if task["Status"] == "STARTING" {
            let deadline = backups::time(&task["TaskStartTime"])? + chrono::Duration::seconds(5);
            if now >= deadline {
                task["Status"] = json!("FAILED");
                task["FailureCause"] = json!(LIMITATION);
                task["TaskEndTime"] = json!(deadline.to_rfc3339());
                save(db, ctx, KIND, required(task, "ExportTaskIdentifier")?, task)?;
            }
        }
    }
    if action == "DescribeExportTasks" {
        if let Some(id) = text(input, "ExportTaskIdentifier") {
            tasks.retain(|t| t["ExportTaskIdentifier"] == id);
            if tasks.is_empty() { return Err(Error::new("ExportTaskNotFoundFault", "Export task not found")); }
        }
        for field in ["SourceArn", "SourceType"] {
            if let Some(value) = text(input, field) {
                if field == "SourceType" && !matches!(value, "SNAPSHOT" | "CLUSTER") { return Err(invalid("Invalid SourceType")); }
                tasks.retain(|t| t[field] == value);
            }
        }
        for filter in members(input, "Filters")?.into_values() {
            let field = match required(&filter, "Name")? {
                "export-task-identifier" => "ExportTaskIdentifier",
                "s3-bucket" => "S3Bucket",
                "source-arn" => "SourceArn",
                "status" => "Status",
                _ => return Err(invalid("Unsupported export task filter")),
            };
            let values = members(&filter, "Values")?.into_values().map(|v| required(&v, "Value").map(str::to_owned)).collect::<Result<Vec<_>, _>>()?;
            if values.is_empty() { return Err(invalid("Filter Values cannot be empty")); }
            if field == "Status" && values.iter().any(|v| !matches!(v.as_str(), "canceled" | "canceling" | "complete" | "failed" | "in_progress" | "starting")) {
                return Err(invalid("Status filter values must be lowercase export statuses"));
            }
            tasks.retain(|t| values.iter().any(|v| if field == "Status" { t[field] == v.to_ascii_uppercase() } else { t[field] == *v }));
        }
        return page(ctx, action, input, "ExportTasks", tasks);
    }
    let id = required(input, "ExportTaskIdentifier")?;
    if action == "CancelExportTask" {
        let mut task = tasks.into_iter().find(|t| t["ExportTaskIdentifier"] == id)
            .ok_or_else(|| Error::new("ExportTaskNotFoundFault", "Export task not found"))?;
        if !matches!(text(&task, "Status"), Some("STARTING" | "IN_PROGRESS")) {
            return Err(Error::new("InvalidExportTaskStateFault", "Only active export tasks can be canceled"));
        }
        task["Status"] = json!("CANCELED");
        task["TaskEndTime"] = json!(now.to_rfc3339());
        save(db, ctx, KIND, id, &task)?;
        return Ok(task);
    }
    if id.len() > 60 || !id.as_bytes()[0].is_ascii_alphabetic()
        || !id.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'-') || id.ends_with('-') || id.contains("--") {
        return Err(invalid("Invalid ExportTaskIdentifier"));
    }
    if tasks.iter().any(|t| t["ExportTaskIdentifier"] == id) { return Err(Error::new("ExportTaskAlreadyExistsFault", "Export task already exists")); }
    let source_arn = required(input, "SourceArn")?;
    let (kind, source_id) = resource(ctx, source_arn)?;
    if !matches!(kind, "cluster" | "cluster-snapshot" | "snapshot") { return Err(invalid("SourceArn must identify a cluster or snapshot")); }
    let source = load(db, ctx, kind, source_id)?;
    if source["Status"] != "available" || !matches!(text(&source, "Engine"), Some("aurora" | "aurora-mysql" | "aurora-postgresql")) {
        return Err(Error::new("InvalidExportSourceStateFault", "Source must be an available local Aurora cluster or snapshot"));
    }
    let bucket = required(input, "S3BucketName")?;
    if !(3..=63).contains(&bucket.len()) || !bucket.bytes().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || b".-".contains(&c))
        || !bucket.as_bytes()[0].is_ascii_alphanumeric() || !bucket.as_bytes()[bucket.len()-1].is_ascii_alphanumeric()
        || bucket.contains("..") || bucket.contains(".-") || bucket.contains("-.") || bucket.parse::<std::net::Ipv4Addr>().is_ok() {
        return Err(Error::new("InvalidS3BucketFault", "Invalid S3 bucket name"));
    }
    let role = required(input, "IamRoleArn")?;
    let parts = role.splitn(6, ':').collect::<Vec<_>>();
    if parts.len() != 6 || parts[0] != "arn" || parts[1] != ctx.partition() || parts[2] != "iam" || !parts[3].is_empty()
        || parts[4].len() != 12 || !parts[4].bytes().all(|c| c.is_ascii_digit()) || !parts[5].starts_with("role/") || parts[5].len() <= 5 {
        return Err(invalid("Invalid IamRoleArn"));
    }
    let kms = required(input, "KmsKeyId")?;
    let only = members(input, "ExportOnly")?.into_values().map(|v| required(&v, "Value").map(str::to_owned)).collect::<Result<Vec<_>, _>>()?;
    let max_parts = if source["Engine"] == "aurora-postgresql" { 3 } else { 2 };
    if only.iter().any(|v| v.split('.').count() > max_parts || v.split('.').any(str::is_empty)) {
        return Err(Error::new("InvalidExportOnlyFault", "Invalid database, schema or table selection"));
    }
    let mut task = json!({"ExportTaskIdentifier":id,"SourceArn":source_arn,"SourceType":if kind == "cluster" {"CLUSTER"} else {"SNAPSHOT"},
        "S3Bucket":bucket,"IamRoleArn":role,"KmsKeyId":kms,"Status":"STARTING","PercentProgress":0,"TotalExtractedDataInGB":0,
        "TaskStartTime":now.to_rfc3339(),"WarningMessage":LIMITATION});
    if kind != "cluster" { task["SnapshotTime"] = source["SnapshotCreateTime"].clone(); }
    if let Some(prefix) = text(input, "S3Prefix") { task["S3Prefix"] = json!(prefix); }
    if !only.is_empty() { task["ExportOnly"] = json!(only); }
    save(db, ctx, KIND, id, &task)?;
    Ok(task)
}

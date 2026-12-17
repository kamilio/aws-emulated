//! Native S3 ResultWriter checkpoints share the Map Run's SQLite transaction.
use super::*;

fn failure(message: impl Into<String>) -> Error {
    Error::new("States.ResultWriterFailed", message)
}

pub(super) fn validate(writer: &Value) -> Result<(), Error> {
    let fields = writer
        .as_object()
        .ok_or_else(|| definition::bad("ResultWriter must be an object"))?;
    if fields
        .keys()
        .any(|k| !matches!(k.as_str(), "Resource" | "Parameters" | "WriterConfig"))
    {
        return Err(Error::unsupported("ResultWriter field"));
    }
    let export = fields.contains_key("Resource") || fields.contains_key("Parameters");
    if !export && !fields.contains_key("WriterConfig") {
        return Err(definition::bad(
            "ResultWriter must specify WriterConfig or S3 Resource and Parameters",
        ));
    }
    if export {
        if !matches!(
            writer["Resource"].as_str(),
            Some(
                "arn:aws:states:::s3:putObject"
                    | "arn:aws-cn:states:::s3:putObject"
                    | "arn:aws-us-gov:states:::s3:putObject"
            )
        ) {
            return Err(Error::unsupported(
                "ResultWriter Resource must be an S3 putObject integration",
            ));
        }
        #[cfg(not(feature = "s3"))]
        return Err(Error::unsupported("ResultWriter requires the S3 feature"));
    }
    if export {
        let parameters = writer["Parameters"]
            .as_object()
            .ok_or_else(|| definition::bad("ResultWriter Parameters must be an object"))?;
        if parameters
            .keys()
            .any(|k| !matches!(k.as_str(), "Bucket" | "Bucket.$" | "Prefix" | "Prefix.$"))
        {
            return Err(Error::unsupported("ResultWriter S3 parameter"));
        }
        if parameters.contains_key("Bucket") == parameters.contains_key("Bucket.$") {
            return Err(definition::bad(
                "ResultWriter requires exactly one of Bucket and Bucket.$",
            ));
        }
        data::validate_template(&writer["Parameters"]).map_err(|e| definition::bad(e.message))?;
        for field in ["Bucket", "Prefix"] {
            if let Some(value) = parameters.get(field) {
                if !value.is_string() || field == "Bucket" && value.as_str() == Some("") {
                    return Err(definition::bad(format!(
                        "ResultWriter {field} must be a string{}",
                        if field == "Bucket" {
                            " and nonempty"
                        } else {
                            ""
                        }
                    )));
                }
            }
        }
    }
    if let Some(config) = writer.get("WriterConfig") {
        let config = config
            .as_object()
            .ok_or_else(|| definition::bad("WriterConfig must be an object"))?;
        if config
            .keys()
            .any(|k| !matches!(k.as_str(), "Transformation" | "OutputType"))
        {
            return Err(Error::unsupported("ResultWriter WriterConfig field"));
        }
        if config
            .get("Transformation")
            .is_some_and(|v| !matches!(v.as_str(), Some("NONE" | "COMPACT" | "FLATTEN")))
        {
            return Err(definition::bad("Invalid ResultWriter Transformation"));
        }
        if config
            .get("OutputType")
            .is_some_and(|v| !matches!(v.as_str(), Some("JSON" | "JSONL")))
        {
            return Err(definition::bad("Invalid ResultWriter OutputType"));
        }
    }
    Ok(())
}

pub(super) fn configure(
    writer: &Value,
    input: &Value,
    context: &Value,
    variables: &Value,
) -> Result<Value, Error> {
    if writer.get("Resource").is_none() {
        return Ok(
            json!({"Preview":true,"Transformation":writer["WriterConfig"]["Transformation"].as_str().unwrap_or("COMPACT"),"OutputType":writer["WriterConfig"]["OutputType"].as_str().unwrap_or("JSON")}),
        );
    }
    let parameters = data::template(&writer["Parameters"], input, context, variables)?;
    let bucket = parameters["Bucket"]
        .as_str()
        .filter(|v| !v.is_empty() && v.len() <= 255)
        .ok_or_else(|| failure("ResultWriter Bucket must be a nonempty bucket name"))?;
    let prefix = match parameters.get("Prefix") {
        Some(value) => value
            .as_str()
            .ok_or_else(|| failure("ResultWriter Prefix must be a string"))?,
        None => "",
    };
    // Leave room for the Map Run UUID and bounded result-file suffix.
    if prefix.len() + 1 + 36 + 1 + "SUCCEEDED_".len() + 20 + ".json".len() > 1024 {
        return Err(failure(
            "ResultWriter Prefix leaves no room for generated object names",
        ));
    }
    Ok(
        json!({"Bucket":bucket,"Prefix":prefix,"Transformation":writer["WriterConfig"]["Transformation"].as_str().unwrap_or("NONE"),"OutputType":writer["WriterConfig"]["OutputType"].as_str().unwrap_or("JSON"),
        "cursor":-1,"pendingCursor":0,"files":{"SUCCEEDED":[],"FAILED":[],"PENDING":[]},"parts":{"SUCCEEDED":0,"FAILED":0,"PENDING":0},"itemsWritten":0,"executionsWritten":0,"successfulItems":0,"successfulExecutions":0,"complete":false}),
    )
}

/// Keep prior successes; each failed/pending export belongs only to its current attempt.
pub(super) fn reset(internal: &mut Value) {
    let Some(writer) = internal.get_mut("resultWriter") else {
        return;
    };
    if writer["Preview"] == true {
        return;
    }
    writer["cursor"] = json!(-1);
    writer["pendingCursor"] = json!(0);
    writer["complete"] = json!(false);
    writer["files"]["FAILED"] = json!([]);
    writer["files"]["PENDING"] = json!([]);
    writer["itemsWritten"] = writer["successfulItems"].clone();
    writer["executionsWritten"] = writer["successfulExecutions"].clone();
}

pub(super) fn write(
    db: &Connection,
    ctx: &Context,
    doc: &mut Value,
    internal: &mut Value,
) -> Result<Option<Value>, Error> {
    if internal["resultWriter"]["Preview"] == true {
        return preview(db, doc, &internal["resultWriter"]).map(Some);
    }
    #[cfg(feature = "s3")]
    {
        db.execute_batch("SAVEPOINT stepfunctions_result_writer")?;
        let result = checkpoint(db, ctx, doc, internal);
        if result.is_err() {
            db.execute_batch("ROLLBACK TO stepfunctions_result_writer")?;
        }
        db.execute_batch("RELEASE stepfunctions_result_writer")?;
        result.map_err(|e| failure(e.message))
    }
    #[cfg(not(feature = "s3"))]
    {
        let _ = (db, ctx, doc, internal);
        Err(failure("ResultWriter requires the S3 feature"))
    }
}

fn metadata(doc: &Value) -> Value {
    let mut result = json!({});
    for (source, target) in [
        ("executionArn", "ExecutionArn"),
        ("stateMachineArn", "StateMachineArn"),
        ("name", "Name"),
        ("status", "Status"),
        ("input", "Input"),
        ("output", "Output"),
        ("error", "Error"),
        ("cause", "Cause"),
        ("redriveCount", "RedriveCount"),
        ("redriveStatus", "RedriveStatus"),
        ("redriveStatusReason", "RedriveStatusReason"),
    ] {
        // Failed-child eligibility is derived dynamically by DescribeExecution;
        // its persisted status/reason can still describe the running execution.
        if doc["status"] != "SUCCEEDED" && matches!(source, "redriveStatus" | "redriveStatusReason")
        {
            continue;
        }
        if let Some(value) = doc.get(source) {
            result[target] = value.clone();
        }
    }
    for (source, target) in [
        ("startDate", "StartDate"),
        ("stopDate", "StopDate"),
        ("redriveDate", "RedriveDate"),
    ] {
        if let Some(value) = doc[source].as_f64() {
            result[target] = json!(executions::stamp(value));
        }
    }
    for (source, target) in [
        ("inputDetails", "InputDetails"),
        ("outputDetails", "OutputDetails"),
    ] {
        if let Some(value) = doc.get(source) {
            result[target] = json!({"Included":value["included"]});
        }
    }
    result
}

#[cfg(feature = "s3")]
fn checkpoint(
    db: &Connection,
    ctx: &Context,
    doc: &mut Value,
    internal: &mut Value,
) -> Result<Option<Value>, Error> {
    let id = required(doc, "mapRunArn")?.to_owned();
    let next = internal["next"].as_u64().unwrap_or(0) as usize;
    let total = internal["items"].as_array().expect("Map items").len();
    let mut writer = internal["resultWriter"].clone();
    let bucket = required(&writer, "Bucket")?.to_owned();
    let prefix = writer["Prefix"]
        .as_str()
        .expect("writer prefix")
        .trim_end_matches('/');
    let run_id = id.rsplit(':').next().expect("Map Run UUID");
    let root = format!(
        "{}{run_id}/",
        if prefix.is_empty() {
            String::new()
        } else {
            format!("{prefix}/")
        }
    );
    let manifest_key = format!("{root}manifest.json");
    let result = json!({"MapRunArn":id,"ResultWriterDetails":{"Bucket":bucket,"Key":manifest_key}});
    if writer["complete"] == true {
        return Ok(Some(result));
    }
    let mut cursor = writer["cursor"].as_i64().expect("writer cursor");
    let initial_cursor = cursor;
    let mut groups = BTreeMap::<&str, Vec<Value>>::new();
    let mut bytes = 0;
    let mut processed = 0;
    let mut rows_stmt = db.prepare("SELECT c.item,e.document FROM stepfunctions_map_children c JOIN stepfunctions_executions e ON e.arn=c.execution WHERE c.map_run=?1 AND c.item>?2 AND (e.status!='SUCCEEDED' OR coalesce(json_extract(e.runtime,'$.resultWriterExport'),'')!=?1) ORDER BY c.item LIMIT 128")?;
    let mut rows = rows_stmt.query(params![id, cursor])?;
    while let Some(row) = rows.next()? {
        cursor = row.get(0)?;
        let raw: String = row.get(1)?;
        let child: Value = serde_json::from_str(&raw)?;
        let succeeded = child["status"] == "SUCCEEDED";
        if !matches!(
            child["status"].as_str(),
            Some("SUCCEEDED" | "FAILED" | "TIMED_OUT" | "ABORTED")
        ) {
            return Err(failure(
                "ResultWriter cannot export an active child execution",
            ));
        }
        let status = if succeeded { "SUCCEEDED" } else { "FAILED" };
        groups
            .entry(status)
            .or_default()
            .extend(record_values(&child, required(&writer, "Transformation")?)?);
        let weight = child["itemCount"].as_u64().unwrap_or(1);
        writer["itemsWritten"] = json!(writer["itemsWritten"].as_u64().unwrap() + weight);
        writer["executionsWritten"] = json!(writer["executionsWritten"].as_u64().unwrap() + 1);
        if succeeded {
            writer["successfulItems"] = json!(writer["successfulItems"].as_u64().unwrap() + weight);
            writer["successfulExecutions"] =
                json!(writer["successfulExecutions"].as_u64().unwrap() + 1);
        }
        bytes += raw.len();
        processed += 1;
        if bytes >= 1024 * 1024 {
            break;
        }
    }
    drop(rows);
    drop(rows_stmt);
    writer["cursor"] = json!(cursor);
    let children_remaining: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM stepfunctions_map_children c JOIN stepfunctions_executions e ON e.arn=c.execution WHERE c.map_run=?1 AND c.item>?2 AND (e.status!='SUCCEEDED' OR coalesce(json_extract(e.runtime,'$.resultWriterExport'),'')!=?1))",params![id,cursor],|r|r.get(0))?;
    let mut pending = (writer["pendingCursor"].as_u64().unwrap() as usize).max(next);
    if !children_remaining {
        while pending < total && processed < 128 && bytes < 1024 * 1024 {
            let raw = internal["items"][pending].to_string();
            bytes += raw.len();
            groups
                .entry("PENDING")
                .or_default()
                .push(json!({"Input":raw,"InputDetails":{"Included":true},"Status":"PENDING"}));
            pending += 1;
            processed += 1;
            writer["itemsWritten"] = json!(writer["itemsWritten"].as_u64().unwrap() + 1);
        }
    }
    writer["pendingCursor"] = json!(pending);
    for (status, values) in groups {
        let part = writer["parts"][status].as_u64().expect("writer part");
        let key = format!("{root}{status}_{part}.json");
        let body = if writer["OutputType"] == "JSONL" {
            let mut body = Vec::new();
            for value in values {
                serde_json::to_writer(&mut body, &value)?;
                body.push(b'\n');
            }
            body
        } else {
            serde_json::to_vec(&values)?
        };
        crate::s3::put_delivery_object(db, ctx, &bucket, &key, &body, None, None, None)?;
        writer["files"][status]
            .as_array_mut()
            .expect("file list")
            .push(json!({"Key":key,"Size":body.len()}));
        writer["parts"][status] = json!(part + 1);
    }
    db.execute("UPDATE stepfunctions_executions SET runtime=json_set(runtime,'$.resultWriterExport',?1) WHERE status='SUCCEEDED' AND arn IN (SELECT execution FROM stepfunctions_map_children WHERE map_run=?1 AND item>?2 AND item<=?3)",params![id,initial_cursor,cursor])?;
    let complete = !children_remaining && pending == total;
    if complete {
        let manifest =
            json!({"DestinationBucket":bucket,"MapRunArn":id,"ResultFiles":writer["files"]});
        crate::s3::put_delivery_object(
            db,
            ctx,
            &bucket,
            &manifest_key,
            &serde_json::to_vec(&manifest)?,
            None,
            None,
            None,
        )?;
        writer["complete"] = json!(true);
    }
    doc["itemCounts"]["resultsWritten"] = writer["itemsWritten"].clone();
    doc["executionCounts"]["resultsWritten"] = writer["executionsWritten"].clone();
    internal["resultWriter"] = writer;
    Ok(complete.then_some(result))
}

fn record_values(child: &Value, transformation: &str) -> Result<Vec<Value>, Error> {
    if child["status"] != "SUCCEEDED" || transformation == "NONE" {
        return Ok(vec![metadata(child)]);
    }
    let output: Value = serde_json::from_str(required(child, "output")?)?;
    Ok(match (transformation, output) {
        ("FLATTEN", Value::Array(values)) => values,
        (_, value) => vec![value],
    })
}

fn preview(db: &Connection, doc: &Value, writer: &Value) -> Result<Value, Error> {
    let jsonl = writer["OutputType"] == "JSONL";
    let mut values = Vec::new();
    let mut lines = String::new();
    let mut bytes = 2; // JSON array brackets or JSON string quotes.
    let mut stmt = db.prepare("SELECT e.document FROM stepfunctions_map_children c JOIN stepfunctions_executions e ON e.arn=c.execution WHERE c.map_run=?1 ORDER BY c.item")?;
    let mut rows = stmt.query([required(doc, "mapRunArn")?])?;
    while let Some(row) = rows.next()? {
        let child: Value = serde_json::from_str(&row.get::<_, String>(0)?)?;
        for value in record_values(&child, required(writer, "Transformation")?)? {
            let mut encoded = value.to_string();
            if jsonl {
                encoded.push('\n');
                bytes += serde_json::to_string(&encoded)?.len() - 2;
            } else {
                bytes += encoded.len() + usize::from(!values.is_empty());
            }
            if bytes > 262144 {
                return Err(Error::new(
                    "States.DataLimitExceeded",
                    "ResultWriter preview exceeds 256 KiB",
                ));
            }
            if jsonl {
                lines.push_str(&encoded);
            } else {
                values.push(value);
            }
        }
    }
    Ok(if jsonl {
        Value::String(lines)
    } else {
        Value::Array(values)
    })
}

use super::super::{authorization, lookup, required};
use super::invalid;
use crate::{Context, Error};
use rusqlite::Connection;
use serde_json::{Value, json};

pub(super) fn validate(ctx: &Context, configuration: &Value) -> Result<(), Error> {
    if configuration.is_null() {
        return Ok(());
    }
    let object = configuration
        .as_object()
        .ok_or_else(|| invalid("destinationConfiguration must be an object"))?;
    if let Some(lookup) = object.get("lookupTableConfiguration") {
        super::super::lookup::validate_destination(ctx, lookup).map_err(|error| {
            if error.code == "InvalidParameterException" {
                invalid(error.message)
            } else {
                error
            }
        })?;
    }
    if !object.contains_key("s3Configuration") && !object.contains_key("lookupTableConfiguration") {
        return Err(invalid(
            "destinationConfiguration requires S3 or lookup table configuration",
        ));
    }
    if let Some(s3) = object.get("s3Configuration") {
        if !cfg!(feature = "s3") {
            return Err(invalid("Scheduled query delivery requires the S3 feature"));
        }
        let uri = required(s3, "destinationIdentifier").map_err(|error| invalid(error.message))?;
        destination(uri)?;
        required(s3, "roleArn").map_err(|error| invalid(error.message))?;
        if s3.get("kmsKeyId").is_some() {
            if !cfg!(feature = "kms") {
                return Err(invalid("Scheduled S3 encryption requires the KMS feature"));
            }
            let key = required(s3, "kmsKeyId").map_err(|error| invalid(error.message))?;
            let account = key.split(':').nth(4).unwrap_or_default();
            if account.len() != 12 || !account.bytes().all(|b| b.is_ascii_digit()) {
                return Err(invalid("kmsKeyId must be a key ARN"));
            }
            let owner = Context { account: account.to_owned(), ..ctx.clone() };
            super::super::encryption::validate_key(&owner, key).map_err(|error| invalid(error.message))?;
        }
        if let Some(owner) = s3.get("ownerAccountId") {
            let owner = owner
                .as_str()
                .ok_or_else(|| invalid("ownerAccountId must be a 12 digit account ID"))?;
            if owner.len() != 12 || !owner.bytes().all(|b| b.is_ascii_digit()) {
                return Err(invalid("ownerAccountId must be a 12 digit account ID"));
            }
        }
    }
    Ok(())
}

fn destination(uri: &str) -> Result<(&str, &str), Error> {
    let path = uri
        .strip_prefix("s3://")
        .ok_or_else(|| invalid("destinationIdentifier must be an S3 URI"))?;
    let (bucket, prefix) = path.split_once('/').unwrap_or((path, ""));
    if uri.len() > 1024
        || !(3..=63).contains(&bucket.len())
        || !bucket
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'.' || b == b'-')
        || !bucket.as_bytes()[0].is_ascii_alphanumeric()
        || !bucket.as_bytes()[bucket.len() - 1].is_ascii_alphanumeric()
    {
        return Err(invalid(
            "destinationIdentifier must contain a valid S3 bucket name",
        ));
    }
    Ok((bucket, prefix))
}

// A failed destination must not undo another destination or partially replace a table.
pub(super) fn deliver(
    db: &Connection,
    mut callers: std::collections::BTreeMap<&str, Result<(Context, Option<lookup::DataKey>), Error>>,
    scheduled: &Value,
    execution_id: &str,
    results: &Value,
) -> Result<Value, Error> {
    let configuration = &scheduled["destinationConfiguration"];
    let mut destinations = Vec::new();
    for (field, kind, identifier_field) in [
        ("s3Configuration", "S3", "destinationIdentifier"),
        ("lookupTableConfiguration", "LOOKUP_TABLE", "tableName"),
    ] {
        let Some(config) = configuration.get(field) else {
            continue;
        };
        db.execute_batch("SAVEPOINT scheduled_destination")?;
        let delivered = callers.remove(field).ok_or_else(|| Error::internal("Missing destination role"))?.and_then(|(ctx, key)| {
            if kind == "S3" {
                return deliver_s3(db, &ctx, scheduled, execution_id, results);
            }
            authorization::check(db, &ctx, "GetQueryResults", &json!({"queryId":execution_id}))?;
            super::super::lookup::replace_results(db, &ctx, config, &results["results"], key).map(
                |table| {
                    json!({"destinationType":kind,"destinationIdentifier":config[identifier_field],
                    "status":"COMPLETE","processedIdentifier":table["lookupTableArn"]})
                },
            )
        });
        destinations.push(match delivered {
            Ok(value) => {
                db.execute_batch("RELEASE scheduled_destination")?;
                value
            }
            Err(error) => {
                db.execute_batch(
                    "ROLLBACK TO scheduled_destination; RELEASE scheduled_destination",
                )?;
                json!({"destinationType":kind,"destinationIdentifier":config[identifier_field],
                    "status":"FAILED","errorMessage":error.message})
            }
        });
    }
    Ok(Value::Array(destinations))
}

fn deliver_s3(
    db: &Connection,
    ctx: &Context,
    scheduled: &Value,
    execution_id: &str,
    results: &Value,
) -> Result<Value, Error> {
    let configuration = &scheduled["destinationConfiguration"];
    let uri = required(&configuration["s3Configuration"], "destinationIdentifier")?;
    let (bucket, prefix) = destination(uri)?;
    #[cfg(feature = "s3")]
    {
        // AWS documents the row format, but not object naming. Stable names also prevent
        // a retry from producing a second object for the same execution.
        let identifier = scheduled["scheduledQueryArn"]
            .as_str()
            .unwrap_or("scheduled-query")
            .rsplit(':')
            .next()
            .unwrap_or("scheduled-query");
        let key = format!(
            "{}{identifier}/{execution_id}.json",
            if prefix.is_empty() {
                String::new()
            } else {
                format!("{}/", prefix.trim_end_matches('/'))
            }
        );
        let (owner, config) = crate::s3::delivery_bucket(db, ctx, bucket)?;
        if configuration["s3Configuration"]["ownerAccountId"].as_str().is_some_and(|id| id != owner) {
            return Err(invalid("Destination bucket owner does not match ownerAccountId"));
        }
        let policy = config["policy"].as_str().map(serde_json::from_str).transpose()?.unwrap_or(Value::Null);
        authorization::destination_write(db, ctx, "s3:PutObject",
            &format!("arn:{}:s3:::{bucket}/{key}", ctx.partition()), &owner, &policy)?;
        let kms = configuration["s3Configuration"]["kmsKeyId"].as_str();
        let mut headers = crate::s3::delivery_headers(None, kms)?;
        headers.insert(
            "content-type",
            axum::http::HeaderValue::from_static("application/json"),
        );
        #[cfg(feature = "kms")]
        let prepared = crate::s3::authorize_delivery_encryption(db, ctx, bucket, &key, &config, &headers)?;
        #[cfg(not(feature = "kms"))]
        let prepared: Option<crate::s3::PreparedEncryption> = None;
        let rows = results["results"]
            .as_array()
            .ok_or_else(|| invalid("Query results must contain result rows"))?;
        let mut output = vec![b'['];
        for row in rows {
            let mut fields = serde_json::Map::new();
            for field in row
                .as_array()
                .ok_or_else(|| invalid("Invalid query result row"))?
            {
                let name = required(field, "field")?;
                if name != "@ptr" {
                    fields.insert(name.to_owned(), field["value"].clone());
                }
            }
            if output.len() > 1 {
                output.push(b',');
            }
            serde_json::to_writer(&mut output, &fields)?;
            if output.len() + 1 > 64 * 1024 * 1024 {
                return Err(invalid(
                    "Scheduled query delivery exceeds the local 64 MiB result limit",
                ));
            }
        }
        output.push(b']');
        crate::s3::put_delivery_object_with_headers(
            db, &Context { account: owner, ..ctx.clone() }, bucket, &key, &output, &headers, prepared.as_ref(),
        )?;
        Ok(
            json!({"destinationType":"S3", "destinationIdentifier":uri, "status":"COMPLETE", "processedIdentifier":format!("s3://{bucket}/{key}")}),
        )
    }
    #[cfg(not(feature = "s3"))]
    {
        let _ = (db, ctx, bucket, prefix, execution_id, results);
        Err(invalid("Scheduled query delivery requires the S3 feature"))
    }
}

pub(super) fn completed(
    db: &Connection,
    ctx: &Context,
    scheduled: &Value,
    query_id: &str,
    results: &Value,
    start_seconds: i64,
) -> Result<(), Error> {
    #[cfg(feature = "eventbridge")]
    {
        let request: String = db.query_row(
            "SELECT request FROM logs_queries WHERE id=?1",
            [query_id],
            |row| row.get(0),
        )?;
        let request: Value = serde_json::from_str(&request)?;
        let groups = request["logGroupNames"]
            .as_array()
            .cloned()
            .unwrap_or_default();
        let event = json!({"version":"0", "id":uuid::Uuid::new_v4().to_string(),
            "detail-type":"Scheduled Query Completed", "source":"aws.logs", "account":ctx.account,
            "time":chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs,true), "region":ctx.region,
            "resources":[scheduled["scheduledQueryArn"]],
            "detail":{"queryId":query_id,"queryString":scheduled["queryString"],
                "logGroupIdentifiers":scheduled["logGroupIdentifiers"].as_array().cloned().unwrap_or(groups),
                "status":"Complete","startTime":start_seconds,"statistics":results["statistics"]}});
        crate::eventbridge::route(db, ctx, "default", &event, false, 0)?;
    }
    #[cfg(not(feature = "eventbridge"))]
    let _ = (db, ctx, scheduled, query_id, results, start_seconds);
    Ok(())
}

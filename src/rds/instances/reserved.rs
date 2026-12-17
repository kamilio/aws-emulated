//! Reservation catalog and simulated prices only: no AWS purchases or billing.
use super::*;
use sha2::Digest;

fn missing(code: &str) -> Error {
    let mut error = Error::new(code, "Reserved DB instance or offering does not exist");
    error.status = StatusCode::NOT_FOUND;
    error
}
fn filter(input: &Value, offerings: bool, values: &mut Vec<Value>) -> Result<(), Error> {
    no_filters(input)?;
    let duration = text(input, "Duration")
        .map(|value| match value {
            "1" | "31536000" => Ok(31536000),
            "3" | "94608000" => Ok(94608000),
            _ => Err(invalid("Duration must be 1, 3, 31536000 or 94608000")),
        })
        .transpose()?;
    if text(input, "OfferingType")
        .is_some_and(|v| !matches!(v, "No Upfront" | "Partial Upfront" | "All Upfront"))
    {
        return Err(invalid("Invalid OfferingType"));
    }
    let multi = if input.get("MultiAZ").is_some() {
        Some(clusters::boolean(input, "MultiAZ", false)?)
    } else {
        None
    };
    values.retain(|row| {
        [
            "DBInstanceClass",
            "OfferingType",
            "LeaseId",
            "ReservedDBInstancesOfferingId",
        ]
        .iter()
        .all(|name| text(input, name).is_none_or(|v| row[*name] == v))
            && duration.is_none_or(|v| row["Duration"] == v)
            && multi.is_none_or(|v| row["MultiAZ"] == v)
            && text(input, "ProductDescription").is_none_or(|v| {
                let description = row["ProductDescription"]
                    .as_str()
                    .unwrap_or_default()
                    .to_lowercase();
                if offerings {
                    description.contains(&v.to_lowercase())
                } else {
                    description == v.to_lowercase()
                }
            })
    });
    Ok(())
}
async fn catalog(runtime: &Databases, ctx: &Context) -> Result<Vec<Value>, Error> {
    let mut offerings = Vec::new();
    for version in engines::catalog(runtime, None, None).await? {
        let engine = required(&version, "Engine")?;
        for class in orderable::classes(engine)
            .iter()
            .filter(|v| **v != "db.serverless")
        {
            for years in [1, 3] {
                for offering_type in ["No Upfront", "Partial Upfront", "All Upfront"] {
                    for multi in [false, true] {
                        if multi && (engine.starts_with("aurora-") || runtime.pglite.is_some()) {
                            continue;
                        }
                        let identity = json!([
                            ctx.partition(),
                            ctx.region,
                            engine,
                            class,
                            years,
                            offering_type,
                            multi
                        ])
                        .to_string();
                        let hash = sha2::Sha256::digest(identity.as_bytes());
                        let mut bytes: [u8; 16] = hash[..16].try_into().expect("digest length");
                        // Stable custom UUID (v8), independent of account and patch engine version.
                        bytes[6] = (bytes[6] & 15) | 0x80;
                        bytes[8] = (bytes[8] & 63) | 0x80;
                        let id = uuid::Uuid::from_bytes(bytes).to_string();
                        // Deliberately synthetic USD test prices; not AWS price quotes.
                        let factor = years as f64 * if multi { 2.0 } else { 1.0 };
                        let (fixed, hourly) = match offering_type {
                            "No Upfront" => (0.0, 0.01),
                            "Partial Upfront" => (20.0 * factor, 0.005),
                            _ => (50.0 * factor, 0.0),
                        };
                        offerings.push(json!({"ReservedDBInstancesOfferingId":id,"DBInstanceClass":class,"Duration":years*31536000,
                            "FixedPrice":fixed,"UsagePrice":0.0,"CurrencyCode":"USD","ProductDescription":if engine=="postgres" {"postgresql"} else {engine},
                            "OfferingType":offering_type,"MultiAZ":multi,"RecurringCharges":if hourly==0.0 {json!([])} else {json!([{"RecurringChargeAmount":hourly*if multi {2.0}else{1.0},"RecurringChargeFrequency":"Hourly"}])}}));
                    }
                }
            }
        }
    }
    offerings.sort_by(|a, b| {
        a["ReservedDBInstancesOfferingId"]
            .as_str()
            .cmp(&b["ReservedDBInstancesOfferingId"].as_str())
    });
    Ok(offerings)
}
pub(super) async fn dispatch(
    store: &Store,
    runtime: &Databases,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if action == "DescribeReservedDBInstances" {
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        let mut rows = if let Some(id) = text(input, "ReservedDBInstanceId") {
            vec![load(&tx, ctx, "ri", id)?]
        } else {
            list(&tx, ctx, "ri")?
        };
        let now = chrono::Utc::now().timestamp();
        for row in &mut rows {
            let start = chrono::DateTime::parse_from_rfc3339(required(row, "StartTime")?)
                .map_err(|_| Error::internal("Invalid reservation start time"))?
                .timestamp();
            if row["State"] == "active"
                && start.saturating_add(row["Duration"].as_i64().unwrap_or(0)) <= now
            {
                row["State"] = json!("retired");
                save(&tx, ctx, "ri", required(row, "ReservedDBInstanceId")?, row)?;
            }
        }
        filter(input, false, &mut rows)?;
        let result = page(
            ctx,
            action,
            input,
            "ReservedDBInstances",
            rows.into_iter().map(public).collect(),
        )?;
        tx.commit()?;
        return Ok(result);
    }
    let mut offerings = catalog(runtime, ctx).await?;
    if let Some(id) = text(input, "ReservedDBInstancesOfferingId") {
        offerings.retain(|v| v["ReservedDBInstancesOfferingId"] == id);
        if offerings.is_empty() {
            return Err(missing("ReservedDBInstancesOfferingNotFound"));
        }
    }
    if action == "DescribeReservedDBInstancesOfferings" {
        filter(input, true, &mut offerings)?;
        return page(
            ctx,
            action,
            input,
            "ReservedDBInstancesOfferings",
            offerings,
        );
    }
    let offering = required(input, "ReservedDBInstancesOfferingId")?;
    let mut document = offerings
        .into_iter()
        .find(|v| v["ReservedDBInstancesOfferingId"] == offering)
        .ok_or_else(|| missing("ReservedDBInstancesOfferingNotFound"))?;
    let count = text(input, "DBInstanceCount")
        .unwrap_or("1")
        .parse::<i32>()
        .ok()
        .filter(|v| *v > 0)
        .ok_or_else(|| invalid("DBInstanceCount must be a positive integer"))?;
    let id = text(input, "ReservedDBInstanceId")
        .map(str::to_owned)
        .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
    if id.is_empty()
        || id.len() > 255
        || !id.bytes().all(|v| v.is_ascii_alphanumeric() || v == b'-')
    {
        return Err(invalid("Invalid ReservedDBInstanceId"));
    }
    document["ReservedDBInstanceId"] = json!(id);
    document["ReservedDBInstanceArn"] = json!(arn(ctx, "ri", &id));
    document["DBInstanceCount"] = json!(count);
    document["StartTime"] = json!(chrono::Utc::now().to_rfc3339());
    document["State"] = json!("active");
    document["LeaseId"] = json!(uuid::Uuid::new_v4().to_string());
    document["Tags"] = json!(tags(input)?);
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    if tx.query_row("SELECT EXISTS(SELECT 1 FROM rds_resources WHERE account=?1 AND region=?2 AND kind='ri' AND name=?3)",params![ctx.account,ctx.region,id],|r|r.get::<_,bool>(0))? {
        let mut error = Error::new("ReservedDBInstanceAlreadyExists", "Reserved DB instance already exists");
        error.status = StatusCode::NOT_FOUND;
        return Err(error);
    }
    save(&tx, ctx, "ri", &id, &document)?;
    tx.commit()?;
    Ok(json!({"ReservedDBInstance":public(document)}))
}

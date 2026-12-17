//! Local reservation lifecycle. This small deterministic catalog has simulated zero
//! prices; it is not AWS regional availability, billing, or capacity allocation.
use super::*;

fn offerings(ctx: &Context) -> Vec<Value> {
    let mut values = vec![];
    for engine in ["redis", "valkey", "memcached"] {
        for node in ["cache.t4g.micro", "cache.m7g.large", "cache.r7g.large"] {
            for years in [1, 3] {
                for (payment, label) in [
                    ("all", "All Upfront"),
                    ("partial", "Partial Upfront"),
                    ("none", "No Upfront"),
                ] {
                    values.push(json!({
                        "ReservedCacheNodesOfferingId":format!("local-{}-{engine}-{node}-{years}-{payment}",ctx.region),
                        "CacheNodeType":node,"Duration":years*31536000,
                        "ProductDescription":engine,"OfferingType":label,
                        "FixedPrice":0.0,"UsagePrice":0.0,
                        "RecurringCharges":[{"RecurringChargeAmount":0.0,"RecurringChargeFrequency":"Hourly"}]
                    }));
                }
            }
        }
    }
    values.sort_by(|a, b| {
        a["ReservedCacheNodesOfferingId"]
            .as_str()
            .cmp(&b["ReservedCacheNodesOfferingId"].as_str())
    });
    values
}
fn missing(code: &str) -> Error {
    let mut error = Error::new(code, "Local reservation or offering does not exist");
    error.status = StatusCode::NOT_FOUND;
    error
}
fn duration(input: &Value) -> Result<Option<i64>, Error> {
    text(input, "Duration")
        .map(|v| match v {
            "1" | "31536000" => Ok(31536000),
            "3" | "94608000" => Ok(94608000),
            _ => Err(invalid(
                "Duration must be 1 or 3 years, or the equivalent seconds",
            )),
        })
        .transpose()
}
fn refresh(db: &Connection, ctx: &Context, mut doc: Value) -> Result<Value, Error> {
    if doc["State"] == "active" {
        let started = chrono::DateTime::parse_from_rfc3339(required(&doc, "StartTime")?)
            .map_err(|_| invalid("Invalid persisted reservation start time"))?;
        if chrono::Utc::now().timestamp()
            >= started.timestamp() + doc["Duration"].as_i64().unwrap_or(0)
        {
            doc["State"] = json!("retired");
            save(
                db,
                ctx,
                "reserved-instance",
                required(&doc, "ReservedCacheNodeId")?,
                &doc,
            )?;
        }
    }
    Ok(doc)
}
pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if action == "PurchaseReservedCacheNodesOffering" {
        let offer = required(input, "ReservedCacheNodesOfferingId")?;
        let mut doc = offerings(ctx)
            .into_iter()
            .find(|v| v["ReservedCacheNodesOfferingId"] == offer)
            .ok_or_else(|| missing("ReservedCacheNodesOfferingNotFound"))?;
        let id = if input.get("ReservedCacheNodeId").is_some() {
            name(input, "ReservedCacheNodeId")?
        } else {
            format!("reservation-{}", uuid::Uuid::new_v4())
        };
        absent(db, ctx, "reserved-instance", &id).map_err(|mut error| {
            if error.code == "ReservedCacheNodeAlreadyExists" {
                error.status = StatusCode::NOT_FOUND;
            }
            error
        })?;
        let count = text(input, "CacheNodeCount")
            .unwrap_or("1")
            .parse::<i32>()
            .ok()
            .filter(|n| *n > 0)
            .ok_or_else(|| invalid("CacheNodeCount must be a positive integer"))?;
        doc["ReservedCacheNodeId"] = json!(id);
        doc["ReservationARN"] = json!(arn(ctx, "reserved-instance", &id));
        doc["StartTime"] = json!(chrono::Utc::now().to_rfc3339());
        doc["CacheNodeCount"] = json!(count);
        doc["State"] = json!("active");
        doc["Tags"] = json!(tags(input)?);
        save(db, ctx, "reserved-instance", &id, &doc)?;
        return Ok(json!({"ReservedCacheNode":public(doc)}));
    }
    let duration = duration(input)?;
    if let Some(kind) = text(input, "OfferingType") {
        if ![
            "Light Utilization",
            "Medium Utilization",
            "Heavy Utilization",
            "All Upfront",
            "Partial Upfront",
            "No Upfront",
        ]
        .contains(&kind)
        {
            return Err(invalid("Invalid OfferingType"));
        }
    }
    let offering = action == "DescribeReservedCacheNodesOfferings";
    let mut values = if offering {
        offerings(ctx)
    } else if let Some(id) = text(input, "ReservedCacheNodeId") {
        vec![refresh(
            db,
            ctx,
            load(db, ctx, "reserved-instance", &id.to_lowercase())?,
        )?]
    } else {
        list(db, ctx, "reserved-instance")?
            .into_iter()
            .map(|doc| refresh(db, ctx, doc))
            .collect::<Result<Vec<_>, _>>()?
    };
    if offering && let Some(id) = text(input, "ReservedCacheNodesOfferingId") {
        if !values
            .iter()
            .any(|v| v["ReservedCacheNodesOfferingId"] == id)
        {
            return Err(missing("ReservedCacheNodesOfferingNotFound"));
        }
    }
    values.retain(|v| {
        duration.is_none_or(|d| v["Duration"] == d)
            && [
                "ReservedCacheNodesOfferingId",
                "CacheNodeType",
                "ProductDescription",
                "OfferingType",
            ]
            .into_iter()
            .all(|key| {
                text(input, key).is_none_or(|wanted| {
                    v[key]
                        .as_str()
                        .is_some_and(|actual| actual.eq_ignore_ascii_case(wanted))
                })
            })
    });
    page(
        ctx,
        action,
        input,
        if offering {
            "ReservedCacheNodesOfferings"
        } else {
            "ReservedCacheNodes"
        },
        values.into_iter().map(public).collect(),
    )
}

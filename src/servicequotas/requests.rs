//! Request history and explicit local outcomes; the emulator never opens real Support cases.
use super::*;
use base64::engine::general_purpose::STANDARD;

pub(super) fn load(db: &Connection, ctx: &Context, id: &str) -> Result<Value, Error> {
    let raw: Option<String> = db
        .query_row(
            "SELECT document FROM servicequotas_requests WHERE account=?1 AND region=?2 AND id=?3",
            params![ctx.account, ctx.region, id],
            |r| r.get(0),
        )
        .optional()?;
    serde_json::from_str(&raw.ok_or_else(|| {
        Error::new(
            "NoSuchResourceException",
            "The requested quota increase does not exist",
        )
    })?)
    .map_err(Into::into)
}
fn save(db: &Connection, ctx: &Context, doc: &Value) -> Result<(), Error> {
    db.execute(
        "UPDATE servicequotas_requests SET document=?4 WHERE account=?1 AND region=?2 AND id=?3",
        params![
            ctx.account,
            ctx.region,
            required(doc, "Id")?,
            doc.to_string()
        ],
    )?;
    Ok(())
}
pub(super) fn history(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let service = if action.ends_with("ByQuota") || input.get("ServiceCode").is_some() {
        Some(service(input)?)
    } else {
        None
    };
    let quota = if action.ends_with("ByQuota") {
        let code = required(input, "QuotaCode")?;
        if code.trim().is_empty() {
            return Err(invalid("QuotaCode must not be empty"));
        }
        if !catalog(ctx, service.as_deref().unwrap(), false, 0)
            .iter()
            .any(|q| q["QuotaCode"] == code)
        {
            return Err(missing_quota());
        }
        Some(code)
    } else {
        None
    };
    let status = input
        .get("Status")
        .map(|_| required(input, "Status"))
        .transpose()?;
    if status.as_deref().is_some_and(|s| {
        !matches!(
            s,
            "PENDING"
                | "CASE_OPENED"
                | "APPROVED"
                | "DENIED"
                | "CASE_CLOSED"
                | "NOT_APPROVED"
                | "INVALID_REQUEST"
        )
    }) {
        return Err(invalid("Invalid request Status"));
    }
    let level = input
        .get("QuotaRequestedAtLevel")
        .map(|_| required(input, "QuotaRequestedAtLevel"))
        .transpose()?
        .unwrap_or("ACCOUNT".into());
    if !matches!(level.as_str(), "ACCOUNT" | "RESOURCE" | "ALL") {
        return Err(invalid("Invalid QuotaRequestedAtLevel"));
    }
    let max = max_results(input)?.unwrap_or(100);
    if !(1..=100).contains(&max) {
        return Err(invalid("MaxResults must be between 1 and 100"));
    }
    let scope = json!([
        ctx.account,
        ctx.region,
        action,
        service,
        quota,
        status,
        level
    ]);
    let bad = || Error::new("InvalidPaginationTokenException", "Invalid NextToken");
    let before = if let Some(token) = input.get("NextToken") {
        let bytes = STANDARD
            .decode(token.as_str().ok_or_else(bad)?)
            .map_err(|_| bad())?;
        let value: Value = serde_json::from_slice(&bytes).map_err(|_| bad())?;
        if value["scope"] != scope {
            return Err(bad());
        }
        value["before"]
            .as_i64()
            .filter(|v| *v > 0)
            .ok_or_else(bad)?
    } else {
        i64::MAX
    };
    let mut stmt=db.prepare("SELECT seq,document FROM servicequotas_requests WHERE account=?1 AND region=?2 AND (?3 IS NULL OR service=?3) AND (?4 IS NULL OR quota=?4) AND (?5 IS NULL OR json_extract(document,'$.Status')=?5) AND (?6='ALL' OR coalesce(json_extract(document,'$.QuotaRequestedAtLevel'),'ACCOUNT')=?6) AND json_extract(document,'$.Created')>=?7 AND seq<?8 ORDER BY seq DESC LIMIT ?9")?;
    let mut rows = stmt
        .query_map(
            params![
                ctx.account,
                ctx.region,
                service,
                quota,
                status,
                level,
                chrono::Utc::now().timestamp() - 90 * 86400,
                before,
                max + 1
            ],
            |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?)),
        )?
        .collect::<Result<Vec<_>, _>>()?;
    let more = rows.len() > max as usize;
    rows.truncate(max as usize);
    let last = rows.last().map(|v| v.0);
    let documents = rows
        .into_iter()
        .map(|(_, s)| serde_json::from_str::<Value>(&s))
        .collect::<Result<Vec<_>, _>>()?;
    let mut result = json!({"RequestedQuotas":documents});
    if more {
        result["NextToken"] =
            json!(STANDARD.encode(json!({"scope":scope,"before":last}).to_string()));
    }
    Ok(result)
}
pub(super) fn support(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let mut doc = load(db, ctx, &required(input, "RequestId")?)?;
    if doc["Status"] == "CASE_OPENED" {
        return Err(Error::new(
            "ResourceAlreadyExistsException",
            "A support case is already open",
        ));
    }
    if doc["Status"] != "PENDING" {
        return Err(Error::new(
            "InvalidResourceStateException",
            "Only pending requests can open a support case",
        ));
    }
    doc["Status"] = json!("CASE_OPENED");
    doc["CaseId"] = json!(format!("local-{}", uuid::Uuid::new_v4()));
    doc["LastUpdated"] = json!(chrono::Utc::now().timestamp());
    save(db, ctx, &doc)?;
    Ok(json!({}))
}

/// Resolve a local simulation request without contacting AWS Support. Approval
/// changes reported quota values; it does not add resource enforcement to services.
pub fn resolve_request(
    store: &Store,
    ctx: &Context,
    id: &str,
    status: &str,
) -> Result<Value, Error> {
    if !matches!(
        status,
        "APPROVED" | "DENIED" | "NOT_APPROVED" | "INVALID_REQUEST" | "CASE_CLOSED"
    ) {
        return Err(invalid("Expected a terminal request status"));
    }
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let mut doc = load(&tx, ctx, id)?;
    if doc["Status"] == status {
        return Ok(doc);
    }
    if !matches!(doc["Status"].as_str(), Some("PENDING" | "CASE_OPENED"))
        || status == "CASE_CLOSED" && doc["Status"] != "CASE_OPENED"
    {
        return Err(Error::new(
            "InvalidResourceStateException",
            "The request cannot transition to this status",
        ));
    }
    if status == "APPROVED" {
        if doc["QuotaRequestedAtLevel"] == "RESOURCE" || doc.get("QuotaContext").is_some() {
            return Err(Error::unsupported("Resource-level quota application"));
        }
        let region = if doc["GlobalQuota"] == true {
            "*"
        } else {
            &ctx.region
        };
        tx.execute("INSERT INTO servicequotas_quotas(account,region,service,quota,value) VALUES(?1,?2,?3,?4,?5) ON CONFLICT(account,region,service,quota) DO UPDATE SET value=max(coalesce(servicequotas_quotas.value,0),excluded.value)",params![ctx.account,region,required(&doc,"ServiceCode")?,required(&doc,"QuotaCode")?,doc["DesiredValue"].as_f64().ok_or_else(||invalid("Invalid stored DesiredValue"))?])?;
    }
    doc["Status"] = json!(status);
    doc["LastUpdated"] = json!(chrono::Utc::now().timestamp());
    save(&tx, ctx, &doc)?;
    tx.commit()?;
    Ok(doc)
}

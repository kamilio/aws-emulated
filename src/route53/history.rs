use super::*;
use std::hash::{Hash, Hasher};

pub(super) fn record(
    db: &Connection,
    ctx: &Context,
    zone: &Value,
    info: &Value,
    operation: &str,
    changes: Vec<Value>,
) -> Result<(), Error> {
    let zone = id(required(zone, "Id")?);
    let change = id(required(info, "Id")?);
    let submitted = chrono::DateTime::parse_from_rfc3339(required(info, "SubmittedAt")?)
        .map_err(|_| Error::internal("Invalid change timestamp"))?
        .timestamp_millis();
    let mut summary = json!({"ChangeId":change,"Operation":operation,"SubmittedAt":info["SubmittedAt"],
        "RequestId":change,"ChangeCount":changes.len()});
    if let Some(arn) = ctx.identity.as_ref().and_then(|v| v["Arn"].as_str()) {
        summary["SubmittedBy"] = json!(arn);
    } else if !ctx.access_key.is_empty() {
        summary["SubmittedBy"] =
            json!(format!("arn:{}:iam::{}:root", ctx.partition(), ctx.account));
    }
    let mut batch = json!({});
    batch["Changes"] = Value::Array(changes);
    if !text(info, "Comment").is_empty() {
        summary["Comment"] = info["Comment"].clone();
        batch["Comment"] = info["Comment"].clone();
    }
    db.execute(
        "DELETE FROM route53_history WHERE zone=?1 AND submitted<?2",
        params![zone, submitted - 365_i64 * 86_400_000],
    )?;
    db.execute("INSERT INTO route53_history(zone,change_id,submitted,summary,batch) VALUES(?1,?2,?3,?4,?5)",
        params![zone,change,submitted,summary.to_string(),batch.to_string()])?;
    Ok(())
}

// The API rounds both bounds upward, including fractional milliseconds.
fn time_bound(value: &str) -> Result<i64, Error> {
    let bad = || invalid("Invalid history time bound; use ISO 8601 with a UTC offset");
    let bytes = value.as_bytes();
    if !value.is_ascii() || !(20..=35).contains(&bytes.len()) || bytes.get(10) != Some(&b'T') {
        return Err(bad());
    }
    let suffix = &value[19..];
    let suffix = if let Some(fraction) = suffix.strip_prefix('.') {
        let digits = fraction.bytes().take_while(u8::is_ascii_digit).count();
        if !(1..=9).contains(&digits) {
            return Err(bad());
        }
        &fraction[digits..]
    } else {
        suffix
    };
    if suffix != "Z"
        && !(suffix.len() == 6
            && matches!(suffix.as_bytes()[0], b'+' | b'-')
            && suffix.as_bytes()[3] == b':')
    {
        return Err(bad());
    }
    let parsed = chrono::DateTime::parse_from_rfc3339(value).map_err(|_| bad())?;
    if parsed.timestamp_subsec_nanos() >= 1_000_000_000 {
        return Err(bad());
    }
    Ok(parsed.timestamp_millis() + i64::from(parsed.timestamp_subsec_nanos() % 1_000_000 != 0))
}

pub(super) fn read(
    db: &Connection,
    ctx: &Context,
    identifier: &str,
    change: Option<&str>,
    records: bool,
    query: &Value,
) -> Result<Value, Error> {
    let (zone, _) = load(db, ctx, identifier)?;
    let retention = zone["Features"]["ChangeHistory"]["RetentionStartsAt"]
        .as_str()
        .ok_or_else(|| {
            Error::new(
                "FeatureNotEnabled",
                "Change History is not enabled for this hosted zone",
            )
        })?;
    let retention_ms = chrono::DateTime::parse_from_rfc3339(retention)
        .map_err(|_| Error::internal("Invalid history retention timestamp"))?
        .timestamp_millis();
    let now = chrono::Utc::now().timestamp_millis();
    let earliest = retention_ms.max(now - 365 * 24 * 60 * 60 * 1000);
    let zone_id = id(identifier);
    if let Some(change) = change {
        let row: Option<(String, String)> = db.query_row(
            "SELECT summary,batch FROM route53_history WHERE zone=?1 AND change_id=?2 AND submitted>=?3",
            params![zone_id, id(change), earliest],
            |r| Ok((r.get(0)?, r.get(1)?)),
        ).optional()?;
        let (summary, batch) = row.ok_or_else(|| {
            let mut e = Error::new(
                "NoSuchChange",
                "Change is not in this hosted zone's retained history",
            );
            e.status = StatusCode::NOT_FOUND;
            e
        })?;
        return Ok(
            json!({"ChangeBatchSummary":serde_json::from_str::<Value>(&summary)?,
            "ChangeBatch":serde_json::from_str::<Value>(&batch)?}),
        );
    }
    let ascending = match query.get("sortorder") {
        None => false,
        Some(Value::String(s)) if s == "DESCENDING" => false,
        Some(Value::String(s)) if s == "ASCENDING" => true,
        _ => return Err(invalid("Invalid SortOrder")),
    };
    let max = integer(query, "maxresults", 100, if records { 100 } else { 1000 })?;
    if max == 0 {
        return Err(invalid("MaxResults must be positive"));
    }
    let after = query
        .get("submittedafter")
        .map(|_| time_bound(required(query, "submittedafter")?))
        .transpose()?;
    if after.is_some_and(|v| v < earliest) {
        return Err(invalid("SubmittedAfter precedes retained history"));
    }
    let before = query
        .get("submittedbefore")
        .map(|_| time_bound(required(query, "submittedbefore")?))
        .transpose()?;
    if before.is_some_and(|v| v <= after.unwrap_or(earliest)) {
        return Err(invalid(
            "SubmittedBefore must be at least one millisecond after SubmittedAfter",
        ));
    }
    let mut start = 0_i64;
    if query.get("startafterchangeid").is_some() {
        if records || !ascending || after.is_some() || before.is_some() {
            return Err(invalid(
                "StartAfterChangeId requires ASCENDING and cannot be combined with time bounds",
            ));
        }
        start = db
            .query_row(
                "SELECT seq FROM route53_history WHERE zone=?1 AND change_id=?2 AND submitted>=?3",
                params![
                    zone_id,
                    id(required(query, "startafterchangeid")?),
                    earliest
                ],
                |r| r.get(0),
            )
            .optional()?
            .ok_or_else(|| {
                invalid("StartAfterChangeId is not in this hosted zone's retained history")
            })?;
    }
    let mut name = None;
    let mut record_type = None;
    if records && (query.get("recordname").is_some() || query.get("recordtype").is_some()) {
        let raw_name = required(query, "recordname")?;
        if raw_name.len() > 1024 {
            return Err(invalid("Invalid RecordName"));
        }
        let canonical = dns_name(raw_name)?;
        let zone_name = dns_name(required(&zone, "Name")?)?;
        if canonical != zone_name && !canonical.ends_with(&format!(".{zone_name}")) {
            return Err(invalid("RecordName must belong to the hosted zone"));
        }
        let kind = required(query, "recordtype")?;
        if ![
            "SOA", "A", "TXT", "NS", "CNAME", "MX", "NAPTR", "PTR", "SRV", "SPF", "AAAA", "CAA",
            "DS", "TLSA", "SSHFP", "SVCB", "HTTPS",
        ]
        .contains(&kind)
        {
            return Err(invalid("Invalid RecordType"));
        }
        name = Some(canonical);
        record_type = Some(kind);
    }
    let mut scope = std::collections::hash_map::DefaultHasher::new();
    json!([
        ctx.account,
        zone_id,
        records,
        retention,
        query.get("submittedafter"),
        query.get("submittedbefore"),
        query.get("sortorder"),
        query.get("startafterchangeid"),
        query.get("recordname"),
        query.get("recordtype")
    ])
    .to_string()
    .hash(&mut scope);
    let scope = format!("{:016x}", scope.finish());
    let bad_token = || {
        Error::new(
            "InvalidPaginationToken",
            "Invalid or expired history pagination token",
        )
    };
    let (last_seq, last_index, ceiling) = if query.get("nexttoken").is_some() {
        let token = required(query, "nexttoken")?;
        if token.len() > 1024 {
            return Err(bad_token());
        }
        let (saved_scope, expiry, seq, index, ceiling): (String, i64, i64, i64, i64) =
            serde_json::from_str(token).map_err(|_| bad_token())?;
        if saved_scope != scope {
            return Err(invalid(
                "NextToken does not match the hosted zone, operation, or filters",
            ));
        }
        if expiry <= now
            || expiry > now + 24 * 60 * 60 * 1000
            || seq <= 0
            || index < 0
            || ceiling < seq
        {
            return Err(bad_token());
        }
        (seq, index, ceiling)
    } else {
        let ceiling: i64 = db.query_row(
            "SELECT COALESCE(MAX(seq),0) FROM route53_history WHERE zone=?1",
            [zone_id],
            |r| r.get(0),
        )?;
        (
            if ascending { 0 } else { i64::MAX },
            if ascending { -1 } else { i64::MAX },
            ceiling,
        )
    };
    let direction = if ascending { "ASC" } else { "DESC" };
    let comparison = if ascending { ">" } else { "<" };
    let (join, index, payload, filters) = if records {
        (
            ", json_each(h.batch,'$.Changes') AS c",
            "CAST(c.key AS INTEGER)",
            "c.value",
            "AND (?8 IS NULL OR json_extract(c.value,'$.ResourceRecordSet.Name')=?8) AND (?9 IS NULL OR json_extract(c.value,'$.ResourceRecordSet.Type')=?9)",
        )
    } else {
        ("", "0", "NULL", "AND ?8 IS NULL AND ?9 IS NULL")
    };
    let sql = format!(
        "SELECT h.seq,{index} AS change_index,h.summary,{payload} FROM route53_history h{join}
        WHERE h.zone=?1 AND h.submitted>=?2 AND h.submitted<?3 AND h.seq>?4 AND h.seq<=?5
        AND h.seq {comparison}= ?6
        AND (h.seq {comparison} ?6 OR (h.seq=?6 AND {index} {comparison} ?7)) {filters}
        ORDER BY h.seq {direction},change_index {direction} LIMIT ?10"
    );
    let mut statement = db.prepare(&sql)?;
    let mut rows = statement.query(params![
        zone_id,
        after.unwrap_or(earliest),
        before.unwrap_or(i64::MAX),
        start,
        ceiling,
        last_seq,
        last_index,
        name,
        record_type,
        max as i64 + 1
    ])?;
    let mut result = Vec::new();
    let mut cursor = (last_seq, last_index);
    let mut more = false;
    while let Some(row) = rows.next()? {
        if result.len() == max as usize {
            more = true;
            break;
        }
        cursor = (row.get::<_, i64>(0)?, row.get::<_, i64>(1)?);
        let mut entry: Value = serde_json::from_str(&row.get::<_, String>(2)?)?;
        if records {
            let record: Value = serde_json::from_str(&row.get::<_, String>(3)?)?;
            let map = entry
                .as_object_mut()
                .ok_or_else(|| Error::internal("Invalid history summary"))?;
            map.remove("Comment");
            map.remove("ChangeCount");
            map.insert("Action".into(), record["Action"].clone());
            map.insert(
                "ResourceRecordSet".into(),
                record["ResourceRecordSet"].clone(),
            );
        }
        result.push(entry);
    }
    let mut output = if records {
        json!({"ResourceRecordSetChanges":result})
    } else {
        json!({"ChangeBatchSummaries":result})
    };
    if more {
        output["NextToken"] = json!(serde_json::to_string(&(
            scope,
            now + 24 * 60 * 60 * 1000,
            cursor.0,
            cursor.1,
            ceiling
        ))?);
    }
    Ok(output)
}

use super::*;
mod summary;

pub(super) const SEVERITIES: [&str; 6] = [
    "CRITICAL",
    "HIGH",
    "MEDIUM",
    "LOW",
    "INFORMATIONAL",
    "UNSPECIFIED",
];

fn bad(message: &str) -> Error {
    Error::new("InvalidItemContentException", message)
}
fn resource(value: &Value) -> Result<&str, Error> {
    value
        .as_str()
        .filter(|id| inventory::valid_node(id))
        .ok_or_else(|| Error::new("InvalidResourceId", "Expected one managed node ID"))
}
fn check_type(value: &Value) -> Result<(), Error> {
    if value != "ManagedInstance" {
        return Err(Error::new(
            "InvalidResourceType",
            "Expected ManagedInstance",
        ));
    }
    Ok(())
}

// Store a whole report for complete uploads. Associations have independent
// slots so a single manual or automatic result cannot erase its siblings.
fn store(
    db: &Connection,
    ctx: &Context,
    id: &str,
    kind: &str,
    slot: &str,
    automatic: bool,
    report: &Value,
) -> Result<(), Error> {
    db.execute(
        "INSERT INTO ssm_compliance VALUES(?1,?2,?3,?4,?5,?6,?7,?8)
        ON CONFLICT(account,region,resource,kind,association) DO UPDATE SET
        automatic=excluded.automatic,hash=excluded.hash,document=excluded.document",
        params![
            ctx.account,
            ctx.region,
            id,
            kind,
            slot,
            automatic,
            report["ItemContentHash"].as_str(),
            report.to_string()
        ],
    )?;
    Ok(())
}

pub(super) fn clear(db: &Connection, ctx: &Context, association: &str) -> Result<(), Error> {
    db.execute("DELETE FROM ssm_compliance WHERE account=?1 AND region=?2 AND association=?3 AND association<>''",params![ctx.account,ctx.region,association])?;
    Ok(())
}

pub(super) fn record(
    db: &Connection,
    ctx: &Context,
    doc: &Value,
    id: &str,
    success: bool,
    time: &Value,
    version: &Value,
) -> Result<(), Error> {
    if doc["SyncCompliance"] == "MANUAL" || !inventory::valid_node(id) {
        return Ok(());
    }
    let association = required(doc, "AssociationId")?;
    let report = json!({
        "ExecutionSummary":{"ExecutionTime":time},
        "Items":[{
            "Id":association,"Title":"",
            "Status":if success{"COMPLIANT"}else{"NON_COMPLIANT"},
            "Severity":doc["ComplianceSeverity"].as_str().filter(|v|SEVERITIES.contains(v)).unwrap_or("UNSPECIFIED"),
            "Details":{"DocumentName":doc["Name"],"DocumentVersion":version}
        }]
    });
    store(db, ctx, id, "Association", association, true, &report)
}

fn put(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    check_type(&input["ResourceType"])?;
    let id = resource(&input["ResourceId"])?;
    let kind = required(input, "ComplianceType")?;
    static CUSTOM: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
        regex::Regex::new(r"^Custom:[A-Za-z0-9_-][A-Za-z0-9_]+$").unwrap()
    });
    if !matches!(kind, "Association" | "Patch") && !(kind.len() <= 100 && CUSTOM.is_match(kind)) {
        return Err(bad("Invalid compliance type"));
    }
    let items = input["Items"]
        .as_array()
        .filter(|v| v.len() <= 10000)
        .ok_or_else(|| bad("Invalid compliance items"))?;
    let partial = match input
        .get("UploadType")
        .and_then(Value::as_str)
        .unwrap_or("COMPLETE")
    {
        "COMPLETE" => false,
        "PARTIAL" if kind == "Association" && items.len() == 1 => true,
        _ => return Err(bad("PARTIAL requires one manual association")),
    };
    let execution = &input["ExecutionSummary"];
    if !execution["ExecutionTime"].is_number()
        || [("ExecutionId", 100), ("ExecutionType", 50)]
            .iter()
            .any(|(k, n)| {
                execution
                    .get(*k)
                    .is_some_and(|v| v.as_str().is_none_or(|s| s.chars().count() > *n))
            })
    {
        return Err(bad("Invalid execution summary"));
    }
    if let Some(hash) = input.get("ItemContentHash") {
        let hash = hash
            .as_str()
            .filter(|s| !s.is_empty() && s.len() <= 256)
            .ok_or_else(|| bad("Invalid content hash"))?;
        let slot = if partial {
            items[0]["Id"].as_str()
        } else {
            None
        };
        let matches:bool=db.query_row("SELECT count(*)>0 AND count(*)=sum(coalesce(hash=?5,0)) FROM ssm_compliance
          WHERE account=?1 AND region=?2 AND resource=?3 AND kind=?4 AND automatic=0 AND (?6 IS NULL OR association=?6)",
          params![ctx.account,ctx.region,id,kind,hash,slot],|r|r.get(0))?;
        if matches {
            return Ok(json!({}));
        }
    }
    if kind.starts_with("Custom:") && !items.is_empty() {
        let count:i64=db.query_row("SELECT count(DISTINCT kind) FROM ssm_compliance WHERE account=?1 AND region=?2 AND kind LIKE 'Custom:%' AND kind<>?3", params![ctx.account,ctx.region,kind],|r|r.get(0))?;
        if count >= 10 {
            return Err(Error::new(
                "ComplianceTypeCountLimitExceededException",
                "At most ten custom compliance types",
            ));
        }
    }
    for item in items {
        if !matches!(item["Status"].as_str(), Some("COMPLIANT" | "NON_COMPLIANT"))
            || !SEVERITIES.iter().any(|s| item["Severity"] == *s)
            || item
                .get("Title")
                .is_some_and(|v| v.as_str().is_none_or(|s| s.chars().count() > 500))
            || item.get("Details").is_some_and(|v| {
                v.as_object()
                    .is_none_or(|o| !o.values().all(Value::is_string))
            })
        {
            return Err(bad("Invalid compliance item"));
        }
    }
    if !partial {
        db.execute("DELETE FROM ssm_compliance WHERE account=?1 AND region=?2 AND resource=?3 AND kind=?4 AND automatic=0",params![ctx.account,ctx.region,id,kind])?;
    }
    if kind == "Association" {
        let mut seen = BTreeSet::new();
        for item in items {
            let association = item["Id"]
                .as_str()
                .filter(|id| !id.is_empty() && seen.insert(*id))
                .ok_or_else(|| bad("Expected a distinct association ID"))?;
            let doc = associations::load(db, ctx, association, None)
                .map_err(|_| bad("Unknown association"))?;
            if doc["SyncCompliance"] != "MANUAL" {
                return Err(bad("Expected a MANUAL association"));
            }
            let mut report = json!({"ExecutionSummary":execution,"Items":[item]});
            if let Some(hash) = input.get("ItemContentHash") {
                report["ItemContentHash"] = hash.clone();
            }
            store(db, ctx, id, kind, association, false, &report)?;
        }
    } else if !items.is_empty() {
        store(db, ctx, id, kind, "", false, input)?;
    }
    Ok(json!({}))
}

fn filter(input: &Value, values: &mut Vec<Value>, items: bool) -> Result<(), Error> {
    let Some(filters) = input.get("Filters") else {
        return Ok(());
    };
    let invalid = || Error::new("InvalidFilter", "Invalid compliance filter");
    for f in filters.as_array().ok_or_else(invalid)? {
        let key = f["Key"].as_str().ok_or_else(invalid)?;
        let key = key.strip_prefix("AWS:ComplianceItem.").unwrap_or(key);
        let op = f["Type"].as_str().unwrap_or("EQUAL");
        if !matches!(
            op,
            "EQUAL" | "NOT_EQUAL" | "BEGIN_WITH" | "LESS_THAN" | "GREATER_THAN"
        ) || !(matches!(
            key,
            "ComplianceType"
                | "Status"
                | "ResourceId"
                | "ResourceType"
                | "ExecutionId"
                | "ExecutionType"
                | "ExecutionTime"
        ) || (items && matches!(key, "Id" | "Title" | "Severity"))
            || (!items && key == "OverallSeverity"))
        {
            return Err(invalid());
        }
        let choices = f["Values"]
            .as_array()
            .filter(|v| (1..=20).contains(&v.len()) && v.iter().all(Value::is_string))
            .ok_or_else(invalid)?;
        if key == "ExecutionTime" {
            if op == "BEGIN_WITH" {
                return Err(invalid());
            }
            let times = choices
                .iter()
                .map(|v| {
                    let text = v.as_str().unwrap();
                    text.parse::<f64>()
                        .ok()
                        .filter(|t| t.is_finite())
                        .or_else(|| {
                            chrono::DateTime::parse_from_rfc3339(text)
                                .ok()
                                .map(|v| v.timestamp_millis() as f64 / 1000.0)
                        })
                        .ok_or_else(invalid)
                })
                .collect::<Result<Vec<_>, _>>()?;
            values.retain(|row| {
                let actual = row["ExecutionSummary"]["ExecutionTime"].as_f64().unwrap();
                times.iter().any(|&t| match op {
                    "LESS_THAN" => actual < t,
                    "GREATER_THAN" => actual > t,
                    _ => actual == t,
                }) != (op == "NOT_EQUAL")
            });
            continue;
        }
        values.retain(|row| {
            let field = if key.starts_with("Execution") {
                &row["ExecutionSummary"][key]
            } else {
                &row[key]
            };
            let hit = choices.iter().any(|v| {
                let expected = v.as_str().unwrap();
                field.as_str().is_some_and(|s| match op {
                    "BEGIN_WITH" => s.starts_with(expected),
                    "LESS_THAN" => s < expected,
                    "GREATER_THAN" => s > expected,
                    _ => s == expected,
                })
            });
            hit != (op == "NOT_EQUAL")
        });
    }
    Ok(())
}

fn reports(db: &Connection, scoped: bool) -> Result<rusqlite::CachedStatement<'_>, Error> {
    Ok(db.prepare_cached(if scoped {
        "SELECT resource,kind,document FROM ssm_compliance WHERE account=?1 AND region=?2 AND resource=?3 ORDER BY kind,association"
    }else{
        "SELECT resource,kind,document FROM ssm_compliance WHERE account=?1 AND region=?2 AND ?3 IS NULL ORDER BY resource,kind,association"
    })?)
}

fn report_row(row: &rusqlite::Row<'_>) -> Result<(String, String, Value), Error> {
    Ok((
        row.get(0)?,
        row.get(1)?,
        serde_json::from_str(&row.get::<_, String>(2)?)?,
    ))
}

const ITEM_DETAILS: [&str; 12] = [
    "DocumentName",
    "DocumentVersion",
    "Classification",
    "PatchBaselineId",
    "PatchSeverity",
    "PatchState",
    "PatchGroup",
    "InstalledTime",
    "InstallOverrideList",
    "DetailedText",
    "DetailedLink",
    "CVEIds",
];
const COUNT_SEVERITIES: [&str; 6] = [
    "Critical",
    "High",
    "Medium",
    "Low",
    "Informational",
    "Unspecified",
];

pub(super) fn schema(name: &str) -> Value {
    let mut attributes: Vec<Value> = [
        "ComplianceType",
        "ExecutionId",
        "ExecutionType",
        "ExecutionTime",
    ]
    .into_iter()
    .map(|key| json!({"Name":key,"DataType":"string"}))
    .collect();
    let fields: &[&str] = if name == "AWS:ComplianceItem" {
        &["Id", "Title", "Status", "Severity"]
    } else {
        &["PatchGroup", "PatchBaselineId", "Status", "OverallSeverity"]
    };
    attributes.extend(
        fields
            .iter()
            .map(|key| json!({"Name":key,"DataType":"string"})),
    );
    if name == "AWS:ComplianceItem" {
        attributes.extend(
            ITEM_DETAILS
                .iter()
                .map(|key| json!({"Name":key,"DataType":"string"})),
        );
    } else {
        for prefix in ["Compliant", "NonCompliant"] {
            for severity in COUNT_SEVERITIES {
                attributes
                    .push(json!({"Name":format!("{prefix}{severity}Count"),"DataType":"number"}));
            }
        }
    }
    json!({"TypeName":name,"Version":"1.0","Attributes":attributes})
}

fn execution_time(value: &Value) -> Result<String, Error> {
    let time = value
        .as_f64()
        .ok_or_else(|| bad("Invalid execution time"))?;
    chrono::DateTime::from_timestamp_millis((time * 1000.0) as i64)
        .map(|time| time.to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true))
        .ok_or_else(|| bad("Invalid execution time"))
}

pub(super) fn inventory(
    db: &Connection,
    ctx: &Context,
    id: &str,
    name: &str,
) -> Result<Option<Value>, Error> {
    let mut stmt = reports(db, true)?;
    let mut latest: Option<f64> = None;
    let mut content = Vec::new();
    let mut summaries = BTreeMap::<String, (summary::Counts, Value)>::new();
    for row in stmt.query_and_then(params![ctx.account, ctx.region, id], report_row)? {
        let (_, kind, report) = row?;
        let time = report["ExecutionSummary"]["ExecutionTime"].as_f64();
        if time > latest {
            latest = time;
        }
        if name == "AWS:ComplianceSummary" {
            let (counts, latest) = summaries.entry(kind).or_default();
            counts.report(&report);
            if report["ExecutionSummary"]["ExecutionTime"].as_f64()
                > latest["ExecutionSummary"]["ExecutionTime"].as_f64()
            {
                *latest = report;
            }
            continue;
        }
        let executed = execution_time(&report["ExecutionSummary"]["ExecutionTime"])?;
        for item in report["Items"].as_array().unwrap() {
            let mut row = json!({"ComplianceType":kind});
            for key in ["Id", "Title", "Status", "Severity"] {
                if let Some(value) = item.get(key).filter(|v| v.is_string()) {
                    row[key] = value.clone();
                }
            }
            for key in ITEM_DETAILS {
                if let Some(value) = item["Details"].get(key).filter(|v| v.is_string()) {
                    row[key] = value.clone();
                }
            }
            row["ExecutionTime"] = json!(executed);
            for key in ["ExecutionId", "ExecutionType"] {
                if let Some(value) = report["ExecutionSummary"]
                    .get(key)
                    .filter(|v| v.is_string())
                {
                    row[key] = value.clone();
                }
            }
            content.push(row);
        }
    }
    let Some(time) = latest else { return Ok(None) };
    let capture = execution_time(&json!(time))?;
    for (kind, (counts, report)) in summaries {
        let summary = counts.resource(&kind, id);
        let mut row = json!({"ComplianceType":kind,"Status":summary["Status"],"OverallSeverity":summary["OverallSeverity"],
            "ExecutionTime":execution_time(&summary["ExecutionSummary"]["ExecutionTime"])?});
        for key in ["ExecutionId", "ExecutionType"] {
            if let Some(value) = summary["ExecutionSummary"]
                .get(key)
                .filter(|v| v.is_string())
            {
                row[key] = value.clone();
            }
        }
        for key in ["PatchGroup", "PatchBaselineId"] {
            if let Some(value) = report["Items"][0]["Details"]
                .get(key)
                .filter(|v| v.is_string())
            {
                row[key] = value.clone();
            }
        }
        for prefix in ["Compliant", "NonCompliant"] {
            for severity in COUNT_SEVERITIES {
                row[format!("{prefix}{severity}Count")] = json!(summary
                    [format!("{prefix}Summary")]["SeveritySummary"][format!("{severity}Count")]
                .to_string());
            }
        }
        content.push(row);
    }
    Ok(Some(
        json!({"TypeName":name,"SchemaVersion":"1.0","CaptureTime":capture,"Content":content}),
    ))
}

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if action == "PutComplianceItems" {
        return put(db, ctx, input);
    }
    if let Some(types) = input.get("ResourceTypes") {
        check_type(&types[0])?;
        if types.as_array().is_none_or(|v| v.len() != 1) {
            return Err(Error::new(
                "InvalidResourceType",
                "Specify ManagedInstance once",
            ));
        }
    }
    let id = if let Some(ids) = input.get("ResourceIds") {
        if ids.as_array().is_none_or(|v| v.len() != 1) {
            return Err(Error::new("InvalidResourceId", "Specify one resource"));
        }
        Some(resource(&ids[0])?)
    } else {
        None
    };
    let items = action == "ListComplianceItems";
    let mut summaries = BTreeMap::<(String, String), summary::Counts>::new();
    let mut values = Vec::new();
    let mut stmt = reports(db, id.is_some())?;
    for row in stmt.query_and_then(params![ctx.account, ctx.region, id], report_row)? {
        let (resource, kind, mut report) = row?;
        if !items {
            summaries
                .entry((kind, resource))
                .or_default()
                .report(&report);
            continue;
        }
        let execution = report["ExecutionSummary"].take();
        for mut item in report["Items"].as_array_mut().unwrap().drain(..) {
            item["ExecutionSummary"] = execution.clone();
            item["ResourceId"] = json!(resource);
            item["ResourceType"] = json!("ManagedInstance");
            item["ComplianceType"] = json!(kind);
            values.push(item);
        }
    }
    values.extend(
        summaries
            .into_iter()
            .map(|((kind, id), counts)| counts.resource(&kind, &id)),
    );
    filter(input, &mut values, items)?;
    let key = match action {
        "ListComplianceItems" => "ComplianceItems",
        "ListResourceComplianceSummaries" => "ResourceComplianceSummaryItems",
        _ => {
            values = summary::aggregate(values);
            "ComplianceSummaryItems"
        }
    };
    let mut result = page(ctx, action, input, values, 50)?;
    let data = result
        .as_object_mut()
        .unwrap()
        .remove("Parameters")
        .unwrap();
    result[key] = data;
    Ok(result)
}

use super::*;
mod aggregate;

const FIELDS: &[&str] = &[
    "AccountId",
    "Region",
    "OpsItemId",
    "OpsItemArn",
    "OpsItemType",
    "Title",
    "Description",
    "Source",
    "Status",
    "Priority",
    "Severity",
    "Category",
    "CreatedBy",
    "CreatedTime",
    "LastModifiedBy",
    "LastModifiedTime",
    "Version",
    "OperationalData",
    "Notifications",
    "RelatedItems",
    "ActualStartTime",
    "ActualEndTime",
    "PlannedStartTime",
    "PlannedEndTime",
];

fn field(key: &str) -> &str {
    key.strip_prefix("AWS:OpsItem.").unwrap_or(key)
}

fn filters(input: &Value) -> Result<&[Value], Error> {
    let Some(value) = input.get("Filters") else {
        return Ok(&[]);
    };
    let bad = || Error::new("InvalidFilter", "Invalid OpsItem summary filter");
    let filters = value
        .as_array()
        .filter(|v| (1..=5).contains(&v.len()))
        .ok_or_else(bad)?;
    for filter in filters {
        let key = filter["Key"].as_str().ok_or_else(bad)?;
        if key.len() > 200 || !FIELDS.contains(&field(key)) {
            return Err(bad());
        }
        if let Some(op) = filter.get("Type") {
            if !matches!(
                op.as_str(),
                Some("Equal" | "NotEqual" | "BeginWith" | "LessThan" | "GreaterThan" | "Exists")
            ) {
                return Err(bad());
            }
        }
        filter["Values"]
            .as_array()
            .filter(|v| {
                (1..=40).contains(&v.len())
                    && v.iter()
                        .all(|s| s.as_str().is_some_and(|s| s.chars().count() <= 256))
            })
            .ok_or_else(bad)?;
    }
    Ok(filters)
}

fn matches(row: &Value, filters: &[Value]) -> bool {
    filters.iter().all(|filter| {
        let key = field(filter["Key"].as_str().unwrap());
        let Some(actual) = row[key].as_str() else {
            return false;
        };
        let op = filter["Type"].as_str().unwrap_or("Equal");
        let found = filter["Values"].as_array().unwrap().iter().any(|v| {
            let expected = v.as_str().unwrap();
            match op {
                "Exists" => true,
                "BeginWith" => actual.starts_with(expected),
                "LessThan" | "GreaterThan" => {
                    let comparison = actual
                        .parse::<f64>()
                        .ok()
                        .zip(expected.parse::<f64>().ok())
                        .and_then(|(a, b)| a.partial_cmp(&b))
                        .unwrap_or_else(|| actual.cmp(expected));
                    if op == "LessThan" {
                        comparison.is_lt()
                    } else {
                        comparison.is_gt()
                    }
                }
                _ => actual.eq_ignore_ascii_case(expected),
            }
        });
        found != (op == "NotEqual")
    })
}

fn content(doc: &Value, ctx: &Context, region: &str) -> Value {
    let mut row = json!({"AccountId":ctx.account,"Region":region});
    for &key in FIELDS {
        let Some(value) = doc.get(key) else { continue };
        let value = if key.ends_with("Time") {
            value
                .as_f64()
                .and_then(|time| chrono::DateTime::from_timestamp_millis((time * 1000.) as i64))
                .map(|time| time.to_rfc3339_opts(chrono::SecondsFormat::Millis, true))
                .unwrap_or_else(|| value.as_str().unwrap_or_default().to_owned())
        } else if let Some(value) = value.as_str() {
            value.to_owned()
        } else if key == "OperationalData" {
            let mut data = json!({});
            if let Some(entries) = value.as_object() {
                for (name, value) in entries {
                    data[name] = json!({"type":value["Type"],"value":value["Value"]});
                }
            }
            data.to_string()
        } else if value.as_array().is_some_and(Vec::is_empty) {
            String::new()
        } else {
            value.to_string()
        };
        row[key] = json!(value);
    }
    row["RelatedItems"] = json!(
        if doc["RelatedOpsItems"].as_array().is_none_or(Vec::is_empty) {
            String::new()
        } else {
            doc["RelatedOpsItems"].to_string()
        }
    );
    row
}

pub(super) fn handle(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let filters = filters(input)?;
    if let Some(attributes) = input.get("ResultAttributes") {
        let bad = || {
            Error::new(
                "InvalidTypeNameException",
                "Only AWS:OpsItem result attributes are supported",
            )
        };
        let attributes = attributes
            .as_array()
            .filter(|a| !a.is_empty())
            .ok_or_else(bad)?;
        for attribute in attributes {
            if attribute["TypeName"] != "AWS:OpsItem" {
                return Err(bad());
            }
        }
    }
    let mut rows = Vec::new();
    let mut statement = db
        .prepare("SELECT document FROM ssm_ops_items WHERE account=?1 AND region=?2 ORDER BY id")?;
    for region in sync::ops_regions(db, ctx, input)? {
        let documents =
            statement.query_map(params![ctx.account, region], |r| r.get::<_, String>(0))?;
        for document in documents {
            let doc: Value = serde_json::from_str(&document?)?;
            let row = content(&doc, ctx, &region);
            if matches(&row, filters) {
                rows.push(row);
            }
        }
    }
    // Regions and the per-region SQL result are both ordered. Only wrap the
    // requested page of items in the Explorer response structure.
    let grouped = input.get("Aggregators").is_some();
    if grouped {
        rows = aggregate::get(input, &rows)?;
    }
    let mut result = super::page(ctx, "GetOpsSummary", input, rows, 50)?;
    let mut entities = result
        .as_object_mut()
        .unwrap()
        .remove("Parameters")
        .unwrap();
    if !grouped {
        for row in entities.as_array_mut().unwrap() {
            *row = json!({
                "Id":row["OpsItemId"],
                "Data":{"AWS:OpsItem":{"CaptureTime":row["LastModifiedTime"],"Content":[row]}}
            });
        }
    }
    result["Entities"] = entities;
    Ok(result)
}

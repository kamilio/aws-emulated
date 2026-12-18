//! Local managed-node inventory. Each upload replaces a node's item of that type.
use super::*;
mod aggregate;

fn kind(value: &Value) -> Result<&str, Error> {
    value["TypeName"]
        .as_str()
        .filter(|s| {
            s.len() <= 100
                && s.split_once(':')
                    .is_some_and(|(p, n)| matches!(p, "Custom" | "AWS") && !n.is_empty())
        })
        .ok_or_else(|| {
            Error::new(
                "InvalidTypeNameException",
                "Expected a Custom: or AWS: type name",
            )
        })
}
pub(super) fn node(input: &Value) -> Result<&str, Error> {
    let id = required(input, "InstanceId")?;
    if !valid_node(id) {
        return Err(Error::new("InvalidInstanceId", "Invalid managed node ID"));
    }
    Ok(id)
}
pub(super) fn valid_node(id: &str) -> bool {
    id.split_once('-').is_some_and(|(prefix, s)| {
        matches!((prefix, s.len()), ("mi", 17) | ("i", 8 | 17))
            && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
    })
}
fn version(s: &str) -> Result<(u32, u32), Error> {
    fn part(s: &str) -> Option<u32> {
        if s.len() > 6 || !s.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        s.parse().ok()
    }
    s.split_once('.')
        .and_then(|(a, b)| Some((part(a)?, part(b)?)))
        .ok_or_else(|| {
            Error::new(
                "UnsupportedInventorySchemaVersionException",
                "Invalid schema version",
            )
        })
}
fn put(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let id = node(input)?;
    let items = input["Items"]
        .as_array()
        .filter(|a| (1..=30).contains(&a.len()))
        .ok_or_else(|| invalid("Expected 1 to 30 inventory items"))?;
    let mut seen = BTreeSet::new();
    for item in items {
        let name = kind(item)?;
        let ver = required(item, "SchemaVersion")?;
        let number = version(ver)?;
        if !seen.insert(name) {
            return Err(invalid("Duplicate inventory type"));
        }
        let captured = required(item, "CaptureTime")?;
        if captured.len() != 20
            || !captured.starts_with("20")
            || chrono::NaiveDateTime::parse_from_str(captured, "%Y-%m-%dT%H:%M:%SZ").is_err()
        {
            return Err(invalid("Expected CaptureTime in UTC"));
        }
        if item.get("Context").is_some() {
            return Err(Error::new(
                "UnsupportedInventoryItemContextException",
                "Inventory contexts are not supported",
            ));
        }
        let mut attrs = BTreeMap::new();
        let mut schemas=db.prepare_cached("SELECT version,attributes,disabled FROM ssm_inventory_schemas WHERE account=?1 AND region=?2 AND kind=?3")?;
        let mut rows = schemas.query(params![ctx.account, ctx.region, name])?;
        while let Some(row) = rows.next()? {
            let existing: String = row.get(0)?;
            if row.get::<_, bool>(2)? && number <= version(&existing)? {
                return Err(Error::new(
                    "UnsupportedInventorySchemaVersionException",
                    "This inventory schema version is disabled",
                ));
            }
            if existing == ver {
                attrs =
                    serde_json::from_str::<BTreeMap<String, String>>(&row.get::<_, String>(1)?)?;
            }
        }
        let mut doc = item.clone();
        if let Some(hash) = item.get("ContentHash") {
            if hash.as_str().is_none_or(|s| s.is_empty() || s.len() > 256) {
                return Err(invalid("Invalid ContentHash"));
            }
            let old:Option<String>=db.query_row("SELECT document FROM ssm_inventory WHERE account=?1 AND region=?2 AND instance=?3 AND kind=?4",params![ctx.account,ctx.region,id,name],|r|r.get(0)).optional()?;
            if let Some(old) = old {
                let old: Value = serde_json::from_str(&old)?;
                if old["ContentHash"] == *hash && old["SchemaVersion"] == ver {
                    doc["Content"] = old["Content"].clone();
                }
            }
            if doc.get("Content").is_none() {
                return Err(Error::new(
                    "ItemContentMismatchException",
                    "The hash has no matching inventory content",
                ));
            }
        }
        if doc.get("Content").is_none() {
            doc["Content"] = json!([]);
        }
        let bad = || {
            Error::new(
                "InvalidItemContentException",
                "Inventory entries must have consistently named string attributes",
            )
        };
        for entry in doc["Content"]
            .as_array()
            .filter(|a| a.len() <= 10000)
            .ok_or_else(bad)?
        {
            for (key, value) in entry.as_object().ok_or_else(bad)? {
                if key.is_empty()
                    || value.as_str().is_none_or(|v| v.len() > 4096)
                    || attrs
                        .insert(key.to_ascii_lowercase(), key.clone())
                        .is_some_and(|v| v != *key)
                {
                    return Err(bad());
                }
            }
        }
        db.execute("INSERT INTO ssm_inventory_schemas VALUES(?1,?2,?3,?4,?5,0) ON CONFLICT(account,region,kind,version) DO UPDATE SET attributes=excluded.attributes",params![ctx.account,ctx.region,name,ver,serde_json::to_string(&attrs)?])?;
        db.execute("INSERT INTO ssm_inventory VALUES(?1,?2,?3,?4,?5) ON CONFLICT(account,region,instance,kind) DO UPDATE SET document=excluded.document",params![ctx.account,ctx.region,id,name,doc.to_string()])?;
    }
    Ok(json!({}))
}

fn filters<'a>(
    input: &'a Value,
    default: &'a str,
) -> Result<Vec<(&'a str, &'a str, &'a str, &'a [Value])>, Error> {
    let Some(rows) = input.get("Filters") else {
        return Ok(Vec::new());
    };
    let bad = || Error::new("InvalidFilter", "Invalid inventory filter");
    rows.as_array()
        .filter(|a| (1..=5).contains(&a.len()))
        .ok_or_else(bad)?
        .iter()
        .map(|f| {
            let key = f["Key"].as_str().ok_or_else(bad)?;
            let (ty, field) = key.rsplit_once('.').unwrap_or((default, key));
            let op = f["Type"].as_str().unwrap_or("Equal");
            if field.is_empty()
                || !matches!(
                    op,
                    "Equal" | "NotEqual" | "Exists" | "BeginWith" | "GreaterThan" | "LessThan"
                )
            {
                return Err(bad());
            }
            let values = f["Values"]
                .as_array()
                .filter(|a| (1..=40).contains(&a.len()) && a.iter().all(Value::is_string))
                .ok_or_else(bad)?;
            Ok((ty, field, op, values.as_slice()))
        })
        .collect()
}
fn matches(ty: &str, row: &Value, field: &str, op: &str, values: &[Value]) -> bool {
    let Some(actual) = row[field].as_str() else {
        return false;
    };
    let found = values.iter().any(|v| {
        let expected = v.as_str().unwrap();
        if ty == "AWS:ComplianceSummary"
            && field.ends_with("Count")
            && matches!(op, "GreaterThan" | "LessThan")
        {
            return actual
                .parse::<i64>()
                .ok()
                .zip(expected.parse::<i64>().ok())
                .is_some_and(|(a, b)| if op == "GreaterThan" { a > b } else { a < b });
        }
        match op {
            "Exists" => true,
            "BeginWith" => actual.starts_with(expected),
            "GreaterThan" => actual > expected,
            "LessThan" => actual < expected,
            _ => actual.eq_ignore_ascii_case(expected),
        }
    });
    found != (op == "NotEqual")
}

fn page(
    ctx: &Context,
    action: &str,
    input: &Value,
    rows: Vec<Value>,
    field: &str,
) -> Result<Value, Error> {
    let mut result = super::page(
        ctx,
        action,
        input,
        rows,
        if field == "Schemas" { 200 } else { 50 },
    )?;
    result[field] = result
        .as_object_mut()
        .unwrap()
        .remove("Parameters")
        .unwrap();
    Ok(result)
}
fn entries(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let id = node(input)?;
    let name = kind(input)?;
    let filters = filters(input, name)?;
    let mut doc = load(db, ctx, id, name)?.unwrap_or_else(|| json!({"TypeName":name,"Content":[]}));
    let mut rows = std::mem::take(doc["Content"].as_array_mut().unwrap());
    rows.retain(|row| {
        filters
            .iter()
            .all(|&(ty, k, op, values)| ty == name && matches(ty, row, k, op, values))
    });
    let mut result = page(ctx, "ListInventoryEntries", input, rows, "Entries")?;
    result["InstanceId"] = json!(id);
    for key in ["TypeName", "SchemaVersion", "CaptureTime"] {
        if let Some(v) = doc.get(key) {
            result[key] = v.clone()
        }
    }
    Ok(result)
}
pub(super) const COMPLIANCE: [&str; 2] = ["AWS:ComplianceItem", "AWS:ComplianceSummary"];

pub(super) fn ids(db: &Connection, ctx: &Context, name: &str) -> Result<Vec<String>, Error> {
    let sql = if COMPLIANCE.contains(&name) {
        "SELECT instance FROM ssm_inventory WHERE account=?1 AND region=?2 AND kind=?3
         UNION SELECT resource FROM ssm_compliance WHERE account=?1 AND region=?2 ORDER BY 1"
    } else {
        "SELECT instance FROM ssm_inventory WHERE account=?1 AND region=?2 AND kind=?3 ORDER BY instance"
    };
    let mut stmt = db.prepare_cached(sql)?;
    Ok(stmt
        .query_map(params![ctx.account, ctx.region, name], |row| row.get(0))?
        .collect::<Result<_, _>>()?)
}

pub(super) fn load(
    db: &Connection,
    ctx: &Context,
    id: &str,
    name: &str,
) -> Result<Option<Value>, Error> {
    if COMPLIANCE.contains(&name) {
        if let Some(doc) = compliance::inventory(db, ctx, id, name)? {
            return Ok(Some(doc));
        }
    }
    let mut lookup=db.prepare_cached("SELECT document FROM ssm_inventory WHERE account=?1 AND region=?2 AND instance=?3 AND kind=?4")?;
    let raw = lookup
        .query_row(params![ctx.account, ctx.region, id, name], |r| {
            r.get::<_, String>(0)
        })
        .optional()?;
    raw.map(|r| serde_json::from_str(&r).map_err(Error::from))
        .transpose()
}

fn filtered_ids(
    db: &Connection,
    ctx: &Context,
    input: &Value,
    name: &str,
) -> Result<Vec<String>, Error> {
    let filters = filters(input, name)?;
    if filters.is_empty() {
        return ids(db, ctx, name);
    }
    let types = filters.iter().map(|f| f.0).collect::<BTreeSet<_>>();
    let mut selected = Vec::new();
    'nodes: for id in ids(db, ctx, name)? {
        for &ty in &types {
            let Some(doc) = load(db, ctx, &id, ty)? else {
                continue 'nodes;
            };
            if !doc["Content"].as_array().unwrap().iter().any(|row| {
                filters
                    .iter()
                    .all(|&(t, k, op, v)| t != ty || matches(t, row, k, op, v))
            }) {
                continue 'nodes;
            }
        }
        selected.push(id);
    }
    Ok(selected)
}

fn get(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    if input.get("Aggregators").is_some() {
        return aggregate::get(db, ctx, input);
    }
    let name = match input.get("ResultAttributes") {
        None => "AWS:InstanceInformation",
        Some(v) => kind(
            &v.as_array().filter(|a| a.len() == 1).ok_or_else(|| {
                Error::new(
                    "InvalidResultAttributeException",
                    "Specify one result attribute",
                )
            })?[0],
        )?,
    };
    // Page node IDs before loading result documents.
    let ids = filtered_ids(db, ctx, input, name)?
        .into_iter()
        .map(Value::String)
        .collect();
    let mut result = page(ctx, "GetInventory", input, ids, "Entities")?;
    for entity in result["Entities"].as_array_mut().unwrap() {
        let id = entity.as_str().unwrap();
        let doc =
            load(db, ctx, id, name)?.ok_or_else(|| Error::internal("Missing inventory item"))?;
        *entity = json!({"Id":id,"Data":{(name):doc}});
    }
    Ok(result)
}

fn delete(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let name = kind(input)?;
    if !name.starts_with("Custom:") {
        return Err(Error::new(
            "InvalidTypeNameException",
            "Only custom inventory can be deleted",
        ));
    }
    if input.get("DryRun").is_some_and(|v| v != false) {
        return Err(Error::unsupported("Inventory deletion preview"));
    }
    let token = input["ClientToken"].as_str();
    let reply = |doc: &Value| json!({"TypeName":name,"DeletionId":doc["DeletionId"],"DeletionSummary":doc["DeletionSummary"]});
    if let Some(token) = token {
        if uuid::Uuid::parse_str(token).is_err() {
            return Err(invalid("Invalid ClientToken"));
        }
        if let Some((request,raw))=db.query_row("SELECT request,document FROM ssm_inventory_deletions WHERE account=?1 AND region=?2 AND token=?3",params![ctx.account,ctx.region,token],|r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?))).optional()?{
            if serde_json::from_str::<Value>(&request)?!=*input{return Err(Error::new("InvalidDeleteInventoryParametersException","ClientToken previously used with other parameters"))}
            return Ok(reply(&serde_json::from_str(&raw)?))
        }
    }
    let mut stmt=db.prepare("SELECT json_extract(document,'$.SchemaVersion'),count(*) FROM ssm_inventory WHERE account=?1 AND region=?2 AND kind=?3 GROUP BY 1")?;
    let mut total = 0;
    let mut summary = vec![];
    let mut rows = stmt.query(params![ctx.account, ctx.region, name])?;
    while let Some(row) = rows.next()? {
        let count: i64 = row.get(1)?;
        total += count;
        summary.push(json!({"Version":row.get::<_,String>(0)?,"Count":count,"RemainingCount":0}));
    }
    let scope = params![ctx.account, ctx.region, name];
    match input.get("SchemaDeleteOption").map(Value::as_str) {
        Some(Some("DeleteSchema")) => {
            db.execute(
                "DELETE FROM ssm_inventory_schemas WHERE account=?1 AND region=?2 AND kind=?3",
                scope,
            )?;
        }
        Some(Some("DisableSchema")) => {
            db.execute("UPDATE ssm_inventory_schemas SET disabled=1 WHERE account=?1 AND region=?2 AND kind=?3",scope)?;
        }
        None => {}
        _ => {
            return Err(Error::new(
                "InvalidOptionException",
                "Invalid schema deletion option",
            ));
        }
    }
    db.execute(
        "DELETE FROM ssm_inventory WHERE account=?1 AND region=?2 AND kind=?3",
        scope,
    )?;
    let id = uuid::Uuid::new_v4().to_string();
    let now = chrono::Utc::now().timestamp_millis() as f64 / 1000.;
    let status = json!({"TypeName":name,"DeletionId":id,"LastStatus":"Complete","DeletionStartTime":now,"LastStatusUpdateTime":now,
        "DeletionSummary":{"TotalCount":total,"RemainingCount":0,"SummaryItems":summary}});
    db.execute(
        "INSERT INTO ssm_inventory_deletions VALUES(?1,?2,?3,?4,?5,?6)",
        params![
            ctx.account,
            ctx.region,
            id,
            token,
            input.to_string(),
            status.to_string()
        ],
    )?;
    Ok(reply(&status))
}

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    match action {
        "PutInventory" => put(db, ctx, input),
        "ListInventoryEntries" => entries(db, ctx, input),
        "GetInventory" => get(db, ctx, input),
        "DeleteInventory" => delete(db, ctx, input),
        "DescribeInventoryDeletions" => {
            let id = input["DeletionId"].as_str();
            let mut stmt=db.prepare("SELECT document FROM ssm_inventory_deletions WHERE account=?1 AND region=?2 AND (?3 IS NULL OR id=?3) ORDER BY rowid DESC")?;
            let rows = stmt
                .query_map(params![ctx.account, ctx.region, id], |r| {
                    r.get::<_, String>(0)
                })?
                .map(|r| Ok(serde_json::from_str(&r?)?))
                .collect::<Result<Vec<_>, Error>>()?;
            if id.is_some() && rows.is_empty() {
                return Err(Error::new(
                    "InvalidDeletionIdException",
                    "Unknown inventory deletion",
                ));
            }
            page(ctx, action, input, rows, "InventoryDeletions")
        }
        "GetInventorySchema" => {
            if input["SubType"] == true {
                return Err(Error::unsupported("Inventory schema subtypes"));
            }
            if input["MaxResults"].as_u64().is_some_and(|n| n < 50) {
                return Err(invalid("MaxResults must be at least 50"));
            }
            let requested = input["TypeName"].as_str();
            if input["Aggregator"] == true {
                return page(ctx, action, input, aggregate::schemas(requested), "Schemas");
            }
            let mut stmt=db.prepare("SELECT kind,version,attributes FROM ssm_inventory_schemas WHERE account=?1 AND region=?2 AND (?3 IS NULL OR kind=?3) ORDER BY kind,version")?;
            let mut rows =
                stmt.query(params![ctx.account, ctx.region, input["TypeName"].as_str()])?;
            let mut schemas = Vec::new();
            while let Some(row) = rows.next()? {
                let attrs: BTreeMap<String, String> =
                    serde_json::from_str(&row.get::<_, String>(2)?)?;
                let attributes = attrs
                    .values()
                    .map(|name| json!({"Name":name,"DataType":"string"}))
                    .collect::<Vec<_>>();
                schemas.push(json!({"TypeName":row.get::<_,String>(0)?,"Version":row.get::<_,String>(1)?,"Attributes":attributes}));
            }
            if requested.is_some()
                || db.query_row(
                    "SELECT EXISTS(SELECT 1 FROM ssm_compliance WHERE account=?1 AND region=?2)",
                    params![ctx.account, ctx.region],
                    |r| r.get::<_, bool>(0),
                )?
            {
                for name in COMPLIANCE {
                    if requested.is_none_or(|q| q == name) {
                        schemas.retain(|s| s["TypeName"] != name || s["Version"] != "1.0");
                        schemas.push(compliance::schema(name));
                    }
                }
                schemas.sort_by_key(|s| s["TypeName"].to_string());
            }
            page(ctx, action, input, schemas, "Schemas")
        }
        _ => unreachable!(),
    }
}

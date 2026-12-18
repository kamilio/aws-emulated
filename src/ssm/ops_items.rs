use super::*;

fn bad(message: impl Into<String>) -> Error {
    Error::new("OpsItemInvalidParameterException", message)
}
fn string(value: &Value, maximum: usize) -> Result<&str, Error> {
    value
        .as_str()
        .filter(|s| !s.trim().is_empty() && s.chars().count() <= maximum)
        .ok_or_else(|| bad("Invalid string value"))
}
fn id(value: &Value) -> Result<&str, Error> {
    let s = string(value, 15)?;
    if s.len() != 15
        || !s.starts_with("oi-")
        || !s[3..]
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err(bad("Invalid OpsItemId"));
    }
    Ok(s)
}
fn now() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_secs_f64()
}
fn actor(ctx: &Context) -> Value {
    ctx.identity
        .as_ref()
        .and_then(|i| i.get("Arn"))
        .cloned()
        .unwrap_or_else(|| json!(format!("arn:{}:iam::{}:root", ctx.partition(), ctx.account)))
}
fn load(db: &Connection, ctx: &Context, id: &str) -> Result<Value, Error> {
    let document: Option<String> = db
        .query_row(
            "SELECT document FROM ssm_ops_items WHERE account=?1 AND region=?2 AND id=?3",
            params![ctx.account, ctx.region, id],
            |r| r.get(0),
        )
        .optional()?;
    document
        .map(|s| serde_json::from_str(&s).map_err(Error::from))
        .transpose()?
        .ok_or_else(|| Error::new("OpsItemNotFoundException", "OpsItem does not exist"))
}
fn save(
    db: &Connection,
    ctx: &Context,
    doc: &Value,
    action: &str,
    association: Option<&str>,
) -> Result<(), Error> {
    if let Some(value) = doc["OperationalData"]["/aws/dedup"].get("Value") {
        let data: Value = serde_json::from_str(string(value, 20480)?)
            .map_err(|_| bad("Invalid deduplication data"))?;
        let dedup = string(&data["dedupString"], 20480)?;
        if doc["Status"] != "Resolved" {
            let mut statement = db.prepare(
                "SELECT document FROM ssm_ops_items WHERE account=?1 AND region=?2 AND id<>?3",
            )?;
            let rows = statement
                .query_map(
                    params![ctx.account, ctx.region, doc["OpsItemId"].as_str()],
                    |r| r.get::<_, String>(0),
                )?
                .collect::<Result<Vec<_>, _>>()?;
            for row in rows {
                let other: Value = serde_json::from_str(&row)?;
                let other_dedup = other["OperationalData"]["/aws/dedup"]["Value"]
                    .as_str()
                    .and_then(|s| serde_json::from_str::<Value>(s).ok());
                if other["Status"] != "Resolved"
                    && other_dedup
                        .as_ref()
                        .is_some_and(|v| v["dedupString"] == dedup)
                {
                    return Err(Error::new(
                        "OpsItemAlreadyExistsException",
                        "An unresolved OpsItem has the same deduplication string",
                    ));
                }
            }
        }
    }
    db.execute("INSERT INTO ssm_ops_items VALUES(?1,?2,?3,?4) ON CONFLICT(account,region,id) DO UPDATE SET document=excluded.document", params![ctx.account,ctx.region,doc["OpsItemId"].as_str(),doc.to_string()])?;
    let mut detail =
        json!({"OpsItemId":doc["OpsItemId"], "Status":doc["Status"], "Version":doc["Version"]});
    if let Some(id) = association {
        detail["AssociationId"] = json!(id);
    }
    let event = json!({
        "OpsItemId":doc["OpsItemId"], "EventId":uuid::Uuid::new_v4().to_string(),
        "Source":"aws.ssm", "DetailType":action, "Detail":detail.to_string(),
        "CreatedBy":{"Arn":actor(ctx)}, "CreatedTime":now()
    });
    db.execute(
        "INSERT INTO ssm_ops_item_events(account,region,item,document) VALUES(?1,?2,?3,?4)",
        params![
            ctx.account,
            ctx.region,
            doc["OpsItemId"].as_str(),
            event.to_string()
        ],
    )?;
    Ok(())
}
fn operational(value: &Value) -> Result<(), Error> {
    let values = value
        .as_object()
        .ok_or_else(|| bad("Invalid OperationalData"))?;
    for (key, entry) in values {
        string(&json!(key), 128)?;
        if !matches!(
            key.as_str(),
            "/aws/resources" | "/aws/automations" | "/aws/dedup"
        ) && [
            "amazon", "aws", "amzn", "ssm", "/amazon", "/aws", "/amzn", "/ssm",
        ]
        .iter()
        .any(|p| key.starts_with(p))
        {
            return Err(bad("Reserved operational data key"));
        }
        string(&entry["Value"], 20 * 1024)?;
        if entry.get("Type").is_some()
            && !matches!(entry["Type"].as_str(), Some("String" | "SearchableString"))
        {
            return Err(bad("Invalid operational data type"));
        }
    }
    Ok(())
}
fn update(doc: &mut Value, input: &Value) -> Result<(), Error> {
    for (key, max) in [
        ("Description", 2048),
        ("Title", 1024),
        ("Source", 128),
        ("Category", 64),
        ("Severity", 64),
    ] {
        if let Some(v) = input.get(key) {
            string(v, max)?;
            doc[key] = v.clone();
        }
    }
    if let Some(v) = input.get("Priority") {
        if !v.as_u64().is_some_and(|v| (1..=5).contains(&v)) {
            return Err(bad("Invalid Priority"));
        }
        doc["Priority"] = v.clone();
    }
    if let Some(v) = input.get("Status") {
        if !matches!(
            v.as_str(),
            Some(
                "Open"
                    | "InProgress"
                    | "Resolved"
                    | "Pending"
                    | "TimedOut"
                    | "Cancelling"
                    | "Cancelled"
                    | "Failed"
                    | "CompletedWithSuccess"
                    | "CompletedWithFailure"
                    | "Scheduled"
                    | "RunbookInProgress"
                    | "PendingChangeCalendarOverride"
                    | "ChangeCalendarOverrideApproved"
                    | "ChangeCalendarOverrideRejected"
                    | "PendingApproval"
                    | "Approved"
                    | "Revoked"
                    | "Rejected"
                    | "Closed"
            )
        ) {
            return Err(bad("Invalid Status"));
        }
        doc["Status"] = v.clone();
    }
    if let Some(v) = input.get("OperationalData") {
        operational(v)?;
        doc["OperationalData"]
            .as_object_mut()
            .expect("data")
            .extend(v.as_object().expect("validated").clone());
    }
    if let Some(v) = input.get("OperationalDataToDelete") {
        for key in v
            .as_array()
            .ok_or_else(|| bad("Invalid OperationalDataToDelete"))?
        {
            let key = string(key, 128)?;
            if input["OperationalData"].get(key).is_some() {
                return Err(bad(
                    "Cannot update and delete the same operational data key",
                ));
            }
            doc["OperationalData"]
                .as_object_mut()
                .expect("data")
                .remove(key);
        }
    }
    for key in [
        "ActualStartTime",
        "ActualEndTime",
        "PlannedStartTime",
        "PlannedEndTime",
    ] {
        if let Some(v) = input.get(key) {
            if !v.is_number() {
                return Err(bad("Invalid timestamp"));
            }
            doc[key] = v.clone();
        }
    }
    for key in ["Notifications", "RelatedOpsItems"] {
        if let Some(v) = input.get(key) {
            for entry in v.as_array().ok_or_else(|| bad("Invalid list"))? {
                if key == "RelatedOpsItems" {
                    id(&entry["OpsItemId"])?;
                } else {
                    string(&entry["Arn"], 2048)?;
                }
            }
            doc[key] = v.clone();
        }
    }
    Ok(())
}
fn filters(input: &Value, name: &str, related: bool) -> Result<Vec<Value>, Error> {
    let filters = input
        .get(name)
        .map(|v| v.as_array().cloned().ok_or_else(|| bad("Invalid filters")))
        .transpose()?
        .unwrap_or_default();
    for f in &filters {
        let key = string(&f["Key"], 128)?;
        let allowed = if related {
            matches!(key, "ResourceType" | "AssociationId" | "ResourceUri")
        } else {
            matches!(
                key,
                "Status"
                    | "CreatedBy"
                    | "Source"
                    | "Priority"
                    | "Title"
                    | "OpsItemId"
                    | "CreatedTime"
                    | "LastModifiedTime"
                    | "ActualStartTime"
                    | "ActualEndTime"
                    | "PlannedStartTime"
                    | "PlannedEndTime"
                    | "OperationalDataKey"
                    | "OperationalDataValue"
                    | "Category"
                    | "Severity"
                    | "OpsItemType"
                    | "AccountId"
            )
        };
        if !allowed {
            return Err(bad("Unsupported filter key"));
        }
        if !matches!(
            f["Operator"].as_str(),
            Some("Equal" | "Contains" | "GreaterThan" | "LessThan")
        ) || (related && f["Operator"] != "Equal")
        {
            return Err(bad("Invalid filter operator"));
        }
        let values = f["Values"]
            .as_array()
            .filter(|v| !v.is_empty())
            .ok_or_else(|| bad("Filter values must not be empty"))?;
        for value in values {
            string(value, 20480)?;
        }
    }
    Ok(filters)
}
fn matches_filters(doc: &Value, filters: &[Value], ctx: &Context) -> bool {
    filters.iter().all(|f| {
        let key = f["Key"].as_str().expect("key");
        let candidates: Vec<Value> = match key {
            "AccountId" => vec![json!(ctx.account)],
            "OperationalDataKey" | "OperationalDataValue" => doc["OperationalData"]
                .as_object()
                .into_iter()
                .flatten()
                .filter(|(_, v)| v["Type"] == "SearchableString")
                .map(|(k, v)| {
                    if key == "OperationalDataKey" {
                        json!(k)
                    } else {
                        v["Value"].clone()
                    }
                })
                .collect(),
            _ => vec![doc[key].clone()],
        };
        candidates.iter().filter(|v| !v.is_null()).any(|actual| {
            f["Values"].as_array().expect("values").iter().any(|v| {
                let actual_text = actual
                    .as_str()
                    .map(str::to_owned)
                    .unwrap_or_else(|| actual.to_string());
                let expected = v.as_str().expect("value");
                let number = expected.parse::<f64>().ok().or_else(|| {
                    key.ends_with("Time")
                        .then(|| {
                            chrono::DateTime::parse_from_rfc3339(expected)
                                .ok()
                                .map(|t| t.timestamp_millis() as f64 / 1000.0)
                        })
                        .flatten()
                });
                match f["Operator"].as_str().expect("operator") {
                    "Equal" => {
                        actual_text == expected
                            || (key.ends_with("Time")
                                && actual.as_f64().zip(number).is_some_and(|(a, b)| a == b))
                    }
                    "Contains" => actual_text.contains(expected),
                    op => actual_text
                        .parse::<f64>()
                        .ok()
                        .zip(number)
                        .is_some_and(|(a, b)| if op == "GreaterThan" { a > b } else { a < b }),
                }
            })
        })
    })
}
fn list_events(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let mut ids = BTreeSet::new();
    for filter in filters(input, "Filters", false)? {
        if filter["Key"] != "OpsItemId" || filter["Operator"] != "Equal" {
            return Err(bad("Events support only OpsItemId Equal filters"));
        }
        for value in filter["Values"].as_array().expect("validated filter") {
            ids.insert(id(value)?.to_owned());
        }
    }
    let limit = input
        .get("MaxResults")
        .map_or(Some(50), Value::as_i64)
        .filter(|n| (1..=50).contains(n))
        .ok_or_else(|| bad("Invalid MaxResults"))?;
    let binding = json!([ctx.account, ctx.region, ids]);
    // Seek by sequence so concurrent writes cannot shift the next page.
    let before = if let Some(token) = input.get("NextToken") {
        let invalid = || bad("Invalid event pagination token");
        let bytes = STANDARD
            .decode(token.as_str().ok_or_else(invalid)?)
            .map_err(|_| invalid())?;
        let (scope, seq): (Value, i64) = serde_json::from_slice(&bytes).map_err(|_| invalid())?;
        if scope != binding || seq <= 0 {
            return Err(invalid());
        }
        seq
    } else {
        i64::MAX
    };
    let mut sql = String::from(
        "SELECT seq,document FROM ssm_ops_item_events WHERE account=?1 AND region=?2 AND seq<?3",
    );
    if !ids.is_empty() {
        sql.push_str(" AND item IN (SELECT value FROM json_each(?5))");
    }
    sql.push_str(" ORDER BY seq DESC LIMIT ?4");
    let mut statement = db.prepare(&sql)?;
    let mut rows = if ids.is_empty() {
        statement.query(params![ctx.account, ctx.region, before, limit + 1])?
    } else {
        statement.query(params![
            ctx.account,
            ctx.region,
            before,
            limit + 1,
            json!(ids).to_string()
        ])?
    };
    let mut summaries = Vec::new();
    let mut result = json!({});
    let mut last = before;
    while let Some(row) = rows.next()? {
        if summaries.len() == limit as usize {
            result["NextToken"] = json!(STANDARD.encode(serde_json::to_vec(&(binding, last))?));
            break;
        }
        last = row.get(0)?;
        summaries.push(serde_json::from_str::<Value>(&row.get::<_, String>(1)?)?);
    }
    result["Summaries"] = Value::Array(summaries);
    Ok(result)
}

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if action == "ListOpsItemEvents" {
        return list_events(db, ctx, input);
    }
    if matches!(action, "DescribeOpsItems" | "ListOpsItemRelatedItems") {
        let related = action == "ListOpsItemRelatedItems";
        let filters = filters(
            input,
            if related { "Filters" } else { "OpsItemFilters" },
            related,
        )?;
        if related && input.get("OpsItemId").is_some() {
            id(&input["OpsItemId"])?;
        }
        let mut statement = db.prepare(
            "SELECT document FROM ssm_ops_items WHERE account=?1 AND region=?2 ORDER BY id",
        )?;
        let rows = statement
            .query_map(params![ctx.account, ctx.region], |r| r.get::<_, String>(0))?
            .collect::<Result<Vec<_>, _>>()?;
        let mut values = Vec::new();
        for row in rows {
            let mut doc: Value = serde_json::from_str(&row)?;
            if related {
                if input.get("OpsItemId").is_some() && input["OpsItemId"] != doc["OpsItemId"] {
                    continue;
                }
                values.extend(
                    doc["_RelatedItems"]
                        .as_array()
                        .expect("related")
                        .iter()
                        .filter(|v| matches_filters(v, &filters, ctx))
                        .cloned(),
                );
            } else if matches_filters(&doc, &filters, ctx) {
                for key in [
                    "_RelatedItems",
                    "Tags",
                    "Description",
                    "Notifications",
                    "RelatedOpsItems",
                    "Version",
                    "OpsItemArn",
                ] {
                    doc.as_object_mut().expect("doc").remove(key);
                }
                doc["OperationalData"]
                    .as_object_mut()
                    .expect("data")
                    .retain(|_, v| v["Type"] == "SearchableString");
                values.push(doc);
            }
        }
        let mut result = super::page(ctx, action, input, values, 50).map_err(|e| bad(e.message))?;
        let values = result
            .as_object_mut()
            .expect("page")
            .remove("Parameters")
            .expect("values");
        result[if related {
            "Summaries"
        } else {
            "OpsItemSummaries"
        }] = values;
        return Ok(result);
    }
    if action == "CreateOpsItem" {
        for (key, max) in [("Description", 2048), ("Source", 128), ("Title", 1024)] {
            string(&input[key], max)?;
        }
        if let Some(account) = input.get("AccountId") {
            if account.as_str() != Some(ctx.account.as_str()) {
                return Err(bad("Cross-account OpsItems are not supported"));
            }
        }
        let kind = input
            .get("OpsItemType")
            .cloned()
            .unwrap_or(json!("/aws/issue"));
        if !matches!(
            kind.as_str(),
            Some("/aws/issue" | "/aws/insight" | "/aws/changerequest")
        ) {
            return Err(bad("Invalid OpsItemType"));
        }
        let id = format!("oi-{}", &uuid::Uuid::new_v4().simple().to_string()[..12]);
        let arn = format!(
            "arn:{}:ssm:{}:{}:opsitem/{}",
            ctx.partition(),
            ctx.region,
            ctx.account,
            id
        );
        let time = now();
        let mut doc = json!({"OpsItemId":id,"OpsItemArn":arn,"OpsItemType":kind,"Status":"Open","Version":"1","OperationalData":{},"RelatedOpsItems":[],"Notifications":[],"_RelatedItems":[],"CreatedTime":time,"LastModifiedTime":time,"CreatedBy":actor(ctx),"LastModifiedBy":actor(ctx)});
        update(&mut doc, input)?;
        if let Some(tags) = input.get("Tags") {
            doc["Tags"] = json!(tag_values(parse_tags(tags).map_err(|e| bad(e.message))?));
        }
        save(db, ctx, &doc, action, None)?;
        return Ok(json!({"OpsItemId":id,"OpsItemArn":arn}));
    }
    let item_id = id(&input["OpsItemId"])?;
    if action == "DeleteOpsItem" {
        db.execute(
            "DELETE FROM ssm_ops_item_events WHERE account=?1 AND region=?2 AND item=?3",
            params![ctx.account, ctx.region, item_id],
        )?;
        db.execute(
            "DELETE FROM ssm_ops_items WHERE account=?1 AND region=?2 AND id=?3",
            params![ctx.account, ctx.region, item_id],
        )?;
        return Ok(json!({}));
    }
    let mut doc = load(db, ctx, item_id)?;
    if input.get("OpsItemArn").is_some() && input["OpsItemArn"] != doc["OpsItemArn"] {
        return Err(bad("OpsItemArn does not match OpsItemId"));
    }
    match action {
        "GetOpsItem" => {
            doc.as_object_mut().expect("doc").remove("_RelatedItems");
            doc.as_object_mut().expect("doc").remove("Tags");
            return Ok(json!({"OpsItem":doc}));
        }
        "UpdateOpsItem" => {
            update(&mut doc, input)?;
            let version = doc["Version"]
                .as_str()
                .expect("version")
                .parse::<u64>()
                .expect("version")
                + 1;
            doc["Version"] = json!(version.to_string());
            doc["LastModifiedTime"] = json!(now());
            doc["LastModifiedBy"] = actor(ctx);
        }
        "AssociateOpsItemRelatedItem" => {
            let association = string(&input["AssociationType"], 128)?;
            let resource = string(&input["ResourceType"], 128)?;
            string(&input["ResourceUri"], 2048)?;
            if !matches!(association, "IsParentOf" | "RelatesTo")
                || !matches!(
                    resource,
                    "AWS::SSMIncidents::IncidentRecord" | "AWS::SSM::Document"
                )
            {
                return Err(bad("Unsupported association or resource type"));
            }
            let items = doc["_RelatedItems"].as_array_mut().expect("related");
            if items.iter().any(|v| {
                v["AssociationType"] == input["AssociationType"]
                    && v["ResourceType"] == input["ResourceType"]
                    && v["ResourceUri"] == input["ResourceUri"]
            }) {
                return Err(Error::new(
                    "OpsItemRelatedItemAlreadyExistsException",
                    "Related item already exists",
                ));
            }
            let association_id = uuid::Uuid::new_v4().to_string();
            let time = now();
            items.push(json!({"OpsItemId":item_id,"AssociationId":association_id,"AssociationType":association,"ResourceType":resource,"ResourceUri":input["ResourceUri"],"CreatedTime":time,"LastModifiedTime":time,"CreatedBy":{"Arn":actor(ctx)},"LastModifiedBy":{"Arn":actor(ctx)}}));
            save(db, ctx, &doc, action, Some(&association_id))?;
            return Ok(json!({"AssociationId":association_id}));
        }
        "DisassociateOpsItemRelatedItem" => {
            let association = string(&input["AssociationId"], 128)?;
            let items = doc["_RelatedItems"].as_array_mut().expect("related");
            let index = items
                .iter()
                .position(|v| v["AssociationId"] == association)
                .ok_or_else(|| {
                    Error::new(
                        "OpsItemRelatedItemAssociationNotFoundException",
                        "Association does not exist",
                    )
                })?;
            items.remove(index);
        }
        _ => return Err(Error::unsupported(action)),
    }
    save(db, ctx, &doc, action, input["AssociationId"].as_str())?;
    Ok(json!({}))
}

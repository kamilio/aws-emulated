//! DynamoDB-owned Contributor Insights settings and capacity observations.
use super::*;
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};

fn index<'a>(table: &'a Table, name: &str) -> Result<Option<&'a Value>, Error> {
    if name.is_empty() {
        return Ok(None);
    }
    table.description["GlobalSecondaryIndexes"]
        .as_array()
        .and_then(|v| v.iter().find(|v| v["IndexName"] == name))
        .map(Some)
        .ok_or_else(|| {
            Error::new(
                "ResourceNotFoundException",
                "Global secondary index does not exist",
            )
        })
}
fn settings(db: &Connection, table: &Table, name: &str) -> Result<Value, Error> {
    let raw:Option<String>=db.query_row("SELECT document FROM dynamodb_contributor_insights WHERE table_id=?1 AND index_name=?2",params![table.id,name],|r|r.get(0)).optional()?;
    Ok(match raw {
        Some(v) => serde_json::from_str(&v)?,
        None => {
            json!({"ContributorInsightsStatus":"DISABLED","ContributorInsightsMode":"ACCESSED_AND_THROTTLED_KEYS","Rules":{}})
        }
    })
}
fn public(table: &Table, name: &str, doc: &Value, describe: bool) -> Value {
    let mut result = json!({"TableName":table.description["TableName"],"ContributorInsightsStatus":doc["ContributorInsightsStatus"],"ContributorInsightsMode":doc["ContributorInsightsMode"]});
    if !name.is_empty() {
        result["IndexName"] = json!(name);
    }
    if describe {
        result["ContributorInsightsRuleList"] = json!(
            doc["Rules"]
                .as_object()
                .unwrap()
                .values()
                .map(|v| v["Name"].clone())
                .collect::<Vec<_>>()
        );
        if let Some(time) = doc.get("LastUpdateDateTime") {
            result["LastUpdateDateTime"] = time.clone();
        }
    }
    result
}
pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if action == "ListContributorInsights" {
        return list(db, ctx, input);
    }
    let table = load(db, ctx, required(input, "TableName")?)?;
    table.available()?;
    let name = input
        .get("IndexName")
        .map(|_| required(input, "IndexName"))
        .transpose()?
        .unwrap_or("");
    let selected = index(&table, name)?;
    let mut doc = settings(db, &table, name)?;
    if action == "UpdateContributorInsights" {
        let action = required(input, "ContributorInsightsAction")?;
        if !matches!(action, "ENABLE" | "DISABLE") {
            return Err(invalid("Invalid ContributorInsightsAction"));
        }
        let mode = input
            .get("ContributorInsightsMode")
            .map(|_| required(input, "ContributorInsightsMode"))
            .transpose()?
            .unwrap_or(doc["ContributorInsightsMode"].as_str().unwrap())
            .to_owned();
        if !matches!(
            mode.as_str(),
            "ACCESSED_AND_THROTTLED_KEYS" | "THROTTLED_KEYS"
        ) {
            return Err(invalid("Invalid ContributorInsightsMode"));
        }
        #[cfg(not(feature = "cloudwatch"))]
        if action == "ENABLE" {
            return Err(Error::unsupported(
                "Contributor Insights requires native CloudWatch",
            ));
        }
        let enabled = action == "ENABLE";
        #[cfg(feature = "cloudwatch")]
        {
            let schema = selected
                .map(|v| &v["KeySchema"])
                .unwrap_or(&table.description["KeySchema"]);
            let hash = schema
                .as_array()
                .unwrap()
                .iter()
                .find(|v| v["KeyType"] == "HASH")
                .unwrap()["AttributeName"]
                .as_str()
                .unwrap();
            let range = schema
                .as_array()
                .unwrap()
                .iter()
                .find(|v| v["KeyType"] == "RANGE")
                .and_then(|v| v["AttributeName"].as_str());
            for kind in ["PKC", "PKT", "SKC", "SKT"] {
                let wanted = enabled
                    && (!kind.starts_with("SK") || range.is_some())
                    && (!kind.ends_with('C') || mode == "ACCESSED_AND_THROTTLED_KEYS");
                if !wanted {
                    if let Some(rule) = doc["Rules"].as_object_mut().unwrap().remove(kind) {
                        crate::cloudwatch::contributors::delete_provider(
                            db,
                            required(&rule, "Id")?,
                        )?;
                    }
                    continue;
                }
                if doc["Rules"].get(kind).is_some() {
                    continue;
                }
                let resource = format!(
                    "{}{}{}",
                    required(&table.description, "TableName")?,
                    if name.is_empty() { "" } else { "-" },
                    name
                );
                let resource = if resource.len() > 65 {
                    use sha2::Digest;
                    format!(
                        "{}-{:x}",
                        &resource[..45],
                        sha2::Sha256::digest(resource.as_bytes())
                    )[..65]
                        .to_owned()
                } else {
                    resource
                };
                let rule_name = format!(
                    "DynamoDBContributorInsights-{kind}-{resource}-{}",
                    (pitr::time() * 1000.0) as i64
                );
                let labels = if kind.starts_with("SK") {
                    vec![hash, range.unwrap()]
                } else {
                    vec![hash]
                };
                let definition = json!({"Schema":{"Name":"DynamoDBContributorInsights","Version":1},"Contribution":{"Keys":labels,"ValueOf":if kind.ends_with('C'){"ConsumedThroughputUnits"}else{"ThrottleCount"}},"AggregateOn":"Sum"});
                let id = crate::cloudwatch::contributors::create_provider(
                    db,
                    ctx,
                    &rule_name,
                    &definition,
                )
                .map_err(|mut error| {
                    if error.code == "LimitExceeded" {
                        error.code = "LimitExceededException".into();
                    }
                    error
                })?;
                doc["Rules"][kind] = json!({"Name":rule_name,"Id":id,"Keys":labels});
            }
        }
        #[cfg(not(feature = "cloudwatch"))]
        let _ = selected;
        doc["ContributorInsightsStatus"] = json!(if enabled { "ENABLED" } else { "DISABLED" });
        doc["ContributorInsightsMode"] = json!(mode);
        doc["LastUpdateDateTime"] = json!(pitr::time());
        db.execute("INSERT INTO dynamodb_contributor_insights(table_id,index_name,document) VALUES(?1,?2,?3) ON CONFLICT(table_id,index_name) DO UPDATE SET document=excluded.document",params![table.id,name,doc.to_string()])?;
    }
    Ok(public(
        &table,
        name,
        &doc,
        action == "DescribeContributorInsights",
    ))
}
fn list(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let filter = input
        .get("TableName")
        .map(|_| load(db, ctx, required(input, "TableName")?).map(|v| v.id))
        .transpose()?;
    let maximum = limit(input, "MaxResults", 100, 100)?;
    let scope = json!([ctx.account, ctx.region, filter]);
    let after = if let Some(token) = input.get("NextToken") {
        let value: Value = serde_json::from_slice(
            &URL_SAFE_NO_PAD
                .decode(token.as_str().ok_or_else(|| invalid("Invalid NextToken"))?)
                .map_err(|_| invalid("Invalid NextToken"))?,
        )
        .map_err(|_| invalid("Invalid NextToken"))?;
        if value["Scope"] != scope {
            return Err(invalid("NextToken belongs to another request"));
        }
        required(&value, "After")?.to_owned()
    } else {
        String::new()
    };
    let mut stmt=db.prepare("WITH resources AS (SELECT id,'' AS index_name FROM dynamodb_tables UNION ALL SELECT t.id,json_extract(j.value,'$.IndexName') FROM dynamodb_tables t,json_each(t.description,'$.GlobalSecondaryIndexes') j) SELECT t.id,t.description,t.tags,r.index_name,COALESCE(c.document,'{\"ContributorInsightsStatus\":\"DISABLED\",\"ContributorInsightsMode\":\"ACCESSED_AND_THROTTLED_KEYS\",\"Rules\":{}}'),t.name||':'||r.index_name AS cursor FROM resources r JOIN dynamodb_tables t ON t.id=r.id LEFT JOIN dynamodb_contributor_insights c ON c.table_id=r.id AND c.index_name=r.index_name WHERE t.account=?1 AND t.region=?2 AND (?3 IS NULL OR t.id=?3) AND t.name||':'||r.index_name>?4 ORDER BY cursor LIMIT ?5")?;
    let rows = stmt
        .query_map(
            params![ctx.account, ctx.region, filter, after, maximum + 1],
            |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, String>(4)?,
                    r.get::<_, String>(5)?,
                ))
            },
        )?
        .collect::<Result<Vec<_>, _>>()?;
    let mut summaries = Vec::new();
    for (id, description, tags, name, doc, _) in rows.iter().take(maximum as usize) {
        let table = Table {
            id: *id,
            description: serde_json::from_str(description)?,
            tags: serde_json::from_str(tags)?,
        };
        summaries.push(public(&table, name, &serde_json::from_str(doc)?, false));
    }
    let mut result = json!({"ContributorInsightsSummaries":summaries});
    if rows.len() > maximum as usize {
        result["NextToken"] = json!(
            URL_SAFE_NO_PAD
                .encode(json!({"Scope":scope,"After":rows[maximum as usize-1].5}).to_string())
        );
    }
    Ok(result)
}
pub(super) fn remove(db: &Connection, table: &Table) -> Result<(), Error> {
    #[cfg(feature = "cloudwatch")]
    {
        let mut q =
            db.prepare("SELECT document FROM dynamodb_contributor_insights WHERE table_id=?1")?;
        for raw in q.query_map([table.id], |r| r.get::<_, String>(0))? {
            let doc: Value = serde_json::from_str(&raw?)?;
            for rule in doc["Rules"].as_object().unwrap().values() {
                crate::cloudwatch::contributors::delete_provider(db, required(rule, "Id")?)?;
            }
        }
    }
    #[cfg(not(feature = "cloudwatch"))]
    let _ = (db, table);
    Ok(())
}

/// The caller passes actual capacity units from its ordinary response accounting.
/// Query has one partition-key observation even when it returns many items.
pub(super) fn read(
    db: &Connection,
    table: &Table,
    name: &str,
    item: &Value,
    units: f64,
) -> Result<(), Error> {
    #[cfg(feature = "cloudwatch")]
    {
        let raw:Option<String>=db.query_row("SELECT document FROM dynamodb_contributor_insights WHERE table_id=?1 AND index_name=?2 AND json_extract(document,'$.ContributorInsightsStatus')='ENABLED' AND json_extract(document,'$.ContributorInsightsMode')='ACCESSED_AND_THROTTLED_KEYS'",params![table.id,name],|r|r.get(0)).optional()?;
        if let Some(raw) = raw {
            let doc: Value = serde_json::from_str(&raw)?;
            emit_access(db, &doc, item, units)?;
        }
    }
    #[cfg(not(feature = "cloudwatch"))]
    let _ = (db, table, name, item, units);
    Ok(())
}
#[cfg(feature = "cloudwatch")]
fn emit(db: &Connection, rule: &Value, item: &Value, units: f64) -> Result<(), Error> {
    let mut keys = Vec::new();
    for label in rule["Keys"].as_array().unwrap() {
        let Some(value) = item[label.as_str().unwrap()]
            .as_object()
            .and_then(|v| v.values().next())
            .and_then(Value::as_str)
        else {
            return Ok(());
        };
        keys.push(value.to_owned());
    }
    crate::cloudwatch::contributors::observe_provider(db, required(rule, "Id")?, &keys, units)
}
#[cfg(feature = "cloudwatch")]
fn emit_access(db: &Connection, doc: &Value, item: &Value, units: f64) -> Result<(), Error> {
    for kind in ["PKC", "SKC"] {
        if let Some(rule) = doc["Rules"].get(kind) {
            emit(db, rule, item, units)?;
        }
    }
    Ok(())
}
pub(super) fn write(
    db: &Connection,
    table: &Table,
    old: Option<&Value>,
    new: Option<&Value>,
    units: f64,
) -> Result<(), Error> {
    super::replica_scaling::observe_write(db,table,old,new,units)?;
    #[cfg(feature = "cloudwatch")]
    {
        let mut q=db.prepare("SELECT index_name,document FROM dynamodb_contributor_insights WHERE table_id=?1 AND json_extract(document,'$.ContributorInsightsStatus')='ENABLED' AND json_extract(document,'$.ContributorInsightsMode')='ACCESSED_AND_THROTTLED_KEYS'")?;
        for row in q.query_map([table.id], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        })? {
            let (name, raw) = row?;
            let doc: Value = serde_json::from_str(&raw)?;
            if name.is_empty() {
                if let Some(item) = new.or(old) {
                    emit_access(db, &doc, item, units * 3.0)?;
                }
                continue;
            }
            let Some(index) = index(table, &name)? else {
                continue;
            };
            let mut before = old.and_then(|v| indexes::projected(table, index, v));
            let mut after = new.and_then(|v| indexes::projected(table, index, v));
            if before == after {
                continue;
            }
            let old_size = before.as_mut().map(values::item).transpose()?.unwrap_or(0);
            let new_size = after.as_mut().map(values::item).transpose()?.unwrap_or(0);
            let changed = before.as_ref().zip(after.as_ref()).is_some_and(|(a, b)| {
                indexes::cursor(table, index, a) != indexes::cursor(table, index, b)
            });
            if changed {
                emit_access(
                    db,
                    &doc,
                    before.as_ref().unwrap(),
                    (old_size as f64 / 1024.0).ceil().max(1.0) * 3.0,
                )?;
            }
            if let Some(item) = after.as_ref().or(before.as_ref()) {
                let size = if changed {
                    new_size
                } else {
                    old_size.max(new_size)
                };
                emit_access(db, &doc, item, (size as f64 / 1024.0).ceil().max(1.0) * 3.0)?;
            }
        }
    }
    #[cfg(not(feature = "cloudwatch"))]
    let _ = (db, table, old, new, units);
    Ok(())
}

pub(super) fn prune(db: &Connection, table: &Table) -> Result<(), Error> {
    let mut q=db.prepare("SELECT index_name,document FROM dynamodb_contributor_insights WHERE table_id=?1 AND index_name<>''")?;
    for row in q.query_map([table.id], |r| {
        Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
    })? {
        let (name, raw) = row?;
        if index(table, &name).is_ok() {
            continue;
        }
        #[cfg(feature = "cloudwatch")]
        {
            let doc: Value = serde_json::from_str(&raw)?;
            for rule in doc["Rules"].as_object().unwrap().values() {
                crate::cloudwatch::contributors::delete_provider(db, required(rule, "Id")?)?;
            }
        }
        #[cfg(not(feature = "cloudwatch"))]
        let _ = raw;
        db.execute(
            "DELETE FROM dynamodb_contributor_insights WHERE table_id=?1 AND index_name=?2",
            params![table.id, name],
        )?;
    }
    Ok(())
}

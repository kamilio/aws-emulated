//! Exact native vector search. Index metadata is durable; items are streamed from
//! the base table, so writes/backfill are immediately visible without ANN storage.
//! Selection retains at most TopK keys, then loads projected winners (16 MiB cap).
use super::*;
use std::cmp::Ordering;
use std::collections::{BTreeMap, BinaryHeap};

pub(super) fn declare(description: &mut Value, input: &Value) -> Result<(), Error> {
    if let Some(indexes) = input.get("VectorIndexes") {
        description["VectorIndexes"] = indexes.clone();
    }
    let Some(indexes) = description.get("VectorIndexes") else {
        return Ok(());
    };
    let indexes = indexes
        .as_array()
        .filter(|v| v.len() <= 5)
        .ok_or_else(|| invalid("VectorIndexes must contain at most five indexes"))?;
    if !indexes.is_empty() && description["BillingModeSummary"]["BillingMode"] != "PAY_PER_REQUEST"
    {
        return Err(invalid("Vector indexes require on-demand billing"));
    }
    let mut names = BTreeSet::new();
    let mut dimensions = BTreeMap::new();
    let mut result = Vec::new();
    for index in indexes {
        let name = required(index, "IndexName")?;
        if !(3..=255).contains(&name.len())
            || !name
                .bytes()
                .all(|v| v.is_ascii_alphanumeric() || b"_.-".contains(&v))
            || !names.insert(name)
        {
            return Err(invalid("Invalid or duplicate vector index name"));
        }
        for collection in ["GlobalSecondaryIndexes", "LocalSecondaryIndexes"] {
            if description[collection]
                .as_array()
                .into_iter()
                .flatten()
                .any(|i| i["IndexName"] == name)
            {
                return Err(invalid("Index names must be unique within the table"));
            }
        }
        let attribute = required(&index["VectorAttribute"], "AttributeName")?;
        if attribute.len() > 255 {
            return Err(invalid("Invalid vector attribute name"));
        }
        let count = index["Dimensions"]
            .as_u64()
            .filter(|v| (1..=4096).contains(v))
            .ok_or_else(|| invalid("Dimensions must be 1 to 4096"))?;
        if dimensions
            .insert(attribute, count)
            .is_some_and(|old| old != count)
        {
            return Err(invalid(
                "Indexes on the same vector attribute must have matching dimensions",
            ));
        }
        if !matches!(
            index["DistanceFunction"].as_str(),
            Some("COSINE" | "EUCLIDEAN" | "DOT_PRODUCT")
        ) {
            return Err(invalid("Invalid vector distance function"));
        }
        let mut schema_names = BTreeSet::new();
        let mut hash = 0;
        let mut filters = 0;
        if let Some(schema) = index.get("SearchSchema") {
            for field in schema
                .as_array()
                .filter(|v| !v.is_empty())
                .ok_or_else(|| invalid("SearchSchema must be a nonempty array"))?
            {
                let field_name = required(field, "AttributeName")?;
                if field_name == attribute || !schema_names.insert(field_name) {
                    return Err(invalid("Duplicate or conflicting search schema attribute"));
                }
                match field["SearchSchemaElementType"].as_str() {
                    Some("HASH") => hash += 1,
                    Some("INLINE_FILTER") => filters += 1,
                    _ => return Err(invalid("Invalid SearchSchemaElementType")),
                }
            }
        }
        if hash > 1 || filters > 18 {
            return Err(invalid(
                "Vector indexes allow one HASH and 18 INLINE_FILTER attributes",
            ));
        }
        let projection = &index["Projection"];
        match projection["ProjectionType"].as_str() {
            Some("ALL" | "KEYS_ONLY") => {
                if projection.get("NonKeyAttributes").is_some() {
                    return Err(invalid("NonKeyAttributes requires INCLUDE projection"));
                }
            }
            Some("INCLUDE") => {
                let mut seen = BTreeSet::new();
                for field in projection["NonKeyAttributes"]
                    .as_array()
                    .filter(|v| !v.is_empty() && v.len() <= 20)
                    .ok_or_else(|| invalid("INCLUDE requires 1 to 20 attributes"))?
                {
                    let field = field
                        .as_str()
                        .filter(|v| !v.is_empty() && v.len() <= 255)
                        .ok_or_else(|| invalid("Invalid projection attribute"))?;
                    if !seen.insert(field)
                        || field == attribute
                        || schema_names.contains(field)
                        || description["KeySchema"]
                            .as_array()
                            .unwrap()
                            .iter()
                            .any(|v| v["AttributeName"] == field)
                    {
                        return Err(invalid("Duplicate or key projection attribute"));
                    }
                }
            }
            _ => return Err(invalid("Invalid vector index projection")),
        }
        let mut index = index.clone();
        index["IndexStatus"] = json!("ACTIVE");
        index.as_object_mut().unwrap().remove("Backfilling");
        index["IndexArn"] = json!(format!(
            "{}/index/{name}",
            required(description, "TableArn")?
        ));
        result.push(index);
    }
    if result.len()
        + description["GlobalSecondaryIndexes"]
            .as_array()
            .map_or(0, Vec::len)
        > 20
    {
        return Err(invalid(
            "Vector and global secondary indexes exceed the combined quota",
        ));
    }
    description["VectorIndexes"] = json!(result);
    Ok(())
}
pub(super) fn update(table: &mut Table, input: &Value) -> Result<(), Error> {
    if let Some(changes) = input.get("VectorIndexUpdates") {
        let changes = changes.as_array().filter(|v| v.len() == 1).ok_or_else(|| {
            invalid("Only one vector index creation or deletion is allowed per request")
        })?;
        let change = changes[0]
            .as_object()
            .filter(|v| v.len() == 1)
            .ok_or_else(|| invalid("Specify one vector index operation"))?;
        let (operation, value) = change.iter().next().unwrap();
        let name = required(value, "IndexName")?;
        let mut indexes = table.description["VectorIndexes"]
            .as_array()
            .cloned()
            .unwrap_or_default();
        let position = indexes.iter().position(|v| v["IndexName"] == name);
        match operation.as_str() {
            "Create" => {
                if position.is_some() {
                    return Err(invalid("Vector index already exists"));
                }
                indexes.push(value.clone());
            }
            "Delete" => {
                indexes.remove(position.ok_or_else(|| invalid("Vector index does not exist"))?);
            }
            _ => return Err(invalid("Invalid vector index operation")),
        }
        table.description["VectorIndexes"] = json!(indexes);
    }
    declare(&mut table.description, &json!({}))
}
fn vector(value: &Value, count: usize, cosine: bool) -> Result<Vec<f64>, Error> {
    let values = value
        .as_array()
        .filter(|v| v.len() == count)
        .ok_or_else(|| invalid("Vector dimensions do not match the index"))?;
    let mut result = Vec::with_capacity(count);
    for v in values {
        let value = v["N"]
            .as_str()
            .filter(|_| v.as_object().is_some_and(|v| v.len() == 1))
            .and_then(|v| v.parse::<f32>().ok())
            .filter(|v| v.is_finite())
            .ok_or_else(|| invalid("Vector elements must be finite f32 numbers"))?;
        result.push(value as f64);
    }
    if cosine && result.iter().all(|v| *v == 0.0) {
        return Err(invalid("COSINE does not support zero vectors"));
    }
    Ok(result)
}
fn fields(index: &Value) -> impl Iterator<Item = &Value> {
    index["SearchSchema"].as_array().into_iter().flatten()
}
fn attribute_type<'a>(table: &'a Table, name: &str) -> Option<&'a str> {
    table.description["AttributeDefinitions"]
        .as_array()?
        .iter()
        .find(|v| v["AttributeName"] == name)?["AttributeType"]
        .as_str()
}
pub(super) fn validate_item(table: &Table, item: &Value) -> Result<(), Error> {
    for index in table.description["VectorIndexes"]
        .as_array()
        .into_iter()
        .flatten()
    {
        let attribute = required(&index["VectorAttribute"], "AttributeName")?;
        let Some(value) = item.get(attribute) else {
            continue;
        };
        vector(
            &value["L"],
            index["Dimensions"].as_u64().unwrap() as usize,
            index["DistanceFunction"] == "COSINE",
        )?;
        for field in fields(index) {
            let name = required(field, "AttributeName")?;
            if let Some(value) = item.get(name) {
                if !value.as_object().is_some_and(|v| {
                    v.len() == 1 && v.contains_key(attribute_type(table, name).unwrap_or(""))
                }) {
                    return Err(invalid("Search schema attribute type mismatch"));
                }
            }
        }
    }
    Ok(())
}
fn indexed(table: &Table, index: &Value, item: &Value) -> Option<Vec<f64>> {
    let values = vector(
        &item[index["VectorAttribute"]["AttributeName"].as_str()?]["L"],
        index["Dimensions"].as_u64()? as usize,
        index["DistanceFunction"] == "COSINE",
    )
    .ok()?;
    for field in fields(index) {
        let name = field["AttributeName"].as_str()?;
        if item.get(name).is_none() {
            if field["SearchSchemaElementType"] == "HASH" {
                return None;
            }
            continue;
        }
        if item[name].get(attribute_type(table, name)?).is_none() {
            return None;
        }
    }
    Some(values)
}
fn projected_names(table: &Table, index: &Value) -> Option<BTreeSet<String>> {
    if index["Projection"]["ProjectionType"] == "ALL" {
        return None;
    }
    let mut names = BTreeSet::new();
    for field in table.description["KeySchema"]
        .as_array()
        .into_iter()
        .flatten()
        .chain(fields(index))
    {
        names.insert(field["AttributeName"].as_str().unwrap().to_owned());
    }
    names.insert(
        index["VectorAttribute"]["AttributeName"]
            .as_str()
            .unwrap()
            .to_owned(),
    );
    for name in index["Projection"]["NonKeyAttributes"]
        .as_array()
        .into_iter()
        .flatten()
    {
        names.insert(name.as_str().unwrap().to_owned());
    }
    Some(names)
}
fn project(table: &Table, index: &Value, item: &Value, vector: &[f64]) -> Value {
    let mut item = if let Some(names) = projected_names(table, index) {
        Value::Object(
            names
                .into_iter()
                .filter_map(|name| item.get(&name).map(|v| (name.clone(), v.clone())))
                .collect(),
        )
    } else {
        item.clone()
    };
    item[index["VectorAttribute"]["AttributeName"].as_str().unwrap()] =
        json!({"L":vector.iter().map(|v|json!({"N":(*v as f32).to_string()})).collect::<Vec<_>>()});
    item
}
pub(super) fn describe(db: &Connection, table: &Table, value: &mut Value) -> Result<(), Error> {
    let Some(indexes) = value.get_mut("VectorIndexes").and_then(Value::as_array_mut) else {
        return Ok(());
    };
    for index in indexes {
        let mut count = 0;
        let mut size = 0;
        let mut stmt = db.prepare("SELECT item FROM dynamodb_items WHERE table_id=?1")?;
        for row in stmt.query_map([table.id], |r| r.get::<_, String>(0))? {
            let item: Value = serde_json::from_str(&row?)?;
            if let Some(vector) = indexed(table, index, &item) {
                count += 1;
                size += values::item(&mut project(table, index, &item, &vector))?;
            }
        }
        index["ItemCount"] = json!(count);
        index["IndexSizeBytes"] = json!(size);
    }
    Ok(())
}

#[derive(PartialEq)]
struct Candidate {
    rank: f64,
    key: String,
}
impl Eq for Candidate {}
impl Ord for Candidate {
    fn cmp(&self, other: &Self) -> Ordering {
        self.rank
            .total_cmp(&other.rank)
            .then(self.key.cmp(&other.key))
    }
}
impl PartialOrd for Candidate {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

pub(super) fn search(db: &Connection, table: &Table, input: &Value) -> Result<Value, Error> {
    let name = required(input, "IndexName")?;
    let index = table.description["VectorIndexes"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|i| i["IndexName"] == name)
        .ok_or_else(|| invalid("Vector index does not exist"))?;
    let query = vector(
        &input["SearchVector"],
        index["Dimensions"].as_u64().unwrap() as usize,
        index["DistanceFunction"] == "COSINE",
    )?;
    let top = input["TopK"]
        .as_u64()
        .filter(|v| (1..=100).contains(v))
        .ok_or_else(|| invalid("TopK must be 1 to 100"))? as usize;
    let capacity = input["ReturnConsumedCapacity"].as_str().unwrap_or("NONE");
    if !matches!(capacity, "NONE" | "TOTAL" | "INDEXES") {
        return Err(invalid("Invalid ReturnConsumedCapacity"));
    }
    expressions::validate_bindings(
        input,
        &["ProjectionExpression", "SearchConditionExpression"],
    )?;
    let condition = expressions::parse(input, "SearchConditionExpression")?;
    let mut hash = BTreeSet::new();
    if let Some(condition) = &condition {
        validate_condition(table, index, condition, false, &mut hash)?;
    }
    for field in fields(index) {
        if field["SearchSchemaElementType"] == "HASH"
            && !hash.contains(field["AttributeName"].as_str().unwrap())
        {
            return Err(invalid(
                "SearchConditionExpression requires equality on the HASH attribute",
            ));
        }
    }
    if let Some(selected) = projection_attributes(input)? {
        if let Some(allowed) = projected_names(table, index) {
            if !selected.is_subset(&allowed) {
                return Err(invalid(
                    "ProjectionExpression requests attributes not projected into the vector index",
                ));
            }
        }
    }
    let mut heap = BinaryHeap::new();
    let mut bytes = 0usize;
    let mut stmt = db.prepare("SELECT key,item FROM dynamodb_items WHERE table_id=?1")?;
    let mut rows = stmt.query([table.id])?;
    while let Some(row) = rows.next()? {
        let item: Value = serde_json::from_str(&row.get::<_, String>(1)?)?;
        let Some(values) = indexed(table, index, &item) else {
            continue;
        };
        if capacity != "NONE" {
            bytes += values::item(&mut project(table, index, &item, &values))?;
        }
        if condition.as_ref().is_some_and(|c| !c.evaluate(&item)) {
            continue;
        }
        let dot: f64 = query.iter().zip(&values).map(|(a, b)| a * b).sum();
        let rank = match index["DistanceFunction"].as_str().unwrap() {
            "DOT_PRODUCT" => -dot,
            "COSINE" => (1.0
                - dot
                    / (query.iter().map(|v| v * v).sum::<f64>()
                        * values.iter().map(|v| v * v).sum::<f64>())
                    .sqrt())
            .clamp(0.0, 2.0),
            _ => query
                .iter()
                .zip(&values)
                .map(|(a, b)| (a - b) * (a - b))
                .sum::<f64>()
                .sqrt(),
        };
        let candidate = Candidate {
            rank,
            key: row.get(0)?,
        };
        if heap.len() < top {
            heap.push(candidate);
        } else if heap.peek().is_some_and(|worst| candidate < *worst) {
            heap.pop();
            heap.push(candidate);
        }
    }
    let mut results = Vec::new();
    let mut response_bytes = 64;
    for candidate in heap.into_sorted_vec() {
        let item = stored(db, table, &candidate.key)?.expect("item in same transaction");
        let values = indexed(table, index, &item).expect("validated vector");
        let mut item = project(table, index, &item, &values);
        if input.get("ProjectionExpression").is_none() {
            item.as_object_mut()
                .unwrap()
                .remove(index["VectorAttribute"]["AttributeName"].as_str().unwrap());
        }
        let result = json!({"Item":projection(input,item)?,"Score":if index["DistanceFunction"]=="DOT_PRODUCT"{-candidate.rank}else{candidate.rank}});
        response_bytes += result.to_string().len() + 1;
        if response_bytes > 16 * 1024 * 1024 {
            return Err(invalid(
                "SearchVectors response exceeds 16 MiB; reduce TopK or projection",
            ));
        }
        results.push(result);
    }
    let mut result = json!({"SearchResults":results});
    if capacity != "NONE" {
        result["ConsumedCapacity"] = json!({"VectorSearchRequestBytes":bytes as f64});
    }
    Ok(result)
}
fn validate_condition(
    table: &Table,
    index: &Value,
    condition: &expressions::Condition,
    nested: bool,
    hash: &mut BTreeSet<String>,
) -> Result<(), Error> {
    use expressions::{Condition as C, Operand as O, Part};
    let path = |operand: &O| -> Result<String, Error> {
        let O::Path(path) = operand else {
            return Err(invalid("Search conditions require a top-level attribute"));
        };
        let [Part::Name(name)] = path.as_slice() else {
            return Err(invalid("Search conditions require top-level attributes"));
        };
        if !fields(index).any(|v| v["AttributeName"] == name.as_str()) {
            return Err(invalid("Search condition attribute is not in SearchSchema"));
        }
        Ok(name.clone())
    };
    let literal = |name: &str, operand: &O, numeric: bool| -> Result<(), Error> {
        let O::Literal(value) = operand else {
            return Err(invalid(
                "Search operands must be expression attribute values",
            ));
        };
        if value
            .get(attribute_type(table, name).unwrap_or(""))
            .is_none()
            || numeric && value.get("N").is_none()
        {
            return Err(invalid("Search condition operand type mismatch"));
        }
        Ok(())
    };
    match condition {
        C::And(a, b) => {
            validate_condition(table, index, a, nested, hash)?;
            validate_condition(table, index, b, nested, hash)?;
            return Ok(());
        }
        C::Or(a, b) => {
            validate_condition(table, index, a, true, hash)?;
            validate_condition(table, index, b, true, hash)?;
            return Ok(());
        }
        C::Not(a) => {
            validate_condition(table, index, a, true, hash)?;
            return Ok(());
        }
        _ => (),
    }
    let (name, equal) = match condition {
        C::Compare(a, op, b) => {
            let name = path(a)?;
            literal(&name, b, !matches!(op.as_str(), "=" | "<>"))?;
            (name, op == "=")
        }
        C::Between(a, b, c) => {
            let name = path(a)?;
            literal(&name, b, true)?;
            literal(&name, c, true)?;
            if let (O::Literal(low), O::Literal(high)) = (b, c) {
                if expressions::compare(low, high) == Some(Ordering::Greater) {
                    return Err(invalid("BETWEEN lower bound must not exceed upper bound"));
                }
            }
            (name, false)
        }
        C::In(a, values) => {
            let name = path(a)?;
            if values.len() > 100 {
                return Err(invalid("IN supports at most 100 values"));
            }
            for value in values {
                literal(&name, value, false)?;
            }
            (name, false)
        }
        C::Function(function, args)
            if matches!(
                function.as_str(),
                "attribute_exists" | "attribute_not_exists"
            ) && args.len() == 1 =>
        {
            (path(&args[0])?, false)
        }
        _ => return Err(invalid("Unsupported vector search condition")),
    };
    if fields(index).any(|v| v["AttributeName"] == name && v["SearchSchemaElementType"] == "HASH") {
        if nested || !equal || !hash.insert(name) {
            return Err(invalid("HASH requires exactly one equality outside OR/NOT"));
        }
    }
    Ok(())
}

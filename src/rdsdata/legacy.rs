//! Deprecated ExecuteSql shares native sessions and decoders with modern Data API.
use super::*;

pub(super) fn request(input: &Value) -> Result<Value, Error> {
    if !input.is_object() {
        return Err(invalid("Expected a JSON object"));
    }
    let mut result = json!({"resourceArn":required(input,"dbClusterOrInstanceArn")?,"secretArn":required(input,"awsSecretStoreArn")?,"sql":required(input,"sqlStatements")?,"includeResultMetadata":true});
    for name in ["database", "schema"] {
        if let Some(value) = input.get(name) {
            result[name] = value.clone();
        }
    }
    if let Some(schema) = result.get("schema") {
        if schema
            .as_str()
            .is_none_or(|v| v.is_empty() || v.chars().count() > 64)
        {
            return Err(invalid("schema must contain 1 to 64 characters"));
        }
    }
    Ok(result)
}
pub(super) async fn postgres(
    client: &tokio_postgres::Client,
    input: &Value,
) -> Result<Value, Error> {
    let statements = parameters::statements(required(input, "sql")?)?;
    if statements.is_empty() {
        return Err(invalid("SQL is empty"));
    }
    if let Some(schema) = input["schema"].as_str() {
        let path = format!("\"{}\"", schema.replace('"', "\"\""));
        client
            .execute("SELECT set_config('search_path',$1,false)", &[&path])
            .await
            .map_err(database_error)?;
    }
    let mut results = Vec::new();
    let mut size = 0;
    for sql in statements {
        push(
            &mut results,
            &mut size,
            postgres_statement(client, &sql, &[], input).await?,
        )?;
    }
    Ok(json!({"sqlStatementResults":results}))
}
fn field(value: Value, metadata: &Value) -> Result<Value, Error> {
    let Some(fields) = value.as_object() else {
        return Err(Error::internal("Expected a result field"));
    };
    if let Some(value) = fields.get("longValue") {
        return Ok(
            json!({if matches!(metadata["type"].as_i64(),Some(4|5|-6))&&value.as_i64().is_some_and(|v|i32::try_from(v).is_ok()){"intValue"}else{"bigIntValue"}:value}),
        );
    }
    if let Some(value) = fields.get("booleanValue") {
        return Ok(json!({"bitValue":value}));
    }
    if let Some(value) = fields.get("doubleValue") {
        return Ok(json!({if metadata["type"]==7{"realValue"}else{"doubleValue"}:value}));
    }
    if let Some(array) = fields.get("arrayValue") {
        let mut values = Vec::new();
        let nested = json!({"type":metadata["arrayBaseColumnType"]});
        for (kind, items) in array
            .as_object()
            .ok_or_else(|| Error::internal("Expected result array"))?
        {
            let name = match kind.as_str() {
                "longValues" => "longValue",
                "doubleValues" => "doubleValue",
                "booleanValues" => "booleanValue",
                "stringValues" => "stringValue",
                "arrayValues" => "arrayValue",
                _ => {
                    return Err(Error::new(
                        "UnsupportedResultException",
                        "Unsupported legacy result array",
                    ));
                }
            };
            for item in items
                .as_array()
                .ok_or_else(|| Error::internal("Expected result array values"))?
            {
                values.push(field(json!({name:item}), &nested)?);
            }
        }
        return Ok(json!({"arrayValues":values}));
    }
    Ok(value)
}
pub(super) fn push(
    results: &mut Vec<Value>,
    size: &mut usize,
    mut result: Value,
) -> Result<(), Error> {
    let mut legacy =
        json!({"numberOfRecordsUpdated":result["numberOfRecordsUpdated"].as_u64().unwrap_or(0)});
    if let Some(rows) = result.as_object_mut().unwrap().remove("records") {
        let columns = result
            .as_object_mut()
            .unwrap()
            .remove("columnMetadata")
            .unwrap_or_else(|| json!([]));
        let records = rows
            .as_array()
            .unwrap()
            .iter()
            .map(|row| {
                let values = row
                    .as_array()
                    .unwrap()
                    .iter()
                    .enumerate()
                    .map(|(i, v)| field(v.clone(), &columns[i]))
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(json!({"values":values}))
            })
            .collect::<Result<Vec<Value>, Error>>()?;
        legacy["resultFrame"] = json!({"resultSetMetadata":{"columnCount":columns.as_array().unwrap().len(),"columnMetadata":columns},"records":records});
    }
    *size += serde_json::to_vec(&legacy)?.len() + 1;
    if *size + 32 > 1024 * 1024 {
        return Err(Error::new(
            "UnsupportedResultException",
            "Database response exceeded size limit",
        ));
    }
    results.push(legacy);
    Ok(())
}

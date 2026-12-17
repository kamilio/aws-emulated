use super::*;
use mysql_async::{
    Column, Conn, Opts, OptsBuilder, SslOpts, Value as SqlValue,
    consts::{ColumnFlags, ColumnType},
    prelude::Queryable,
};

pub(super) struct Connection {
    pub client: Option<Conn>,
    options: Opts,
    pub aborted: bool,
}
fn database_error(error: mysql_async::Error) -> Error {
    match error {
        mysql_async::Error::Server(error) => {
            let message = format!("{}; SQLSTATE: {}", error.message, error.state);
            if error.state.starts_with("08") || matches!(error.code, 1040 | 1053) {
                return unavailable(message);
            }
            Error::new(if matches!(error.code, 1205 | 1317 | 3024) { "StatementTimeoutException" } else { "DatabaseErrorException" }, message)
        }
        _ => unavailable("The native MySQL connection failed"),
    }
}
fn unsupported(message: &str) -> Error {
    Error::new("UnsupportedResultException", message)
}
impl Connection {
    pub async fn open(target: Value, credentials: &Value, database: &str) -> Result<Self, Error> {
        let port = target["Port"]
            .as_u64()
            .and_then(|v| u16::try_from(v).ok())
            .filter(|v| *v != 0)
            .ok_or_else(|| invalid("Invalid MySQL port"))?;
        let ssl = SslOpts::default()
            .with_root_certs(vec![
                required(&target, "CertificateAuthority")?
                    .as_bytes()
                    .to_vec()
                    .into(),
            ])
            .with_disable_built_in_roots(true)
            .with_danger_tls_hostname_override(Some(required(&target, "ServerName")?.to_owned()));
        let options: Opts = OptsBuilder::default()
            .ip_or_hostname(required(&target, "Address")?)
            .tcp_port(port)
            .prefer_socket(false)
            .ssl_opts(ssl)
            .user(Some(required(credentials, "username")?))
            .pass(Some(required(credentials, "password")?))
            .db_name(Some(database))
            .init(vec![
                "SET SESSION time_zone='+00:00'",
                "SET SESSION wait_timeout=180",
                "SET SESSION max_execution_time=45000",
                "SET NAMES utf8mb4",
            ])
            .into();
        let client = tokio::time::timeout(Duration::from_secs(5), Conn::new(options.clone()))
            .await
            .map_err(|_| unavailable("Timed out connecting to MySQL"))?
            .map_err(database_error)?;
        Ok(Self {
            client: Some(client),
            options,
            aborted: false,
        })
    }
    pub async fn command(&mut self, sql: &str) -> Result<(), Error> {
        self.client
            .as_mut()
            .ok_or_else(missing)?
            .query_drop(sql)
            .await
            .map_err(database_error)
    }
    pub fn refresh_credentials(&mut self, credentials: &Value) {
        // Cancellation needs a second login even when the SQL session predates rotation.
        if self.options.user() == credentials["username"].as_str() {
            self.options = OptsBuilder::from_opts(self.options.clone())
                .pass(credentials["password"].as_str())
                .into();
        }
    }
    pub async fn cancel(&mut self) {
        // A cancelled protocol read cannot safely be resumed. Kill the native session
        // through a separate verified connection so pending writes roll back as well.
        if let Some(client) = self.client.take() {
            let _ = tokio::time::timeout(Duration::from_secs(5), async {
                let mut control = Conn::new(self.options.clone()).await?;
                control
                    .query_drop(format!("KILL CONNECTION {}", client.id()))
                    .await?;
                control.disconnect().await
            })
            .await;
            let _ = tokio::time::timeout(Duration::from_secs(1), client.disconnect()).await;
        }
    }
    pub async fn statement(&mut self, action: &str, input: &Value) -> Result<Value, Error> {
        let aborted = &mut self.aborted;
        let mut database_error = |error| {
            // InnoDB rolls back the entire transaction on a deadlock. Keeping its
            // API ID alive would let the next write silently run in autocommit mode.
            *aborted |= matches!(&error, mysql_async::Error::Server(error) if error.code == 1213);
            database_error(error)
        };
        let client = self.client.as_mut().ok_or_else(missing)?;
        client
            .query_drop(if continued(action, input) {
                "SET SESSION max_execution_time=0"
            } else {
                "SET SESSION max_execution_time=45000"
            })
            .await
            .map_err(&mut database_error)?;
        if action == "ExecuteSql" {
            if let Some(schema) = input["schema"].as_str() {
                client
                    .query_drop(format!("USE `{}`", schema.replace('`', "``")))
                    .await
                    .map_err(&mut database_error)?;
            }
            let mut result = client
                .query_iter(required(input, "sql")?)
                .await
                .map_err(&mut database_error)?;
            let mut results = Vec::new();
            let mut size = 0;
            while let Some(columns) = result.columns() {
                let updated = result.affected_rows();
                let mut rows = output::Records::new(
                    output::Options::default(),
                    columns.iter().map(|c| c.name_str().into_owned()),
                )?;
                while let Some(row) = result.next().await.map_err(&mut database_error)? {
                    rows.push(record(row, &columns, output::Options::default())?)?;
                }
                let response = if columns.is_empty() {
                    json!({"numberOfRecordsUpdated":updated})
                } else {
                    let mut response = rows.finish();
                    response["columnMetadata"] =
                        json!(columns.iter().map(metadata).collect::<Vec<_>>());
                    response
                };
                legacy::push(&mut results, &mut size, response)?;
            }
            result.drop_result().await.map_err(&mut database_error)?;
            return Ok(json!({"sqlStatementResults":results}));
        }
        let mode: Option<String> = client
            .query_first("SELECT @@SESSION.sql_mode")
            .await
            .map_err(&mut database_error)?;
        let sql = required(input, "sql")?;
        if action == "BatchExecuteStatement" {
            let empty = Vec::new();
            let sets = if input["parameterSets"].is_null() {
                &empty
            } else {
                input["parameterSets"]
                    .as_array()
                    .ok_or_else(|| invalid("parameterSets must be an array"))?
            };
            let mut prepared = Vec::with_capacity(sets.len());
            for set in sets {
                let (sql, values, modifying, _) =
                    parameters::scan(sql, set, Some(mode.as_deref().unwrap_or_default()))?;
                let values = values
                    .into_iter()
                    .map(parameter)
                    .collect::<Result<Vec<_>, _>>()?;
                let statement = client.prep(sql).await.map_err(&mut database_error)?;
                if !modifying || !statement.columns().is_empty() {
                    return Err(invalid(
                        "BatchExecuteStatement requires DML without returned rows",
                    ));
                }
                prepared.push((statement, values));
            }
            let local = input["transactionId"].as_str().is_none_or(str::is_empty);
            if !prepared.is_empty() && local {
                client.query_drop("BEGIN").await.map_err(&mut database_error)?;
            }
            let mut results = Vec::with_capacity(prepared.len());
            for (statement, values) in prepared {
                if let Err(error) = client.exec_drop(statement, values).await {
                    if local {
                        let _ = client.query_drop("ROLLBACK").await;
                    }
                    return Err(database_error(error));
                }
                results.push(json!({"generatedFields":generated(client.last_insert_id())?}));
            }
            if !results.is_empty() && local {
                client.query_drop("COMMIT").await.map_err(&mut database_error)?;
            }
            return Ok(json!({"updateResults":results}));
        }
        let options = output::Options::read(input)?;
        let (sql, values, _, control) = parameters::scan(
            sql,
            &input["parameters"],
            Some(mode.as_deref().unwrap_or_default()),
        )?;
        let values = values
            .into_iter()
            .map(parameter)
            .collect::<Result<Vec<_>, _>>()?;
        if control && values.is_empty() {
            client.query_drop(sql).await.map_err(&mut database_error)?;
            return Ok(json!({"numberOfRecordsUpdated":0,"generatedFields":[]}));
        }
        let mut result = client
            .exec_iter(sql, values)
            .await
            .map_err(&mut database_error)?;
        let columns = result.columns().unwrap_or_default();
        let mut rows =
            output::Records::new(options, columns.iter().map(|c| c.name_str().into_owned()))?;
        while let Some(row) = result.next().await.map_err(&mut database_error)? {
            rows.push(record(row, &columns, options)?)?;
        }
        let mut response = if columns.is_empty() {
            json!({"numberOfRecordsUpdated":result.affected_rows(), "generatedFields":generated(result.last_insert_id())?})
        } else {
            rows.finish()
        };
        result.drop_result().await.map_err(&mut database_error)?;
        if !options.json && !columns.is_empty() && input["includeResultMetadata"] == true {
            response["columnMetadata"] = json!(columns.iter().map(metadata).collect::<Vec<_>>());
        }
        Ok(response)
    }
}
fn generated(id: Option<u64>) -> Result<Value, Error> {
    Ok(match id {
        Some(id) => {
            json!([{"longValue":i64::try_from(id).map_err(|_| unsupported("Generated ID exceeds signed 64-bit range"))?}])
        }
        None => json!([]),
    })
}
pub(super) fn placeholder(parameter: &Value) -> Result<String, Error> {
    let hint = parameter["typeHint"].as_str().unwrap_or_default();
    Ok(match hint {
        "" if parameter["value"].get("blobValue").is_some() => "CAST(? AS BINARY)".into(),
        "" => "?".into(),
        "DATE" => "CAST(? AS DATE)".into(),
        "TIME" => "CAST(? AS TIME(6))".into(),
        "TIMESTAMP" => "CAST(? AS DATETIME(6))".into(),
        "JSON" => "CAST(? AS JSON)".into(),
        "DECIMAL" => {
            let text = parameter["value"]["stringValue"]
                .as_str()
                .unwrap_or("0")
                .trim()
                .trim_start_matches(['-', '+']);
            let parts = text.split('.').collect::<Vec<_>>();
            if parts.len() > 2
                || !parts.iter().all(|s| s.bytes().all(|c| c.is_ascii_digit()))
                || text == "."
                || text.is_empty()
            {
                return Err(invalid("Invalid DECIMAL parameter"));
            }
            let scale = parts.get(1).map_or(0, |s| s.len());
            let precision = parts[0].trim_start_matches('0').len() + scale;
            if precision > 65 || scale > 30 {
                return Err(invalid("DECIMAL parameter exceeds MySQL precision"));
            }
            format!("CAST(? AS DECIMAL({},{}))", precision.max(1), scale)
        }
        _ => return Err(invalid("Unsupported MySQL parameter typeHint")),
    })
}
fn parameter(parameter: &Value) -> Result<SqlValue, Error> {
    let fields = parameter["value"]
        .as_object()
        .ok_or_else(|| invalid("A SQL parameter needs a value"))?;
    if fields.len() != 1 {
        return Err(invalid("SQL parameter values must have exactly one field"));
    }
    Ok(if fields.get("isNull") == Some(&json!(true)) {
        SqlValue::NULL
    } else if let Some(v) = fields.get("longValue").and_then(Value::as_i64) {
        SqlValue::Int(v)
    } else if let Some(v) = fields.get("booleanValue").and_then(Value::as_bool) {
        SqlValue::Int(i64::from(v))
    } else if let Some(v) = fields
        .get("doubleValue")
        .and_then(Value::as_f64)
        .filter(|v| v.is_finite())
    {
        SqlValue::Double(v)
    } else if let Some(v) = fields.get("blobValue").and_then(Value::as_str) {
        SqlValue::Bytes(
            STANDARD
                .decode(v)
                .map_err(|_| invalid("Invalid base64 SQL parameter"))?,
        )
    } else if let Some(v) = fields.get("stringValue").and_then(Value::as_str) {
        if parameter["typeHint"] == "JSON" {
            serde_json::from_str::<Value>(v).map_err(|_| invalid("Invalid JSON SQL parameter"))?;
        }
        SqlValue::Bytes(v.as_bytes().to_vec())
    } else {
        return Err(invalid(
            "Unsupported SQL parameter value; array parameters are not supported",
        ));
    })
}
fn record(
    row: mysql_async::Row,
    columns: &[Column],
    options: output::Options,
) -> Result<Value, Error> {
    use ColumnType::*;
    let mut fields = Vec::with_capacity(columns.len());
    let mut length = 0;
    for (value, column) in row.unwrap().into_iter().zip(columns) {
        let field = match value {
            SqlValue::NULL => json!({"isNull":true}),
            SqlValue::Int(v)
                if column.column_type() == MYSQL_TYPE_TINY && column.column_length() == 1 =>
            {
                json!({"booleanValue":v != 0})
            }
            SqlValue::Int(v) => options.long(v),
            SqlValue::UInt(v) if options.long_string => json!({"stringValue":v.to_string()}),
            SqlValue::UInt(v) => {
                json!({"longValue":i64::try_from(v).map_err(|_| unsupported("Unsigned integer exceeds signed 64-bit range"))?})
            }
            SqlValue::Float(v) => {
                if !v.is_finite() {
                    return Err(unsupported("Non-finite result"));
                }
                json!({"doubleValue":v})
            }
            SqlValue::Double(v) => {
                if !v.is_finite() {
                    return Err(unsupported("Non-finite result"));
                }
                json!({"doubleValue":v})
            }
            SqlValue::Bytes(v)
                if matches!(
                    column.column_type(),
                    MYSQL_TYPE_TINY
                        | MYSQL_TYPE_SHORT
                        | MYSQL_TYPE_LONG
                        | MYSQL_TYPE_LONGLONG
                        | MYSQL_TYPE_INT24
                        | MYSQL_TYPE_YEAR
                ) =>
            {
                let text = std::str::from_utf8(&v)
                    .map_err(|_| unsupported("Invalid native numeric result"))?;
                if column.column_type() == MYSQL_TYPE_TINY && column.column_length() == 1 {
                    json!({"booleanValue":text!="0"})
                } else {
                    options.long(
                        text.parse::<i64>()
                            .map_err(|_| unsupported("Integer exceeds signed 64-bit range"))?,
                    )
                }
            }
            SqlValue::Bytes(v)
                if matches!(column.column_type(), MYSQL_TYPE_FLOAT | MYSQL_TYPE_DOUBLE) =>
            {
                let value = std::str::from_utf8(&v)
                    .ok()
                    .and_then(|s| s.parse::<f64>().ok())
                    .filter(|v| v.is_finite())
                    .ok_or_else(|| unsupported("Invalid native floating-point result"))?;
                json!({"doubleValue":value})
            }
            SqlValue::Bytes(v)
                if column.column_type() == MYSQL_TYPE_BIT && column.column_length() == 1 =>
            {
                json!({"booleanValue":v.iter().any(|b| *b != 0)})
            }
            SqlValue::Bytes(v)
                if column.column_type() == MYSQL_TYPE_BIT
                    || (column.character_set() == 63
                        && matches!(
                            column.column_type(),
                            MYSQL_TYPE_STRING
                                | MYSQL_TYPE_VAR_STRING
                                | MYSQL_TYPE_VARCHAR
                                | MYSQL_TYPE_BLOB
                                | MYSQL_TYPE_TINY_BLOB
                                | MYSQL_TYPE_MEDIUM_BLOB
                                | MYSQL_TYPE_LONG_BLOB
                                | MYSQL_TYPE_GEOMETRY
                        )) =>
            {
                length += v.len();
                fields.push(json!({"blobValue":STANDARD.encode(v)}));
                if length > 65536 {
                    return Err(unsupported("Packet for query is too large"));
                }
                continue;
            }
            SqlValue::Bytes(v)
                if matches!(
                    column.column_type(),
                    MYSQL_TYPE_DECIMAL | MYSQL_TYPE_NEWDECIMAL
                ) =>
            {
                options.decimal(
                    String::from_utf8(v).map_err(|_| unsupported("Result is not valid UTF-8"))?,
                    u16::from(column.decimals()),
                )?
            }
            SqlValue::Bytes(v) => {
                json!({"stringValue":String::from_utf8(v).map_err(|_| unsupported("Result is not valid UTF-8"))?})
            }
            SqlValue::Date(y, m, d, h, min, s, micros) => {
                let date = format!("{y:04}-{m:02}-{d:02}");
                json!({"stringValue":if column.column_type() == MYSQL_TYPE_DATE { date } else { format!("{date} {h:02}:{min:02}:{s:02}{}", fraction(micros)) }})
            }
            SqlValue::Time(negative, days, hours, minutes, seconds, micros) => {
                json!({"stringValue":format!("{}{:02}:{minutes:02}:{seconds:02}{}", if negative {"-"} else {""}, days * 24 + u32::from(hours), fraction(micros))})
            }
        };
        length += field["stringValue"].as_str().map_or_else(
            || {
                field
                    .as_object()
                    .unwrap()
                    .values()
                    .next()
                    .unwrap()
                    .to_string()
                    .len()
            },
            str::len,
        );
        if length > 65536 {
            return Err(unsupported("Packet for query is too large"));
        }
        fields.push(field);
    }
    Ok(json!(fields))
}
fn fraction(micros: u32) -> String {
    if micros == 0 {
        String::new()
    } else {
        format!(".{micros:06}").trim_end_matches('0').to_owned()
    }
}
fn metadata(column: &Column) -> Value {
    use ColumnType::*;
    let signed = !column.flags().contains(ColumnFlags::UNSIGNED_FLAG)
        && matches!(
            column.column_type(),
            MYSQL_TYPE_TINY
                | MYSQL_TYPE_SHORT
                | MYSQL_TYPE_LONG
                | MYSQL_TYPE_INT24
                | MYSQL_TYPE_LONGLONG
                | MYSQL_TYPE_FLOAT
                | MYSQL_TYPE_DOUBLE
                | MYSQL_TYPE_DECIMAL
                | MYSQL_TYPE_NEWDECIMAL
        );
    let boolean = column.column_type() == MYSQL_TYPE_TINY && column.column_length() == 1;
    let binary = column.character_set() == 63;
    let (kind, name) = match column.column_type() {
        MYSQL_TYPE_TINY if boolean => (-7, "BIT"),
        MYSQL_TYPE_TINY => (-6, "TINYINT"),
        MYSQL_TYPE_SHORT => (5, "SMALLINT"),
        MYSQL_TYPE_LONG => (4, "INT"),
        MYSQL_TYPE_INT24 => (4, "MEDIUMINT"),
        MYSQL_TYPE_LONGLONG => (-5, "BIGINT"),
        MYSQL_TYPE_FLOAT => (7, "FLOAT"),
        MYSQL_TYPE_DOUBLE => (8, "DOUBLE"),
        MYSQL_TYPE_DECIMAL | MYSQL_TYPE_NEWDECIMAL => (3, "DECIMAL"),
        MYSQL_TYPE_DATE => (91, "DATE"),
        MYSQL_TYPE_DATETIME => (93, "DATETIME"),
        MYSQL_TYPE_TIMESTAMP => (93, "TIMESTAMP"),
        MYSQL_TYPE_TIME => (92, "TIME"),
        MYSQL_TYPE_YEAR => (91, "YEAR"),
        MYSQL_TYPE_BIT => (-7, "BIT"),
        MYSQL_TYPE_JSON => (-1, "JSON"),
        MYSQL_TYPE_NULL => (0, "NULL"),
        MYSQL_TYPE_STRING if binary => (-2, "BINARY"),
        MYSQL_TYPE_STRING => (1, "CHAR"),
        MYSQL_TYPE_BLOB | MYSQL_TYPE_TINY_BLOB | MYSQL_TYPE_MEDIUM_BLOB | MYSQL_TYPE_LONG_BLOB
            if binary =>
        {
            (-4, "BLOB")
        }
        MYSQL_TYPE_BLOB | MYSQL_TYPE_TINY_BLOB | MYSQL_TYPE_MEDIUM_BLOB | MYSQL_TYPE_LONG_BLOB => {
            (-1, "TEXT")
        }
        _ if binary => (-3, "VARBINARY"),
        _ => (12, "VARCHAR"),
    };
    let precision = if matches!(
        column.column_type(),
        MYSQL_TYPE_DECIMAL | MYSQL_TYPE_NEWDECIMAL
    ) {
        column
            .column_length()
            .saturating_sub(u32::from(signed) + u32::from(column.decimals() > 0))
    } else {
        match column.column_type() {
            MYSQL_TYPE_TINY if boolean => 1,
            MYSQL_TYPE_TINY => 3,
            MYSQL_TYPE_SHORT => 5,
            MYSQL_TYPE_INT24 => {
                if signed {
                    7
                } else {
                    8
                }
            }
            MYSQL_TYPE_LONG => 10,
            MYSQL_TYPE_LONGLONG => {
                if signed {
                    19
                } else {
                    20
                }
            }
            _ => column.column_length(),
        }
    };
    json!({"name":if column.org_name_ref().is_empty() { column.name_str() } else { column.org_name_str() }, "label":column.name_str(), "tableName":column.org_table_str(), "schemaName":column.schema_str(),
        "type":kind, "typeName":name, "isAutoIncrement":column.flags().contains(ColumnFlags::AUTO_INCREMENT_FLAG), "isSigned":signed,
        "isCaseSensitive":binary, "nullable":if column.flags().contains(ColumnFlags::NOT_NULL_FLAG) {0} else {1}, "precision":precision,"scale":if column.decimals() <= 30 { column.decimals() } else { 0 }})
}

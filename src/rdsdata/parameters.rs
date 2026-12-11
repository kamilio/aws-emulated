use super::*;
use bytes::BytesMut;
use std::collections::BTreeMap;
use tokio_postgres::types::{Format, IsNull, ToSql, Type, to_sql_checked};

#[derive(Debug)]
pub(super) struct Parameter {
    pub kind: Type,
    value: Option<String>,
}
impl ToSql for Parameter {
    fn to_sql(
        &self,
        _: &Type,
        out: &mut BytesMut,
    ) -> Result<IsNull, Box<dyn std::error::Error + Sync + Send>> {
        if let Some(value) = &self.value {
            out.extend_from_slice(value.as_bytes());
            Ok(IsNull::No)
        } else {
            Ok(IsNull::Yes)
        }
    }
    fn accepts(_: &Type) -> bool {
        true
    }
    fn encode_format(&self, _: &Type) -> Format {
        Format::Text
    }
    to_sql_checked!();
}
fn value(parameter: &Value) -> Result<Parameter, Error> {
    let fields = parameter["value"]
        .as_object()
        .ok_or_else(|| invalid("A SQL parameter needs a value"))?;
    if fields.len() != 1 {
        return Err(invalid("SQL parameter values must have exactly one field"));
    }
    let (kind, value) = if fields.get("isNull") == Some(&json!(true)) {
        (Type::UNKNOWN, None)
    } else if let Some(v) = fields.get("longValue").and_then(Value::as_i64) {
        (Type::INT8, Some(v.to_string()))
    } else if let Some(v) = fields.get("booleanValue").and_then(Value::as_bool) {
        (Type::BOOL, Some(v.to_string()))
    } else if let Some(v) = fields
        .get("doubleValue")
        .and_then(Value::as_f64)
        .filter(|v| v.is_finite())
    {
        (Type::FLOAT8, Some(v.to_string()))
    } else if let Some(v) = fields.get("blobValue").and_then(Value::as_str) {
        let bytes = STANDARD
            .decode(v)
            .map_err(|_| invalid("Invalid base64 SQL parameter"))?;
        (
            Type::BYTEA,
            Some(format!(
                "\\x{}",
                bytes.iter().map(|b| format!("{b:02x}")).collect::<String>()
            )),
        )
    } else if let Some(v) = fields.get("stringValue").and_then(Value::as_str) {
        let kind = match parameter
            .get("typeHint")
            .and_then(Value::as_str)
            .unwrap_or_default()
        {
            "" => Type::VARCHAR,
            "DECIMAL" => Type::NUMERIC,
            "DATE" => Type::DATE,
            "TIME" => Type::TIME,
            "TIMESTAMP" => Type::TIMESTAMP,
            "UUID" => Type::UUID,
            "JSON" => {
                serde_json::from_str::<Value>(v)
                    .map_err(|_| invalid("Invalid JSON SQL parameter"))?;
                Type::UNKNOWN
            }
            _ => return Err(invalid("Unknown SQL parameter typeHint")),
        };
        (kind, Some(v.to_owned()))
    } else {
        return Err(invalid(
            "Unsupported SQL parameter value; array parameters are not supported",
        ));
    };
    Ok(Parameter { kind, value })
}
pub(super) fn bind(sql: &str, input: &Value) -> Result<(String, Vec<Parameter>, bool), Error> {
    let (sql, parameters, modifying) = scan(sql, input, None)?;
    Ok((
        sql,
        parameters
            .into_iter()
            .map(value)
            .collect::<Result<_, _>>()?,
        modifying,
    ))
}
pub(super) fn scan<'a>(
    sql: &str,
    input: &'a Value,
    mysql_mode: Option<&str>,
) -> Result<(String, Vec<&'a Value>, bool), Error> {
    let mysql = mysql_mode.is_some();
    let no_backslash =
        mysql_mode.is_some_and(|m| m.split(',').any(|m| m == "NO_BACKSLASH_ESCAPES"));
    let ansi_quotes = mysql_mode.is_some_and(|m| m.split(',').any(|m| m == "ANSI_QUOTES"));
    let mut supplied = BTreeMap::new();
    if !input.is_null() {
        for parameter in input
            .as_array()
            .ok_or_else(|| invalid("parameters must be an array"))?
        {
            let name = required(parameter, "name")?;
            if supplied.insert(name, parameter).is_some() {
                return Err(invalid("Duplicate SQL parameter name"));
            }
        }
    }
    let bytes = sql.as_bytes();
    let mut output = String::with_capacity(sql.len());
    let mut parameters = Vec::new();
    let (mut i, mut copied, mut ended) = (0, 0, false);
    let mut first = true;
    let mut modifying = false;
    while i < bytes.len() {
        if bytes[i].is_ascii_whitespace() {
            i += 1;
            continue;
        }
        if (bytes[i..].starts_with(b"--")
            && (!mysql || bytes.get(i + 2).is_none_or(u8::is_ascii_whitespace)))
            || (mysql && bytes[i] == b'#')
        {
            i += 1;
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        if bytes[i..].starts_with(b"/*") {
            if mysql && bytes.get(i + 2) == Some(&b'!') {
                return Err(invalid("Executable MySQL comments are not supported"));
            }
            i += 2;
            let mut depth = 1;
            while i < bytes.len() && depth > 0 {
                if !mysql && bytes[i..].starts_with(b"/*") {
                    depth += 1;
                    i += 2;
                } else if bytes[i..].starts_with(b"*/") {
                    depth -= 1;
                    i += 2;
                } else {
                    i += 1;
                }
            }
            continue;
        }
        if bytes[i] == b';' {
            ended = true;
            i += 1;
            continue;
        }
        if ended {
            return Err(Error::new(
                "ValidationException",
                "Multistatements aren't supported",
            ));
        }
        if first {
            first = false;
            let end = bytes[i..]
                .iter()
                .position(|c| !c.is_ascii_alphabetic())
                .map_or(bytes.len(), |n| i + n);
            let keyword = sql[i..end].to_ascii_uppercase();
            modifying = matches!(
                keyword.as_str(),
                "INSERT" | "UPDATE" | "DELETE" | "MERGE" | "REPLACE"
            );
            if matches!(
                keyword.as_str(),
                "BEGIN" | "START" | "COMMIT" | "END" | "ROLLBACK" | "ABORT" | "PREPARE"
            ) {
                return Err(invalid(
                    "Use the Data API transaction operations to begin or finish a transaction",
                ));
            }
        }
        if matches!(bytes[i], b'\'' | b'"') || (mysql && bytes[i] == b'`') {
            let quote = bytes[i];
            let escape =
                (mysql && !no_backslash && quote != b'`' && !(ansi_quotes && quote == b'"'))
                    || (!mysql
                        && quote == b'\''
                        && i > 0
                        && matches!(bytes[i - 1], b'e' | b'E')
                        && (i < 2
                            || !(bytes[i - 2].is_ascii_alphanumeric() || bytes[i - 2] == b'_')));
            i += 1;
            while i < bytes.len() {
                if escape && bytes[i] == b'\\' {
                    i = (i + 2).min(bytes.len());
                } else if bytes[i] == quote {
                    i += 1;
                    if i < bytes.len() && bytes[i] == quote {
                        i += 1;
                    } else {
                        break;
                    }
                } else {
                    i += 1;
                }
            }
            continue;
        }
        if !mysql && bytes[i] == b'$' {
            let start = i;
            let mut end = i + 1;
            while end < bytes.len() && (bytes[end].is_ascii_alphanumeric() || bytes[end] == b'_') {
                end += 1;
            }
            if end < bytes.len()
                && bytes[end] == b'$'
                && (end == i + 1 || !bytes[i + 1].is_ascii_digit())
            {
                let delimiter = &sql[start..=end];
                i = end + 1;
                i = sql[i..]
                    .find(delimiter)
                    .map(|n| i + n + delimiter.len())
                    .unwrap_or(bytes.len());
                continue;
            }
        }
        if bytes[i..].starts_with(b"::") {
            i += 2;
            continue;
        }
        if bytes[i] == b':'
            && i + 1 < bytes.len()
            && (bytes[i + 1].is_ascii_alphabetic() || bytes[i + 1] == b'_')
        {
            let start = i;
            i += 2;
            while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            let name = &sql[start + 1..i];
            let parameter = supplied
                .get(name)
                .ok_or_else(|| invalid(format!("Missing SQL parameter :{name}")))?;
            parameters.push(*parameter);
            output.push_str(&sql[copied..start]);
            if mysql {
                output.push_str(&super::mysql::placeholder(parameter)?);
            } else {
                output.push_str(&format!("${}", parameters.len()));
            }
            copied = i;
            continue;
        }
        i += 1;
    }
    output.push_str(&sql[copied..]);
    Ok((output, parameters, modifying))
}

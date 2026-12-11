use super::*;

#[derive(Clone, Copy, Default)]
pub(super) struct Options {
    pub json: bool,
    pub long_string: bool,
    pub decimal_number: bool,
}
impl Options {
    pub fn read(input: &Value) -> Result<Self, Error> {
        let format = input.get("formatRecordsAs").filter(|v| !v.is_null());
        if format.is_some_and(|v| v != "NONE" && v != "JSON") {
            return Err(invalid("formatRecordsAs must be NONE or JSON"));
        }
        let options = &input["resultSetOptions"];
        if !options.is_null() && !options.is_object() {
            return Err(invalid("resultSetOptions must be an object"));
        }
        for (name, values) in [
            ("longReturnType", ["LONG", "STRING"]),
            ("decimalReturnType", ["STRING", "DOUBLE_OR_LONG"]),
        ] {
            if let Some(value) = options.get(name).filter(|v| !v.is_null())
                && !values.iter().any(|s| value == s)
            {
                return Err(invalid(format!("Invalid resultSetOptions.{name}")));
            }
        }
        Ok(Self {
            json: format.is_some_and(|v| v == "JSON"),
            long_string: options["longReturnType"] == "STRING",
            decimal_number: options["decimalReturnType"] == "DOUBLE_OR_LONG",
        })
    }
    pub fn long(self, value: i64) -> Value {
        if self.long_string {
            json!({"stringValue":value.to_string()})
        } else {
            json!({"longValue":value})
        }
    }
    pub fn decimal(self, value: String, scale: u16) -> Result<Value, Error> {
        if !self.decimal_number {
            return Ok(json!({"stringValue":value}));
        }
        // DecimalReturnType is based on the native scale, not whether the value
        // happens to be integral. LongReturnType applies to SQL integers only.
        if scale == 0 {
            let value = value.parse::<i64>().map_err(|_| {
                Error::new(
                    "UnsupportedResultException",
                    "Decimal cannot be represented as LONG; use decimalReturnType STRING",
                )
            })?;
            Ok(json!({"longValue":value}))
        } else {
            let value = value.parse::<f64>().ok().filter(|v| v.is_finite()).ok_or_else(|| Error::new("UnsupportedResultException", "Decimal cannot be represented as a finite DOUBLE; use decimalReturnType STRING"))?;
            Ok(json!({"doubleValue":value}))
        }
    }
}

/// Accumulate either AWS field records or JSON text while bounding memory as rows arrive.
pub(super) enum Records {
    Typed { rows: Vec<Value>, size: usize },
    Json { labels: Vec<String>, text: String },
}
impl Records {
    pub fn new(options: Options, labels: impl Iterator<Item = String>) -> Result<Self, Error> {
        if !options.json {
            return Ok(Self::Typed {
                rows: Vec::new(),
                size: 2,
            });
        }
        let labels = labels.collect::<Vec<_>>();
        let mut seen = std::collections::HashSet::new();
        if labels.iter().any(|label| !seen.insert(label)) {
            return Err(Error::new(
                "JsonResultError",
                "Duplicate column labels are not supported in JSON results; use unique SQL aliases",
            ));
        }
        // Keys recur for every row; serialize them once, in SQL column order.
        let labels = labels
            .iter()
            .map(serde_json::to_string)
            .collect::<Result<_, _>>()?;
        Ok(Self::Json {
            labels,
            text: "[".into(),
        })
    }
    pub fn push(&mut self, row: Value) -> Result<(), Error> {
        match self {
            Self::Typed { rows, size } => {
                *size += serde_json::to_vec(&row)?.len() + usize::from(!rows.is_empty());
                if *size > 1024 * 1024 {
                    return Err(Error::new(
                        "UnsupportedResultException",
                        "Database response exceeded size limit",
                    ));
                }
                rows.push(row);
            }
            Self::Json { labels, text } => {
                let Value::Array(fields) = row else {
                    return Err(Error::internal("Expected a database result row"));
                };
                if fields.len() != labels.len() {
                    return Err(Error::internal("Database result columns changed"));
                }
                if text.len() > 1 {
                    text.push(',');
                }
                text.push('{');
                for (index, (label, field)) in labels.iter().zip(fields).enumerate() {
                    if index != 0 {
                        text.push(',');
                    }
                    text.push_str(label);
                    text.push(':');
                    text.push_str(&serde_json::to_string(&json_field(field)?)?);
                }
                text.push('}');
                if text.len() + 1 > 10 * 1024 * 1024 {
                    return Err(Error::new(
                        "JsonResultError",
                        "JSON result exceeds the 10 MiB formattedRecords limit",
                    ));
                }
            }
        }
        Ok(())
    }
    pub fn finish(self) -> Value {
        match self {
            Self::Typed { rows, .. } => json!({"records":rows,"numberOfRecordsUpdated":0}),
            Self::Json { mut text, .. } => {
                text.push(']');
                json!({"formattedRecords":text,"numberOfRecordsUpdated":0})
            }
        }
    }
}
fn json_field(field: Value) -> Result<Value, Error> {
    let Value::Object(mut field) = field else {
        return Err(Error::internal("Invalid database result field"));
    };
    if field.remove("isNull") == Some(json!(true)) {
        return Ok(Value::Null);
    }
    if let Some(Value::Object(array)) = field.remove("arrayValue") {
        return array
            .into_values()
            .next()
            .ok_or_else(|| Error::internal("Empty database array field"));
    }
    field
        .into_values()
        .next()
        .ok_or_else(|| Error::internal("Empty database result field"))
}

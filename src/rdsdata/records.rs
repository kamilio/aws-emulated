use super::*;
use tokio_postgres::types::{FromSql, Kind, Type};

struct Raw<'a>(&'a [u8]);
impl<'a> FromSql<'a> for Raw<'a> {
    fn from_sql(_: &Type, raw: &'a [u8]) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        Ok(Self(raw))
    }
    fn accepts(_: &Type) -> bool {
        true
    }
}
fn unsupported(message: impl Into<String>) -> Error {
    Error::new("UnsupportedResultException", message)
}
fn malformed() -> Error {
    unsupported("Invalid native result encoding")
}
fn utf8(bytes: &[u8]) -> Result<String, Error> {
    String::from_utf8(bytes.to_vec()).map_err(|_| malformed())
}
fn number<const N: usize>(bytes: &[u8]) -> Result<[u8; N], Error> {
    bytes.try_into().map_err(|_| malformed())
}
fn decimal(bytes: &[u8]) -> Result<String, Error> {
    if bytes.len() < 8 {
        return Err(malformed());
    }
    let count = u16::from_be_bytes(number(&bytes[..2])?) as usize;
    let weight = i16::from_be_bytes(number(&bytes[2..4])?) as i32;
    let sign = u16::from_be_bytes(number(&bytes[4..6])?);
    let scale = u16::from_be_bytes(number(&bytes[6..8])?) as usize;
    if matches!(sign, 0xC000 | 0xD000 | 0xF000) {
        return Ok(match sign {
            0xC000 => "NaN",
            0xD000 => "Infinity",
            _ => "-Infinity",
        }
        .into());
    }
    if bytes.len() != 8 + count * 2 || !matches!(sign, 0 | 0x4000) {
        return Err(malformed());
    }
    if weight.max(0) as usize * 4 + scale > 65536 {
        return Err(unsupported("Packet for query is too large"));
    }
    let digits = bytes[8..]
        .as_chunks::<2>()
        .0
        .iter()
        .map(|b| u16::from_be_bytes([b[0], b[1]]))
        .collect::<Vec<_>>();
    if digits.iter().any(|v| *v >= 10000) {
        return Err(malformed());
    }
    let at = |group: i32| digits.get((weight - group) as usize).copied().unwrap_or(0);
    let mut value = String::new();
    if weight < 0 {
        value.push('0');
    } else {
        for group in (0..=weight).rev() {
            value.push_str(&format!("{:04}", at(group)));
        }
        value = value.trim_start_matches('0').to_owned();
        if value.is_empty() {
            value.push('0');
        }
    }
    if scale > 0 {
        value.push('.');
        let mut fraction = String::new();
        for n in 1..=scale.div_ceil(4) {
            fraction.push_str(&format!("{:04}", at(-(n as i32))));
        }
        value.push_str(&fraction[..scale]);
    }
    if sign == 0x4000 && digits.iter().any(|v| *v != 0) {
        value.insert(0, '-');
    }
    Ok(value)
}
pub(super) fn validate(kind: &Type) -> Result<(), Error> {
    match kind.kind() {
        Kind::Domain(base) => return validate(base),
        Kind::Array(base) => {
            array_key(base, output::Options::default())?;
            return validate(base);
        }
        Kind::Enum(_) => return Ok(()),
        _ => {}
    }
    if matches!(
        *kind,
        Type::BOOL
            | Type::INT2
            | Type::INT4
            | Type::INT8
            | Type::OID
            | Type::FLOAT4
            | Type::FLOAT8
            | Type::BYTEA
            | Type::NUMERIC
            | Type::UUID
            | Type::DATE
            | Type::TIME
            | Type::TIMESTAMP
            | Type::TIMESTAMPTZ
            | Type::JSONB
            | Type::BIT
            | Type::VARBIT
            | Type::TEXT
            | Type::VARCHAR
            | Type::BPCHAR
            | Type::NAME
            | Type::UNKNOWN
            | Type::JSON
            | Type::XML
    ) {
        Ok(())
    } else {
        Err(unsupported(format!(
            "The result contains the unsupported data type {}.",
            kind.name().to_ascii_uppercase()
        )))
    }
}
fn timestamp(value: chrono::NaiveDateTime) -> String {
    let value = value.to_string();
    if value.contains('.') {
        value.trim_end_matches('0').to_owned()
    } else {
        value
    }
}
fn field(kind: &Type, bytes: &[u8], options: output::Options) -> Result<Value, Error> {
    if let Kind::Domain(base) = kind.kind() {
        return field(base, bytes, options);
    }
    if let Kind::Array(base) = kind.kind() {
        return array(base, bytes, options);
    }
    if bytes.len() > 65536 {
        return Err(unsupported("Packet for query is too large"));
    }
    Ok(match *kind {
        Type::BOOL => json!({"booleanValue":bytes==[1]}),
        Type::INT2 => options.long(i64::from(i16::from_be_bytes(number(bytes)?))),
        Type::INT4 => options.long(i64::from(i32::from_be_bytes(number(bytes)?))),
        Type::INT8 => options.long(i64::from_be_bytes(number(bytes)?)),
        Type::OID => options.long(i64::from(u32::from_be_bytes(number(bytes)?))),
        Type::FLOAT4 | Type::FLOAT8 => {
            let n = if *kind == Type::FLOAT4 {
                f32::from_be_bytes(number(bytes)?) as f64
            } else {
                f64::from_be_bytes(number(bytes)?)
            };
            if !n.is_finite() {
                return Err(unsupported(
                    "Non-finite floating point results are not supported",
                ));
            }
            json!({"doubleValue":n})
        }
        Type::BYTEA => json!({"blobValue":STANDARD.encode(bytes)}),
        Type::NUMERIC => {
            options.decimal(decimal(bytes)?, u16::from_be_bytes(number(&bytes[6..8])?))?
        }
        Type::UUID => {
            json!({"stringValue":uuid::Uuid::from_slice(bytes).map_err(|_|malformed())?.to_string()})
        }
        Type::DATE => {
            json!({"stringValue":chrono::NaiveDate::from_sql(kind,bytes).map_err(|_|malformed())?.to_string()})
        }
        Type::TIME => {
            json!({"stringValue":chrono::NaiveTime::from_sql(kind,bytes).map_err(|_|malformed())?.to_string()})
        }
        Type::TIMESTAMP => {
            json!({"stringValue":timestamp(chrono::NaiveDateTime::from_sql(kind,bytes).map_err(|_|malformed())?)})
        }
        Type::TIMESTAMPTZ => {
            json!({"stringValue":timestamp(chrono::DateTime::<chrono::Utc>::from_sql(kind,bytes).map_err(|_|malformed())?.naive_utc())})
        }
        Type::JSONB => {
            if bytes.first() != Some(&1) {
                return Err(malformed());
            }
            json!({"stringValue":utf8(&bytes[1..])?})
        }
        Type::BIT | Type::VARBIT => {
            if bytes.len() < 4 {
                return Err(malformed());
            }
            let len = u32::from_be_bytes(number(&bytes[..4])?) as usize;
            if len > 65536 || bytes.len() != 4 + len.div_ceil(8) {
                return Err(malformed());
            }
            json!({"stringValue":(0..len).map(|i|if bytes[4+i/8]&(128>>(i%8))==0{'0'}else{'1'}).collect::<String>()})
        }
        Type::TEXT
        | Type::VARCHAR
        | Type::BPCHAR
        | Type::NAME
        | Type::UNKNOWN
        | Type::JSON
        | Type::XML => json!({"stringValue":utf8(bytes)?}),
        _ if matches!(kind.kind(), Kind::Enum(_)) => json!({"stringValue":utf8(bytes)?}),
        _ => {
            return Err(unsupported(format!(
                "The result contains the unsupported data type {}.",
                kind.name().to_ascii_uppercase()
            )));
        }
    })
}
fn array(kind: &Type, bytes: &[u8], options: output::Options) -> Result<Value, Error> {
    if bytes.len() < 12 {
        return Err(malformed());
    }
    let dimensions = i32::from_be_bytes(number(&bytes[..4])?);
    if dimensions == 0 {
        return Ok(json!({"arrayValue":{array_key(kind, options)?:[]}}));
    }
    if dimensions != 1 || bytes.len() < 20 {
        return Err(unsupported("Multidimensional arrays are not supported"));
    }
    let count = i32::from_be_bytes(number(&bytes[12..16])?);
    if count < 0 || count as usize > bytes.len() / 4 {
        return Err(malformed());
    }
    let key = array_key(kind, options)?;
    let mut output = Vec::new();
    let mut size = 2;
    let mut offset = 20;
    for _ in 0..count {
        if offset + 4 > bytes.len() {
            return Err(malformed());
        }
        let length = i32::from_be_bytes(number(&bytes[offset..offset + 4])?);
        offset += 4;
        if length < 0 {
            return Err(unsupported("Null array elements are not supported"));
        }
        let end = offset
            .checked_add(length as usize)
            .filter(|end| *end <= bytes.len())
            .ok_or_else(malformed)?;
        let value = field(kind, &bytes[offset..end], options)?;
        let value = value.as_object().unwrap().values().next().unwrap();
        size += value.to_string().len() + usize::from(!output.is_empty());
        if size > 65536 {
            return Err(unsupported("Packet for query is too large"));
        }
        output.push(if key == "doubleValues" && value.is_i64() {
            json!(value.as_i64().unwrap() as f64)
        } else {
            value.clone()
        });
        offset = end;
    }
    if offset != bytes.len() {
        return Err(malformed());
    }
    Ok(json!({"arrayValue":{key:output}}))
}
fn array_key(kind: &Type, options: output::Options) -> Result<&'static str, Error> {
    if let Kind::Domain(base) = kind.kind() {
        return array_key(base, options);
    }
    Ok(match *kind {
        Type::INT2 | Type::INT4 | Type::INT8 | Type::OID if options.long_string => "stringValues",
        Type::INT2 | Type::INT4 | Type::INT8 | Type::OID => "longValues",
        Type::NUMERIC if options.decimal_number => "doubleValues",
        Type::FLOAT4 | Type::FLOAT8 => "doubleValues",
        Type::BOOL => "booleanValues",
        Type::BYTEA | Type::BIT | Type::VARBIT => {
            return Err(unsupported(
                "Binary and bit-string arrays are not supported",
            ));
        }
        _ => "stringValues",
    })
}
pub(super) fn row(row: &tokio_postgres::Row, options: output::Options) -> Result<Value, Error> {
    let mut fields = Vec::new();
    let mut length = 0;
    for (index, column) in row.columns().iter().enumerate() {
        let raw = row
            .try_get::<_, Option<Raw>>(index)
            .map_err(connection::database_error)?;
        if let Some(raw) = raw {
            let field = field(column.type_(), raw.0, options)?;
            length += if *column.type_() == Type::BYTEA {
                raw.0.len()
            } else if let Some(array) = field["arrayValue"].as_object() {
                array.values().next().unwrap().to_string().len()
            } else if let Some(s) = field["stringValue"].as_str() {
                s.len()
            } else {
                field
                    .as_object()
                    .unwrap()
                    .values()
                    .next()
                    .unwrap()
                    .to_string()
                    .len()
            };
            fields.push(field);
        } else {
            fields.push(json!({"isNull":true}));
        }
        if length > 65536 {
            return Err(unsupported("Packet for query is too large"));
        }
    }
    Ok(json!(fields))
}
pub(super) fn sql_type(kind: &Type) -> i32 {
    if let Kind::Domain(kind) = kind.kind() {
        return sql_type(kind);
    }
    if matches!(kind.kind(), Kind::Array(_)) {
        return 2003;
    }
    match *kind {
        Type::BOOL => -7,
        Type::INT2 => 5,
        Type::INT4 => 4,
        Type::INT8 | Type::OID => -5,
        Type::FLOAT4 => 7,
        Type::FLOAT8 => 8,
        Type::NUMERIC => 2,
        Type::BYTEA => -2,
        Type::DATE => 91,
        Type::TIME => 92,
        Type::TIMESTAMP | Type::TIMESTAMPTZ => 93,
        Type::UUID | Type::JSON | Type::JSONB => 1111,
        _ => 12,
    }
}
pub(super) async fn metadata(
    client: &tokio_postgres::Client,
    columns: &[tokio_postgres::Column],
) -> Result<Value, Error> {
    let mut out = Vec::new();
    for column in columns {
        let kind = column.type_();
        let code = sql_type(kind);
        let mut meta = json!({"arrayBaseColumnType":0,"isAutoIncrement":false,"isCaseSensitive":matches!(code,12),"isCurrency":false,"isSigned":matches!(code,2|4|5|7|8|-5),"label":column.name(),"name":column.name(),"nullable":2,"precision":match *kind{Type::INT2=>5,Type::INT4=>10,Type::INT8=>19,Type::FLOAT4=>8,Type::FLOAT8=>17,Type::BOOL=>1,_=>0},"scale":0,"schemaName":"","tableName":"","type":code,"typeName":kind.name()});
        if let (Some(table), Some(attribute)) = (column.table_oid(), column.column_id())
            && let Some(row)=client.query_opt("SELECT n.nspname,c.relname,a.attnotnull,a.atttypmod,(a.attidentity<>'' OR COALESCE(pg_get_expr(d.adbin,d.adrelid) LIKE 'nextval(%',false)) FROM pg_catalog.pg_attribute a JOIN pg_catalog.pg_class c ON c.oid=a.attrelid JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace LEFT JOIN pg_catalog.pg_attrdef d ON d.adrelid=a.attrelid AND d.adnum=a.attnum WHERE a.attrelid=$1 AND a.attnum=$2",&[&table,&attribute]).await.map_err(connection::database_error)?{
                meta["schemaName"]=json!(row.get::<_,String>(0));meta["tableName"]=json!(row.get::<_,String>(1));meta["nullable"]=json!(if row.get::<_,bool>(2){0}else{1});meta["isAutoIncrement"]=json!(row.get::<_,bool>(4));
                let modifier=row.get::<_,i32>(3);
                if modifier>=4{if *kind==Type::NUMERIC{meta["precision"]=json!((modifier-4)>>16);meta["scale"]=json!((((modifier-4)&2047)^1024)-1024);}else if matches!(*kind,Type::VARCHAR|Type::BPCHAR){meta["precision"]=json!(modifier-4);}}
        }
        out.push(meta);
    }
    Ok(json!(out))
}

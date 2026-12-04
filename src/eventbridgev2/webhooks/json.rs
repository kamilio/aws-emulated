//! Strict UTF-8 JSON with duplicate detection and unchanged arbitrary-precision numbers.
use serde::{
    Deserializer,
    de::{Error, MapAccess, Visitor},
};
use serde_json::{Map, Value, value::RawValue};
use std::fmt;
pub(super) fn parse(bytes: &[u8]) -> Result<Value, serde_json::Error> {
    let text = std::str::from_utf8(bytes).map_err(serde_json::Error::custom)?;
    parse_value(text, 0)
}
fn parse_value(text: &str, depth: usize) -> Result<Value, serde_json::Error> {
    if depth >= 128 {
        return Err(serde_json::Error::custom("JSON nesting limit"));
    }
    let text = text.trim_start_matches([' ', '\t', '\r', '\n']);
    match text.as_bytes().first() {
        Some(b'{') => {
            struct Object(usize);
            impl<'de> Visitor<'de> for Object {
                type Value = Value;
                fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                    write!(f, "JSON object")
                }
                fn visit_map<M: MapAccess<'de>>(self, mut input: M) -> Result<Value, M::Error> {
                    let mut output = Map::new();
                    while let Some((key, raw)) = input.next_entry::<String, Box<RawValue>>()? {
                        if output.contains_key(&key) {
                            return Err(M::Error::custom("Duplicate object key"));
                        }
                        output.insert(
                            key,
                            parse_value(raw.get(), self.0 + 1).map_err(M::Error::custom)?,
                        );
                    }
                    Ok(Value::Object(output))
                }
            }
            let mut de = serde_json::Deserializer::from_str(text);
            let value = de.deserialize_map(Object(depth))?;
            de.end()?;
            Ok(value)
        }
        Some(b'[') => serde_json::from_str::<Vec<Box<RawValue>>>(text)?
            .iter()
            .map(|raw| parse_value(raw.get(), depth + 1))
            .collect::<Result<Vec<_>, _>>()
            .map(Value::Array),
        _ => serde_json::from_str(text),
    }
}

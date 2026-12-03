//! AppConfig Agent's binary Ion variant format (Ion 1.0, ops/anns shared tables).
//! The layout follows Floci's MIT-licensed FeatureFlagIonEncoder and AWS samples.
use serde_json::{Value, json};
pub(super) const CONTENT_TYPE: &str = "application/ion; type=AWS.AppConfig.FeatureFlags";

fn parameter(value: &str) -> Option<String> {
    if !value.starts_with('"') {
        return Some(value.to_owned());
    }
    let mut chars = value[1..].chars();
    let mut out = String::new();
    while let Some(c) = chars.next() {
        match c {
            '\\' => out.push(chars.next()?),
            '"' => return chars.next().is_none().then_some(out),
            _ => out.push(c),
        }
    }
    None
}
pub(super) fn accepts(accept: Option<&str>) -> bool {
    accept.unwrap_or_default().split(',').any(|range| {
        let mut parts = range.split(';');
        if !parts
            .next()
            .unwrap_or_default()
            .trim()
            .eq_ignore_ascii_case("application/ion")
        {
            return false;
        }
        let mut flags = false;
        let mut allowed = true;
        for part in parts {
            let Some((key, value)) = part.trim().split_once('=') else {
                continue;
            };
            if key.trim().eq_ignore_ascii_case("type") {
                flags = parameter(value.trim())
                    .is_some_and(|v| v.eq_ignore_ascii_case("AWS.AppConfig.FeatureFlags"));
            }
            if key.trim().eq_ignore_ascii_case("q") {
                allowed = value
                    .trim()
                    .parse::<f64>()
                    .is_ok_and(|v| v > 0.0 && v <= 1.0);
            }
        }
        flags && allowed
    })
}
pub(super) fn basic(flag: &Value) -> Option<Value> {
    if !flag.is_object() || flag.get("_variants").is_some() {
        return None;
    }
    if !flag["enabled"].as_bool()? {
        return Some(json!({"enabled":false}));
    }
    let mut v = flag.clone();
    v.as_object_mut()?.remove("_createdAt");
    v.as_object_mut()?.remove("_updatedAt");
    Some(v)
}
fn varuint(mut n: usize) -> Vec<u8> {
    let mut out = Vec::new();
    loop {
        out.push((n & 127) as u8);
        n >>= 7;
        if n == 0 {
            break;
        }
    }
    out.reverse();
    *out.last_mut().unwrap() |= 128;
    out
}
fn value(kind: u8, body: Vec<u8>) -> Vec<u8> {
    let mut out = if body.len() < 14 {
        vec![kind | body.len() as u8]
    } else {
        let mut v = vec![kind | 14];
        v.extend(varuint(body.len()));
        v
    };
    out.extend(body);
    out
}
fn string(s: &str) -> Vec<u8> {
    value(0x80, s.as_bytes().to_vec())
}
fn integer(kind: u8, n: usize) -> Vec<u8> {
    let bytes = n.to_be_bytes();
    let first = bytes.iter().position(|v| *v != 0).unwrap_or(bytes.len());
    value(kind, bytes[first..].to_vec())
}
fn annotated(sid: usize, bytes: Vec<u8>) -> Vec<u8> {
    let annotation = varuint(sid);
    let mut body = varuint(annotation.len());
    body.extend(annotation);
    body.extend(bytes);
    value(0xe0, body)
}
fn import(name: &str, max: usize) -> Vec<u8> {
    let mut body = varuint(4);
    body.extend(string(name));
    body.extend(varuint(5));
    body.extend(integer(0x20, 1));
    body.extend(varuint(8));
    body.extend(integer(0x20, max));
    value(0xd0, body)
}
fn variant_json(v: &Value, name: &str) -> Option<String> {
    let enabled = v["enabled"].as_bool()?;
    let mut out = json!({"_variant":name,"enabled":enabled});
    if enabled {
        if let Some(attrs) = v["attributeValues"].as_object() {
            for (key, v) in attrs {
                out[key] = v.clone();
            }
        }
    }
    Some(out.to_string())
}
fn equality(rule: &str) -> Option<(&str, String)> {
    let expression = rule.trim().strip_prefix('(')?.strip_suffix(')')?.trim();
    let rest = expression.strip_prefix("eq")?;
    if !rest.starts_with(char::is_whitespace) {
        return None;
    }
    let (attribute, quoted) = rest.trim_start().split_once(char::is_whitespace)?;
    let name = attribute.strip_prefix('$')?;
    let mut chars = name.chars();
    if !chars
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        || !chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
    {
        return None;
    }
    Some((
        attribute,
        serde_json::from_str::<String>(quoted.trim()).ok()?,
    ))
}
struct Encoder {
    symbols: std::collections::BTreeMap<String, usize>,
}
impl Encoder {
    fn intern(&mut self, s: &str) -> usize {
        if let Some(sid) = self.symbols.get(s) {
            return *sid;
        }
        let sid = 45 + self.symbols.len();
        self.symbols.insert(s.to_owned(), sid);
        sid
    }
    fn flag(&mut self, name: &str, flag: &Value) -> Option<Vec<u8>> {
        let key = self.intern(name);
        let Some(variants) = flag["_variants"].as_array().filter(|v| !v.is_empty()) else {
            return Some(annotated(key, string(&basic(flag)?.to_string())));
        };
        let mut items = Vec::new();
        let mut default = None;
        for variant in variants {
            variant["enabled"].as_bool()?;
            if variant.get("rule").is_some_and(|v| !v.is_null()) {
                let name = variant["name"].as_str()?;
                let (attribute, expected) = equality(variant["rule"].as_str()?)?;
                let name_sid = self.intern(name);
                let attribute_sid = self.intern(attribute);
                let mut rule = integer(0x70, 13);
                rule.extend(integer(0x70, attribute_sid));
                rule.extend(string(&expected));
                let mut variant_body = value(0xc0, rule);
                variant_body.extend(string(&variant_json(variant, name)?));
                items.extend(annotated(name_sid, value(0xb0, variant_body)));
            } else {
                default = Some(variant_json(
                    variant,
                    variant["name"].as_str().unwrap_or("default"),
                )?);
            }
        }
        items.extend(string(&default?));
        Some(annotated(key, value(0xb0, items)))
    }
    fn table(&self) -> Vec<u8> {
        let mut imports = import("ops", 23);
        imports.extend(import("anns", 12));
        let mut symbols = vec![""; self.symbols.len()];
        for (symbol, sid) in &self.symbols {
            symbols[sid - 45] = symbol;
        }
        let local = symbols.into_iter().flat_map(string).collect();
        let mut fields = varuint(6);
        fields.extend(value(0xb0, imports));
        fields.extend(varuint(7));
        fields.extend(value(0xb0, local));
        annotated(3, value(0xd0, fields))
    }
}
pub(super) fn encode(document: &Value) -> Option<Vec<u8>> {
    let values = document["values"].as_object()?;
    if !values
        .values()
        .any(|v| v["_variants"].as_array().is_some_and(|v| !v.is_empty()))
    {
        return None;
    }
    let mut encoder = Encoder {
        symbols: std::collections::BTreeMap::new(),
    };
    let mut flags = Vec::new();
    for (key, flag) in values {
        flags.extend(encoder.flag(key, flag)?);
    }
    let mut out = vec![0xe0, 0x01, 0x00, 0xea];
    out.extend(encoder.table());
    out.extend(flags);
    Some(out)
}

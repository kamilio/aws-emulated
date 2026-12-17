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
fn tokens(source: &str) -> Option<Vec<String>> {
    if source.len() > 16384 {
        return None;
    }
    let bytes = source.as_bytes();
    let mut pos = 0;
    let mut out = Vec::new();
    while pos < bytes.len() {
        if bytes[pos].is_ascii_whitespace() {
            pos += 1;
            continue;
        }
        let start = pos;
        match bytes[pos] {
            b'(' | b')' | b'[' | b']' => pos += 1,
            b':' if bytes.get(pos + 1) == Some(&b':') => pos += 2,
            b'"' => {
                pos += 1;
                let mut closed = false;
                while pos < bytes.len() {
                    if bytes[pos] == b'\\' {
                        pos += 2;
                        continue;
                    }
                    if bytes[pos] == b'"' {
                        pos += 1;
                        closed = true;
                        break;
                    }
                    pos += 1;
                }
                if !closed {
                    return None;
                }
            }
            _ => {
                while pos < bytes.len()
                    && !bytes[pos].is_ascii_whitespace()
                    && !b"()[]:\"".contains(&bytes[pos])
                {
                    pos += 1;
                }
                if pos == start {
                    return None;
                }
            }
        }
        out.push(source[start..pos].to_owned());
        if out.len() > 4096 {
            return None;
        }
    }
    Some(out)
}
pub(super) fn valid_rule(source: &str) -> bool {
    Encoder {
        symbols: std::collections::BTreeMap::new(),
    }
    .rule(source)
    .is_some()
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
    fn expression(&mut self, tokens: &[String], pos: &mut usize, depth: usize) -> Option<Vec<u8>> {
        if depth > 64 {
            return None;
        }
        let token = tokens.get(*pos)?;
        *pos += 1;
        if tokens.get(*pos).is_some_and(|s| s == "::") {
            if !matches!(token.as_str(), "by" | "pct" | "seed") {
                return None;
            }
            *pos += 1;
            let sid = self.intern(token);
            let child = self.expression(tokens, pos, depth + 1)?;
            return Some(annotated(sid, child));
        }
        if token == "(" {
            let op = tokens.get(*pos)?;
            *pos += 1;
            if !matches!(
                op.as_str(),
                "eq" | "ne"
                    | "lt"
                    | "lte"
                    | "gt"
                    | "gte"
                    | "and"
                    | "or"
                    | "not"
                    | "in"
                    | "contains"
                    | "split"
            ) {
                return None;
            }
            if op == "split" {
                let sid = self.intern(op);
                let mut body = integer(0x70, sid);
                let mut fields = std::collections::BTreeSet::new();
                while tokens.get(*pos)? != ")" {
                    let key = tokens.get(*pos)?;
                    let raw = tokens.get(*pos + 2)?;
                    if tokens.get(*pos + 1)? != "::" || !fields.insert(key.as_str()) {
                        return None;
                    }
                    match key.as_str() {
                        "by" if raw.starts_with('$') => {}
                        "pct"
                            if raw
                                .parse::<f64>()
                                .is_ok_and(|n| n.is_finite() && (0.0..=100.0).contains(&n)) => {}
                        "seed" if raw.starts_with('"') => {}
                        _ => return None,
                    }
                    body.extend(self.expression(tokens, pos, depth + 1)?);
                }
                *pos += 1;
                if !fields.contains("by") || !fields.contains("pct") {
                    return None;
                }
                return Some(value(0xc0, body));
            }
            let sid = if op == "eq" || op == "ne" {
                13
            } else {
                self.intern(op)
            };
            let mut body = integer(0x70, sid);
            let mut count = 0;
            while tokens.get(*pos)? != ")" {
                if matches!(op.as_str(), "and" | "or" | "not")
                    && !matches!(tokens.get(*pos)?.as_str(), "(" | "true" | "false")
                {
                    return None;
                }
                if op == "in" && count == 1 && tokens.get(*pos)? != "[" {
                    return None;
                }
                body.extend(self.expression(tokens, pos, depth + 1)?);
                count += 1;
            }
            *pos += 1;
            if match op.as_str() {
                "not" => count != 1,
                "and" | "or" => count == 0,
                "split" => !(2..=3).contains(&count),
                _ => count != 2,
            } {
                return None;
            }
            let expression = value(0xc0, body);
            if op == "ne" {
                let mut inverse = integer(0x70, self.intern("not"));
                inverse.extend(expression);
                return Some(value(0xc0, inverse));
            }
            return Some(expression);
        }
        if token == "[" {
            let mut body = Vec::new();
            while tokens.get(*pos)? != "]" {
                body.extend(self.expression(tokens, pos, depth + 1)?);
            }
            *pos += 1;
            return Some(value(0xb0, body));
        }
        if token.starts_with('"') {
            return Some(string(&serde_json::from_str::<String>(token).ok()?));
        }
        if matches!(token.as_str(), "true" | "false") {
            return Some(vec![if token == "true" { 0x11 } else { 0x10 }]);
        }
        if let Some(attr) = token.strip_prefix('$') {
            if !attr.chars().next().is_some_and(|c| c.is_ascii_alphabetic())
                || !attr
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
            {
                return None;
            }
            return Some(integer(0x70, self.intern(token)));
        }
        if let Ok(n) = token.parse::<i64>() {
            return Some(integer(
                if n < 0 { 0x30 } else { 0x20 },
                n.unsigned_abs() as usize,
            ));
        }
        let n = token.parse::<f64>().ok()?;
        if !n.is_finite() {
            return None;
        }
        Some(value(0x40, n.to_be_bytes().to_vec()))
    }
    fn rule(&mut self, source: &str) -> Option<Vec<u8>> {
        let tokens = tokens(source)?;
        if !matches!(tokens.first()?.as_str(), "(" | "true" | "false") {
            return None;
        }
        let mut pos = 0;
        let result = self.expression(&tokens, &mut pos, 0)?;
        (pos == tokens.len()).then_some(result)
    }
    fn variant(&mut self, variant: &Value) -> Option<Vec<u8>> {
        let name = variant["name"].as_str()?;
        let name_sid = self.intern(name);
        let mut body = self.rule(variant["rule"].as_str()?)?;
        body.extend(string(&variant_json(variant, name)?));
        Some(annotated(name_sid, value(0xb0, body)))
    }
    fn flag(&mut self, name: &str, flag: &Value, extra: &[Value]) -> Option<Vec<u8>> {
        let key = self.intern(name);
        let mut items = Vec::new();
        for variant in extra {
            items.extend(self.variant(variant)?);
        }
        let Some(variants) = flag["_variants"].as_array().filter(|v| !v.is_empty()) else {
            let baseline = string(&basic(flag)?.to_string());
            if extra.is_empty() {
                return Some(annotated(key, baseline));
            }
            items.extend(baseline);
            return Some(annotated(key, value(0xb0, items)));
        };
        let mut default = None;
        for variant in variants {
            variant["enabled"].as_bool()?;
            if variant.get("rule").is_some_and(|v| !v.is_null()) {
                items.extend(self.variant(variant)?);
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
    encode_experiments(document, &std::collections::BTreeMap::new())
}
pub(super) fn encode_experiments(
    document: &Value,
    extra: &std::collections::BTreeMap<String, Vec<Value>>,
) -> Option<Vec<u8>> {
    let values = document["values"].as_object()?;
    if extra.is_empty()
        && !values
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
        flags.extend(encoder.flag(key, flag, extra.get(key).map(Vec::as_slice).unwrap_or(&[]))?);
    }
    let mut out = vec![0xe0, 0x01, 0x00, 0xea];
    out.extend(encoder.table());
    out.extend(flags);
    Some(out)
}

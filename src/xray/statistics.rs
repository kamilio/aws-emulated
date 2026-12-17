use super::traces::Segment;
use super::*;
use sha2::{Digest, Sha256};

type Identity = BTreeMap<String, String>;
enum Selector {
    Roots,
    Service(Identity),
    Edge(Identity, Identity),
}
struct Parser {
    tokens: Vec<String>,
    position: usize,
}
impl Parser {
    fn take(&mut self) -> Result<String, Error> {
        let value = self
            .tokens
            .get(self.position)
            .cloned()
            .ok_or_else(|| invalid("Incomplete EntitySelectorExpression"))?;
        self.position += 1;
        Ok(value)
    }
    fn expect(&mut self, s: &str) -> Result<(), Error> {
        if self.take()? != s {
            return Err(invalid(format!("Expected {s} in EntitySelectorExpression")));
        }
        Ok(())
    }
    fn identity(&mut self) -> Result<Identity, Error> {
        let first = self.take()?;
        if first.starts_with('"') {
            return Ok(BTreeMap::from([(
                "name".into(),
                serde_json::from_str(&first).map_err(|_| invalid("Invalid quoted service name"))?,
            )]));
        }
        if first != "id" {
            return Err(invalid("Expected a service name or id function"));
        }
        self.expect("(")?;
        let mut fields = BTreeMap::new();
        loop {
            let key = self.take()?;
            if fields.is_empty() && key.parse::<u32>().is_ok() {
                fields.insert("reference".into(), key);
                self.expect(")")?;
                break;
            }
            if !matches!(key.as_str(), "name" | "type" | "account.id") || fields.contains_key(&key)
            {
                return Err(invalid("Unsupported or duplicate entity identity field"));
            }
            self.expect(":")?;
            let value: String = serde_json::from_str(&self.take()?)
                .map_err(|_| invalid("Entity identity values must be quoted strings"))?;
            fields.insert(key, value);
            match self.take()?.as_str() {
                ")" => break,
                "," => {}
                _ => return Err(invalid("Expected comma or closing parenthesis")),
            }
        }
        Ok(fields)
    }
}
fn parse(source: Option<&Value>) -> Result<Selector, Error> {
    let Some(source) = source else {
        return Ok(Selector::Roots);
    };
    let source = source
        .as_str()
        .filter(|s| !s.is_empty() && s.len() <= 500)
        .ok_or_else(|| invalid("Invalid EntitySelectorExpression"))?;
    let bytes = source.as_bytes();
    let mut pos = 0;
    let mut tokens = Vec::new();
    while pos < bytes.len() {
        if bytes[pos].is_ascii_whitespace() {
            pos += 1;
            continue;
        }
        let start = pos;
        match bytes[pos] {
            b'(' | b')' | b':' | b',' => pos += 1,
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
                    return Err(invalid("Unterminated entity selector string"));
                }
            }
            _ => {
                while pos < bytes.len()
                    && !bytes[pos].is_ascii_whitespace()
                    && !b"():,\"".contains(&bytes[pos])
                {
                    pos += 1;
                }
            }
        }
        tokens.push(source[start..pos].to_owned());
    }
    let mut parser = Parser {
        tokens,
        position: 0,
    };
    let selector = match parser.take()?.as_str() {
        "service" => {
            parser.expect("(")?;
            let id = parser.identity()?;
            parser.expect(")")?;
            Selector::Service(id)
        }
        "edge" => {
            parser.expect("(")?;
            let from = parser.identity()?;
            parser.expect(",")?;
            let to = parser.identity()?;
            parser.expect(")")?;
            Selector::Edge(from, to)
        }
        "id" => {
            parser.position = 0;
            Selector::Service(parser.identity()?)
        }
        _ => return Err(invalid("Unsupported EntitySelectorExpression")),
    };
    if parser.position != parser.tokens.len() {
        return Err(invalid("Unexpected entity selector suffix"));
    }
    Ok(selector)
}
fn matches(identity: &Identity, node: &Segment, ctx: &Context) -> bool {
    identity.iter().all(|(field, value)| match field.as_str() {
        "name" => node.name == *value,
        "type" => node.kind.as_deref() == Some(value.as_str()),
        "account.id" => ctx.account == *value,
        "reference" => {
            let digest = Sha256::digest(node.name.as_bytes());
            let id = u32::from_be_bytes(digest[..4].try_into().expect("hash")) & 0x7fff_ffff;
            value.parse::<u32>().ok() == Some(id)
        }
        _ => false,
    })
}
pub(super) fn handle(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let (start, end) = traces::window(input)?;
    let period = input
        .get("Period")
        .map(|v| {
            v.as_i64()
                .filter(|n| *n > 0)
                .ok_or_else(|| invalid("Period must be a positive integer"))
        })
        .transpose()?
        .unwrap_or(60);
    if let Some(forecast) = input.get("ForecastStatistics") {
        if !forecast.is_boolean() {
            return Err(invalid("ForecastStatistics must be boolean"));
        }
        if forecast == true {
            return Err(Error::unsupported("X-Ray fault forecasting"));
        }
    }
    let selector = parse(input.get("EntitySelectorExpression"))?;
    let service = matches!(selector, Selector::Service(_));
    let mut selection = input.clone();
    selection
        .as_object_mut()
        .expect("request")
        .remove("NextToken");
    let scope = json!([ctx.account, ctx.region, "time-series", selection]);
    let after = cursor(input, &scope)?
        .map(|v| v.as_i64().ok_or_else(|| invalid("Invalid NextToken")))
        .transpose()?;
    let (ids, old) = traces::selected(db, ctx, input, start, end)?;
    let mut buckets: BTreeMap<i64, graph::Counts> = BTreeMap::new();
    let mut old_buckets = BTreeSet::new();
    for id in ids {
        let nodes = traces::nodes(db, ctx, &id)?;
        let by_id = nodes
            .iter()
            .map(|n| (n.id.as_str(), n))
            .collect::<BTreeMap<_, _>>();
        for node in &nodes {
            if node.start < start || node.start >= end {
                continue;
            }
            let parent = by_id.get(node.parent.as_str());
            let selected = match &selector {
                Selector::Roots => parent.is_none(),
                Selector::Service(id) => matches(id, node, ctx),
                Selector::Edge(from, to) => {
                    parent.is_some_and(|p| matches(from, p, ctx)) && matches(to, node, ctx)
                }
            };
            if !selected {
                continue;
            }
            let timestamp = (node.start / period as f64).floor() * period as f64;
            if timestamp < i64::MIN as f64 || timestamp >= i64::MAX as f64 {
                return Err(invalid("Timestamp is outside supported range"));
            }
            let timestamp = timestamp as i64;
            if after.is_some_and(|after| timestamp <= after) {
                continue;
            }
            if old.contains(&id) {
                old_buckets.insert(timestamp);
            }
            buckets
                .entry(timestamp)
                .or_insert_with(graph::Counts::new)
                .add(node);
        }
    }
    let rows = buckets
        .iter()
        .take(100)
        .map(|(time, counts)| counts.series(*time, service))
        .collect::<Vec<_>>();
    let mut result = json!({"TimeSeriesServiceStatistics":rows,"ContainsOldGroupVersions":buckets.keys().take(100).any(|time|old_buckets.contains(time))});
    if buckets.len() > 100 {
        result["NextToken"] = token(&scope, &json!(buckets.keys().nth(99).expect("page")));
    }
    Ok(result)
}

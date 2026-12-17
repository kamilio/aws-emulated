use super::*;
use std::{collections::HashSet, sync::LazyLock};

pub(super) struct Stats {
    aggregates: Vec<Aggregate>,
    groups: Vec<Group>,
}
struct Aggregate {
    name: String,
    field: Option<String>,
    operation: Operation,
}
enum Operation {
    Count,
    Distinct,
    Latest,
    Average,
    Sum,
    Minimum,
    Maximum,
}
struct Group {
    name: String,
    bin_millis: Option<i64>,
}
impl Stats {
    pub(super) fn parse(source: &str) -> Result<Self, String> {
        static BY: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(?i)\s+by\s+").unwrap());
        static AGGREGATE: LazyLock<Regex> = LazyLock::new(|| {
            Regex::new(
            r"(?i)^(count|count_distinct|countDistinct|latest|avg|sum|min|max)\(\s*(\*|[@A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z0-9_]+)*)?\s*\)(?:\s+as\s+([@A-Za-z_][A-Za-z0-9_]*))?$"
        ).unwrap()
        });
        static BIN: LazyLock<Regex> =
            LazyLock::new(|| Regex::new(r"(?i)^bin\(\s*([0-9]+)\s*(ms|s|m|h)\s*\)$").unwrap());
        let (aggregate_text, group_text) = match BY.find(source) {
            Some(by) => (&source[..by.start()], Some(&source[by.end()..])),
            None => (source, None),
        };
        let mut names = HashSet::new();
        let mut aggregates = Vec::new();
        for token in aggregate_text.split(',').map(str::trim) {
            let matched = AGGREGATE
                .captures(token)
                .ok_or("Unsupported stats aggregate")?;
            let operation = match matched[1].to_ascii_lowercase().as_str() {
                "count" => Operation::Count,
                "latest" => Operation::Latest,
                "avg" => Operation::Average,
                "sum" => Operation::Sum,
                "min" => Operation::Minimum,
                "max" => Operation::Maximum,
                _ => Operation::Distinct,
            };
            let field = matched.get(2).map(|v| v.as_str()).filter(|v| *v != "*");
            if field.is_some_and(|v| !valid_field(v))
                || (field.is_none() && !matches!(operation, Operation::Count))
            {
                return Err("Invalid stats field".into());
            }
            let name = matched.get(3).map_or(token, |v| v.as_str());
            if !names.insert(name.to_owned()) {
                return Err("Duplicate stats output name".into());
            }
            aggregates.push(Aggregate {
                name: name.into(),
                field: field.map(str::to_owned),
                operation,
            });
        }
        let mut groups = Vec::new();
        if let Some(group_text) = group_text {
            for token in group_text.split(',').map(str::trim) {
                if !names.insert(token.to_owned()) {
                    return Err("Duplicate stats output name".into());
                }
                let bin_millis = if let Some(matched) = BIN.captures(token) {
                    let amount = matched[1].parse::<i64>().map_err(|_| "Invalid bin size")?;
                    if amount == 0 {
                        return Err("Bin size must be positive".into());
                    }
                    let (unit, cap) = match matched[2].to_ascii_lowercase().as_str() {
                        "ms" => (1, 1000),
                        "s" => (1000, 60),
                        "m" => (60_000, 60),
                        _ => (3_600_000, 24),
                    };
                    Some(amount.min(cap) * unit)
                } else if valid_field(token) {
                    None
                } else {
                    return Err("Unsupported stats grouping".into());
                };
                groups.push(Group {
                    name: token.into(),
                    bin_millis,
                });
            }
        }
        Ok(Self { aggregates, groups })
    }
    pub(super) fn output_name(&self, name: &str) -> bool {
        self.aggregates.iter().any(|v| v.name == name) || self.groups.iter().any(|v| v.name == name)
    }
    fn accumulators(&self) -> Vec<Accumulator> {
        self.aggregates
            .iter()
            .map(|v| match v.operation {
                Operation::Count => Accumulator::Count(0),
                Operation::Distinct => Accumulator::Distinct(HashSet::new()),
                Operation::Latest => Accumulator::Latest(None),
                Operation::Average | Operation::Sum | Operation::Minimum | Operation::Maximum => {
                    Accumulator::Numeric {
                        value: None,
                        count: 0,
                        average: matches!(v.operation, Operation::Average),
                    }
                }
            })
            .collect()
    }
    pub(super) fn consider(&self, row: &Row, parsed: &Value, results: &mut Groups) {
        results.matched += 1;
        let key: Vec<Option<String>> = self
            .groups
            .iter()
            .map(|group| match group.bin_millis {
                Some(size) => {
                    chrono::DateTime::from_timestamp_millis(row.timestamp.div_euclid(size) * size)
                        .map(|v| v.format("%Y-%m-%d %H:%M:%S%.3f").to_string())
                }
                None => row.resolve(parsed, &group.name),
            })
            .collect();
        let index = *results.index.entry(key.clone()).or_insert_with(|| {
            results.rows.push((key, self.accumulators()));
            results.rows.len() - 1
        });
        for (aggregate, accumulator) in self.aggregates.iter().zip(&mut results.rows[index].1) {
            let value = aggregate
                .field
                .as_ref()
                .and_then(|field| row.resolve(parsed, field));
            match accumulator {
                Accumulator::Count(count) => {
                    if aggregate.field.is_none() || value.is_some() {
                        *count += 1;
                    }
                }
                Accumulator::Distinct(distinct) => {
                    if let Some(value) = value {
                        distinct.insert(value);
                    }
                }
                Accumulator::Numeric {
                    value: current,
                    count,
                    ..
                } => {
                    if let Some(number) = value.and_then(|value| BigDecimal::from_str(&value).ok())
                    {
                        *count += 1;
                        *current = Some(match current.take() {
                            None => number,
                            Some(previous) => match aggregate.operation {
                                Operation::Minimum => previous.min(number),
                                Operation::Maximum => previous.max(number),
                                _ => previous + number,
                            },
                        });
                    }
                }
                Accumulator::Latest(latest) => {
                    if let Some(value) = value {
                        if latest
                            .as_ref()
                            .is_none_or(|(timestamp, _)| row.timestamp >= *timestamp)
                        {
                            *latest = Some((row.timestamp, value));
                        }
                    }
                }
            }
        }
    }
    pub(super) fn finish(
        &self,
        mut results: Groups,
        sort: Option<&(String, bool)>,
        limit: usize,
    ) -> (Vec<Vec<Value>>, usize) {
        if results.rows.is_empty() && self.groups.is_empty() {
            results.rows.push((Vec::new(), self.accumulators()));
        }
        let mut rows: Vec<Vec<String>> = results
            .rows
            .into_iter()
            .map(|(key, accumulators)| {
                accumulators
                    .into_iter()
                    .map(|value| match value {
                        Accumulator::Count(count) => count.to_string(),
                        Accumulator::Distinct(values) => values.len().to_string(),
                        Accumulator::Numeric {
                            value,
                            count,
                            average,
                        } => value
                            .map(|value| {
                                (if average {
                                    value / BigDecimal::from(count)
                                } else {
                                    value
                                })
                                .normalized()
                                .to_string()
                            })
                            .unwrap_or_default(),
                        Accumulator::Latest(value) => {
                            value.map(|(_, value)| value).unwrap_or_default()
                        }
                    })
                    .chain(key.into_iter().map(Option::unwrap_or_default))
                    .collect()
            })
            .collect();
        let names: Vec<_> = self
            .aggregates
            .iter()
            .map(|v| &v.name)
            .chain(self.groups.iter().map(|v| &v.name))
            .collect();
        if let Some((field, descending)) = sort {
            if let Some(index) = names.iter().position(|name| *name == field) {
                let numeric = self
                    .aggregates
                    .get(index)
                    .is_some_and(|v| !matches!(v.operation, Operation::Latest));
                rows.sort_by(|a, b| {
                    let order = if numeric {
                        BigDecimal::from_str(&a[index])
                            .ok()
                            .cmp(&BigDecimal::from_str(&b[index]).ok())
                    } else {
                        a[index].cmp(&b[index])
                    };
                    if *descending { order.reverse() } else { order }
                });
            }
        }
        rows.truncate(limit);
        (
            rows.into_iter()
                .map(|row| {
                    names
                        .iter()
                        .zip(row)
                        .map(|(name, value)| json!({"field":name,"value":value}))
                        .collect()
                })
                .collect(),
            results.matched,
        )
    }
}

// Preserve first-encounter group order and distinguish absent keys from empty strings.
// Exact distinct counts retain their values; output limits must not truncate the input scan.
#[derive(Default)]
pub(super) struct Groups {
    index: HashMap<Vec<Option<String>>, usize>,
    rows: Vec<(Vec<Option<String>>, Vec<Accumulator>)>,
    matched: usize,
}
enum Accumulator {
    Count(u64),
    Distinct(HashSet<String>),
    Latest(Option<(i64, String)>),
    Numeric {
        value: Option<BigDecimal>,
        count: u64,
        average: bool,
    },
}

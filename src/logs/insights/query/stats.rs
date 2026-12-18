use super::*;
use std::{collections::HashSet, sync::LazyLock};

pub(super) struct Stats {
    aggregates: Vec<Aggregate>,
    groups: Vec<Group>,
    computed: Vec<(String, Expression)>,
    pub(super) display: Option<Vec<String>>,
    pub(super) filters: Vec<Vec<Comparison>>,
}
pub(super) struct Aggregate {
    hidden: bool,
    name: String,
    field: Option<String>,
    operation: Operation,
}
enum Operation {
    Count,
    Distinct,
    Latest,
    Earliest,
    First,
    Last,
    Percentile(f64),
    Variance,
    Stddev,
    Values,
    Top(usize),
    Average,
    Sum,
    Minimum,
    Maximum,
}
struct Group {
    name: String,
    field: String,
    bin_millis: Option<i64>,
    ceil: bool,
}
fn terms(source: &str) -> impl Iterator<Item = &str> {
    let mut depth = 0i32;
    source
        .split(move |c| {
            match c {
                '(' => depth += 1,
                ')' => depth -= 1,
                _ => {}
            }
            c == ',' && depth == 0
        })
        .map(str::trim)
}

fn millis(value: &str) -> Option<i64> {
    chrono::NaiveDateTime::parse_from_str(value, "%Y-%m-%d %H:%M:%S%.3f")
        .ok()
        .map(|t| t.and_utc().timestamp_millis())
}

impl Aggregate {
    pub(super) fn operand(token: &str) -> Result<Self, String> {
        let mut aggregate = Self::parse(token, "")?;
        if matches!(aggregate.operation, Operation::Top(_) | Operation::Values) {
            return Err("Expected scalar aggregate".into());
        }
        aggregate.hidden = true;
        Ok(aggregate)
    }

    fn parse(token: &str, name: &str) -> Result<Self, String> {
        static AGGREGATE: LazyLock<Regex> = LazyLock::new(|| {
            Regex::new(
            r"(?i)^([a-z_]+)\(\s*(?:([0-9]+)\s*,\s*)?(\*|[@A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z0-9_]+)*)?\s*(?:,\s*([0-9]+(?:\.[0-9]+)?)\s*)?\)$"
        ).unwrap()
        });
        let matched = AGGREGATE
            .captures(token)
            .ok_or("Unsupported stats aggregate")?;
        let function = matched[1].to_ascii_lowercase();
        if (function == "topk") != matched.get(2).is_some()
            || (function == "pct") != matched.get(4).is_some()
        {
            return Err("Invalid stats arguments".into());
        }
        let operation = match function.as_str() {
            "count_distinct" | "countdistinct" => Operation::Distinct,
            "earliest" => Operation::Earliest,
            "sortsfirst" => Operation::First,
            "sortslast" => Operation::Last,
            "variance" => Operation::Variance,
            "stddev" => Operation::Stddev,
            "values" | "collect_values" => Operation::Values,
            "topk" => Operation::Top(
                matched[2]
                    .parse::<usize>()
                    .ok()
                    .filter(|k| (1..=10000).contains(k))
                    .ok_or("Invalid topk size")?,
            ),
            "pct" => Operation::Percentile(
                matched[4]
                    .parse::<f64>()
                    .ok()
                    .filter(|p| (0.0..=100.0).contains(p))
                    .ok_or("Invalid percentile")?,
            ),
            "count" => Operation::Count,
            "latest" => Operation::Latest,
            "avg" => Operation::Average,
            "sum" => Operation::Sum,
            "min" => Operation::Minimum,
            "max" => Operation::Maximum,
            _ => return Err("Unsupported stats aggregate".into()),
        };
        let field = matched.get(3).map(|v| v.as_str()).filter(|v| *v != "*");
        if field.is_some_and(|v| !valid_field(v))
            || (field.is_none() && !matches!(operation, Operation::Count))
        {
            return Err("Invalid stats field".into());
        }
        Ok(Self {
            name: name.into(),
            field: field.map(str::to_owned),
            operation,
            hidden: false,
        })
    }
}

impl Stats {
    pub(super) fn parse(source: &str) -> Result<Self, String> {
        static BY: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(?i)\s+by\s+").unwrap());
        static BIN: LazyLock<Regex> = LazyLock::new(|| {
            Regex::new(
            r"(?i)^(?:bin\(|(dateceil|datefloor)\(\s*([@a-z_][a-z0-9_.]*)\s*,)\s*([0-9]+)\s*(ms|s|m|h)\s*\)$"
        ).unwrap()
        });
        static ALIAS: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(?i)\s+as\s+").unwrap());
        let (aggregate_text, group_text) = match BY.find(source) {
            Some(by) => (&source[..by.start()], Some(&source[by.end()..])),
            None => (source, None),
        };
        let mut names = HashSet::new();
        let mut aggregates = Vec::new();
        let mut computed = Vec::new();
        for token in terms(aggregate_text) {
            let (formula, name) = alias(token)?;
            if !names.insert(name.to_owned()) {
                return Err("Duplicate stats output name".into());
            }
            if let Ok(aggregate) = Aggregate::parse(formula, name) {
                aggregates.push(aggregate);
                continue;
            }
            let first = aggregates.len();
            let expression = Expression::parse(formula, Some(&mut aggregates))?;
            if first == aggregates.len() {
                return Err("Expected aggregate function".into());
            }
            computed.push((name.to_owned(), expression));
        }
        if (aggregates.len() != 1 || group_text.is_some())
            && aggregates
                .iter()
                .any(|a| matches!(a.operation, Operation::Top(_)))
        {
            return Err("topk must be the only aggregate and cannot group results".into());
        }
        let mut groups = Vec::new();
        if let Some(group_text) = group_text {
            for term in terms(group_text) {
                let (token, name) = if let Some(alias) = ALIAS.find(term) {
                    let name = &term[alias.end()..];
                    if !valid_field(name) {
                        return Err("Invalid group alias".into());
                    }
                    (&term[..alias.start()], name)
                } else {
                    (term, term)
                };
                if !names.insert(name.to_owned()) {
                    return Err("Duplicate stats output name".into());
                }
                let mut field = token;
                let mut ceil = false;
                let bin_millis = if let Some(matched) = BIN.captures(token) {
                    field = matched.get(2).map_or("@timestamp", |m| m.as_str());
                    if !valid_field(field) {
                        return Err("Invalid time field".into());
                    }
                    ceil = matched
                        .get(1)
                        .is_some_and(|m| m.as_str().eq_ignore_ascii_case("dateceil"));
                    let amount = matched[3].parse::<i64>().map_err(|_| "Invalid bin size")?;
                    if amount == 0 {
                        return Err("Bin size must be positive".into());
                    }
                    let (unit, cap) = match matched[4].to_ascii_lowercase().as_str() {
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
                    name: name.into(),
                    field: field.into(),
                    ceil,
                    bin_millis,
                });
            }
        }
        Ok(Self {
            aggregates,
            groups,
            computed,
            display: None,
            filters: Vec::new(),
        })
    }
    pub(super) fn output_name(&self, name: &str) -> bool {
        self.aggregates.iter().any(|v| !v.hidden && v.name == name)
            || self.groups.iter().any(|v| v.name == name)
            || self.computed.iter().any(|(field, _)| field == name)
    }
    pub(super) fn compute(&mut self, name: &str, expression: Expression) -> Result<(), String> {
        expression.validate(&|field| self.output_name(field))?;
        if self.output_name(name) {
            return Err("Duplicate stats field".into());
        }
        self.computed.push((name.into(), expression));
        Ok(())
    }
    pub(super) fn validate_inputs(&self, previous: &Stats) -> Result<(), String> {
        let fields = self
            .aggregates
            .iter()
            .filter_map(|a| a.field.as_deref())
            .chain(self.groups.iter().map(|g| g.field.as_str()));
        for field in fields {
            if !previous.output_name(field) {
                return Err(format!(
                    "Invalid stats stage order: {field} unavailable after stats"
                ));
            }
        }
        Ok(())
    }
    fn accumulators(&self) -> Vec<Accumulator> {
        self.aggregates
            .iter()
            .map(|v| match v.operation {
                Operation::Count => Accumulator::Count(0),
                Operation::Distinct => Accumulator::Distinct(HashSet::new()),
                Operation::Latest | Operation::Earliest | Operation::First | Operation::Last => {
                    Accumulator::Selected(None)
                }
                Operation::Percentile(p) => Accumulator::Percentile(p, Vec::new()),
                Operation::Variance | Operation::Stddev => Accumulator::Moments {
                    sum: BigDecimal::default(),
                    squares: BigDecimal::default(),
                    count: 0,
                    root: matches!(v.operation, Operation::Stddev),
                },
                Operation::Top(k) => Accumulator::Top(k, HashMap::new()),
                Operation::Values => Accumulator::Values(HashSet::new()),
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
    pub(super) fn consider(
        &self,
        timestamp: Option<i64>,
        resolve: impl Fn(&str) -> Option<String>,
        results: &mut Groups,
    ) {
        results.matched += 1;
        let key: Vec<Option<String>> = self
            .groups
            .iter()
            .map(|group| match group.bin_millis {
                Some(size) => {
                    let time = if group.field == "@timestamp" {
                        timestamp?
                    } else {
                        millis(&resolve(&group.field)?)?
                    };
                    let floor = time.div_euclid(size) * size;
                    let rounded = if group.ceil && time != floor {
                        floor + size
                    } else {
                        floor
                    };
                    chrono::DateTime::from_timestamp_millis(rounded)
                        .map(|v| v.format("%Y-%m-%d %H:%M:%S%.3f").to_string())
                }
                None => resolve(&group.field),
            })
            .collect();
        let timestamp = timestamp.unwrap_or_default();
        let index = *results.index.entry(key.clone()).or_insert_with(|| {
            results.rows.push((key, self.accumulators()));
            results.rows.len() - 1
        });
        for (aggregate, accumulator) in self.aggregates.iter().zip(&mut results.rows[index].1) {
            let value = aggregate.field.as_ref().and_then(|field| resolve(field));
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
                Accumulator::Selected(selected) => {
                    if let Some(value) = value {
                        if selected.as_ref().is_none_or(|(time, previous)| {
                            match aggregate.operation {
                                Operation::Earliest => timestamp < *time,
                                Operation::First => natural_order(&value, previous).is_lt(),
                                Operation::Last => natural_order(&value, previous).is_gt(),
                                _ => timestamp >= *time,
                            }
                        }) {
                            *selected = Some((timestamp, value));
                        }
                    }
                }
                Accumulator::Percentile(_, numbers) => {
                    if let Some(n) = value.and_then(|v| BigDecimal::from_str(&v).ok()) {
                        numbers.push(n);
                    }
                }
                Accumulator::Moments {
                    sum,
                    squares,
                    count,
                    ..
                } => {
                    if let Some(n) = value.and_then(|v| BigDecimal::from_str(&v).ok()) {
                        *squares += &n * &n;
                        *sum += n;
                        *count += 1;
                    }
                }
                Accumulator::Top(_, frequencies) => {
                    if let Some(value) = value {
                        *frequencies.entry(value).or_default() += 1;
                    }
                }
                Accumulator::Values(values) => {
                    if let Some(value) = value {
                        values.insert(value);
                    }
                }
            }
        }
    }
    pub(super) fn finish(
        &self,
        mut results: Groups,
        remaining: &[Stats],
        sort: Option<&(String, bool)>,
        limit: usize,
    ) -> (Vec<Vec<Value>>, usize) {
        if results.rows.is_empty() && self.groups.is_empty() {
            results.rows.push((Vec::new(), self.accumulators()));
        }
        let rows = results.rows.into_iter().map(|(key, accumulators)| {
            accumulators
                .into_iter()
                .map(|value| {
                    Some(match value {
                        Accumulator::Count(count) => count.to_string(),
                        Accumulator::Distinct(values) => values.len().to_string(),
                        Accumulator::Numeric {
                            value,
                            count,
                            average,
                        } => value.map(|value| {
                            (if average {
                                value / BigDecimal::from(count)
                            } else {
                                value
                            })
                            .normalized()
                            .to_string()
                        })?,
                        Accumulator::Percentile(p, mut numbers) => {
                            if numbers.is_empty() {
                                return None;
                            }
                            // Nearest rank, with pct(0) selecting the minimum.
                            let rank = (p * numbers.len() as f64 / 100.0).ceil() as usize;
                            numbers
                                .select_nth_unstable(rank.saturating_sub(1))
                                .1
                                .normalized()
                                .to_string()
                        }
                        Accumulator::Moments {
                            sum,
                            squares,
                            count,
                            root,
                        } => {
                            if count == 0 {
                                return None;
                            }
                            let n = BigDecimal::from(count);
                            let variance = (squares * &n - &sum * &sum) / (&n * &n);
                            if root {
                                variance.sqrt().unwrap_or_default()
                            } else {
                                variance
                            }
                            .normalized()
                            .to_string()
                        }
                        Accumulator::Values(values) => {
                            let mut values: Vec<_> = values.into_iter().collect();
                            values.sort_unstable();
                            json!(values).to_string()
                        }
                        Accumulator::Top(k, frequencies) => {
                            let mut ranked: Vec<_> = frequencies
                                .into_iter()
                                .map(|(v, n)| (std::cmp::Reverse(n), v))
                                .collect();
                            if ranked.len() > k {
                                ranked.select_nth_unstable(k);
                                ranked.truncate(k);
                            }
                            ranked.sort_unstable();
                            json!(ranked.into_iter().map(|(_, v)| v).collect::<Vec<_>>())
                                .to_string()
                        }
                        Accumulator::Selected(value) => value?.1,
                    })
                })
                .chain(key)
                .collect::<Vec<_>>()
        });
        let names: Vec<_> = self
            .aggregates
            .iter()
            .map(|v| &v.name)
            .chain(self.groups.iter().map(|v| &v.name))
            .chain(self.computed.iter().map(|(name, _)| name))
            .collect();
        let resolve = |row: &[Option<String>], field: &str| {
            let index = names.iter().position(|name| *name == field)?;
            row[index].clone()
        };
        let rows = rows
            .map(|mut row| {
                for (_, expr) in &self.computed {
                    row.push(expr.evaluate(&row, &|field| resolve(&row, field)));
                }
                row
            })
            .filter(|row| {
                self.filters
                    .iter()
                    .all(|any| any.iter().any(|c| c.matches(resolve(row, &c.field))))
            });
        if let Some((next, rest)) = remaining.split_first() {
            let mut groups = Groups::default();
            for row in rows {
                let time = resolve(&row, "@timestamp").as_deref().and_then(millis);
                next.consider(time, |field| resolve(&row, field), &mut groups);
            }
            let (output, _) = next.finish(groups, rest, sort, limit);
            return (output, results.matched);
        }
        let mut rows: Vec<Vec<String>> = rows
            .map(|row| row.into_iter().map(Option::unwrap_or_default).collect())
            .collect();
        if let Some((field, descending)) = sort {
            if let Some(index) = names.iter().position(|name| *name == field) {
                let numeric = index >= self.aggregates.len() + self.groups.len()
                    || self.aggregates.get(index).is_some_and(|v| {
                        !matches!(
                            v.operation,
                            Operation::Latest
                                | Operation::Earliest
                                | Operation::First
                                | Operation::Last
                                | Operation::Values
                                | Operation::Top(_)
                        )
                    });
                rows.sort_by(|a, b| {
                    let order = if numeric {
                        BigDecimal::from_str(&a[index])
                            .ok()
                            .cmp(&BigDecimal::from_str(&b[index]).ok())
                    } else {
                        natural_order(&a[index], &b[index])
                    };
                    if *descending { order.reverse() } else { order }
                });
            }
        }
        rows.truncate(limit);
        let columns: Vec<usize> = match &self.display {
            Some(display) => display
                .iter()
                .filter_map(|field| names.iter().position(|v| *v == field))
                .collect(),
            None => (0..names.len())
                .filter(|&i| !self.aggregates.get(i).is_some_and(|a| a.hidden))
                .collect(),
        };
        (
            rows.into_iter()
                .map(|row| {
                    columns
                        .iter()
                        .map(|&i| json!({"field":names[i],"value":row[i]}))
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
    Selected(Option<(i64, String)>),
    Percentile(f64, Vec<BigDecimal>),
    Moments {
        sum: BigDecimal,
        squares: BigDecimal,
        count: u64,
        root: bool,
    },
    Top(usize, HashMap<String, usize>),
    Values(HashSet<String>),
    Numeric {
        value: Option<BigDecimal>,
        count: u64,
        average: bool,
    },
}

//! Snapshot-backed exact and longest-prefix enrichment indexes.
use super::*;
use ipnet::IpNet;
use std::{net::IpAddr, sync::Arc};

pub(super) struct Lookup {
    table: String,
    matches: Vec<(String, String)>,
    outputs: Vec<(String, String)>,
    new_only: bool,
    cidr: bool,
    index: Option<Index>,
}
struct Index {
    rows: Arc<Vec<Vec<String>>>,
    columns: Vec<usize>,
    outputs: Vec<usize>,
    exact: HashMap<Vec<String>, usize>,
    networks: HashMap<IpNet, usize>,
}
fn mappings(source: &str) -> Result<Vec<(String, String)>, String> {
    source
        .split(',')
        .map(|part| {
            let fields: Vec<_> = part.split_whitespace().collect();
            let (column, field) = match fields.as_slice() {
                [field] => (*field, *field),
                [column, alias, field] if alias.eq_ignore_ascii_case("as") => (*column, *field),
                _ => return Err("Invalid lookup field mapping".into()),
            };
            if !valid_field(column) || !valid_field(field) {
                return Err("Invalid lookup field".into());
            }
            Ok((column.to_owned(), field.to_owned()))
        })
        .collect()
}
impl Lookup {
    pub(super) fn parse(source: &str, cidr: bool) -> Result<Self, String> {
        let (table, rest) = source
            .split_once(char::is_whitespace)
            .ok_or("lookup requires a table and match fields")?;
        if table.is_empty()
            || !table
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_')
        {
            return Err("Invalid lookup table name".into());
        }
        let tokens: Vec<_> = rest.split_whitespace().collect();
        let mode = tokens
            .iter()
            .position(|word| {
                word.eq_ignore_ascii_case("OUTPUT") || word.eq_ignore_ascii_case("OUTPUTNEW")
            })
            .ok_or("lookup requires OUTPUT or OUTPUTNEW")?;
        let mut matches = mappings(&tokens[..mode].join(" "))?;
        if cidr {
            if matches.len() != 1 {
                return Err("cidrlookup requires one IP field".into());
            }
            // Unlike lookup, CIDR's AS maps the event field to the table column.
            matches[0] = (matches[0].1.clone(), matches[0].0.clone());
        }
        let outputs = mappings(&tokens[mode + 1..].join(" "))?;
        if outputs.iter().any(|(_, field)| field.starts_with('@')) {
            return Err("Lookup cannot overwrite generated @ fields locally".into());
        }
        Ok(Self {
            table: table.to_owned(),
            matches,
            outputs,
            new_only: tokens[mode].eq_ignore_ascii_case("OUTPUTNEW"),
            cidr,
            index: None,
        })
    }
    pub(super) fn table(&self) -> &str {
        &self.table
    }
    pub(super) fn output_fields(&self) -> impl Iterator<Item = &String> {
        self.outputs.iter().map(|(_, field)| field)
    }
    pub(super) fn bind(
        &mut self,
        columns: &[String],
        rows: Arc<Vec<Vec<String>>>,
        bytes: &mut usize,
    ) -> Result<(), String> {
        for (column, _) in self.matches.iter().chain(&self.outputs) {
            if !columns.iter().any(|value| value == column) {
                return Err(format!("Unknown lookup column {column} in {}", self.table));
            }
        }
        let mut index = Index {
            rows,
            columns: self
                .matches
                .iter()
                .map(|(name, _)| columns.iter().position(|column| column == name).unwrap())
                .collect(),
            outputs: self
                .outputs
                .iter()
                .map(|(name, _)| columns.iter().position(|column| column == name).unwrap())
                .collect(),
            exact: HashMap::new(),
            networks: HashMap::new(),
        };
        for (position, row) in index.rows.iter().enumerate() {
            *bytes = bytes.saturating_add(
                128 + index
                    .columns
                    .iter()
                    .map(|column| row[*column].len() + std::mem::size_of::<String>())
                    .sum::<usize>(),
            );
            if *bytes > 64 * 1024 * 1024 {
                return Err("Native lookup indexes exceed 64 MiB".into());
            }
            if self.cidr {
                let raw = row[index.columns[0]].as_str();
                let network = raw
                    .parse::<IpNet>()
                    .map_err(|_| format!("Invalid CIDR in lookup table {}", self.table))?
                    .trunc();
                index.networks.entry(network).or_insert(position);
            } else {
                let key = index
                    .columns
                    .iter()
                    .map(|column| row[*column].clone())
                    .collect();
                index.exact.entry(key).or_insert(position);
            }
        }
        self.index = Some(index);
        Ok(())
    }
    pub(super) fn bound(&self) -> bool {
        self.index.is_some()
    }
    pub(super) fn apply(&self, row: &Row, parsed: &mut Value) {
        let index = self.index.as_ref().expect("bound lookup snapshot");
        let position = if self.cidr {
            row.resolve(parsed, &self.matches[0].1)
                .and_then(|value| value.parse::<IpAddr>().ok())
                .and_then(|ip| {
                    let bits = if ip.is_ipv4() { 32 } else { 128 };
                    (0..=bits).rev().find_map(|prefix| {
                        index
                            .networks
                            .get(&IpNet::new(ip, prefix).expect("IP prefix range").trunc())
                            .copied()
                    })
                })
        } else {
            let key: Option<Vec<_>> = self
                .matches
                .iter()
                .map(|(_, field)| row.resolve(parsed, field))
                .collect();
            key.and_then(|key| index.exact.get(&key).copied())
        };
        for (output, (_, field)) in self.outputs.iter().enumerate() {
            if self.new_only
                && row
                    .resolve(parsed, field)
                    .is_some_and(|value| !value.is_empty())
            {
                continue;
            }
            let value = position
                .map(|position| Value::String(index.rows[position][index.outputs[output]].clone()));
            if self.new_only && value.is_none() {
                continue;
            }
            if !parsed.is_object() {
                *parsed = json!({});
            }
            let mut target = &mut *parsed;
            let mut parts = field.split('.').peekable();
            while let Some(part) = parts.next() {
                if !target.is_object() {
                    *target = json!({});
                }
                if parts.peek().is_none() {
                    target
                        .as_object_mut()
                        .unwrap()
                        .insert(part.to_owned(), value.unwrap_or(Value::Null));
                    break;
                }
                target = target
                    .as_object_mut()
                    .unwrap()
                    .entry(part)
                    .or_insert(Value::Null);
            }
        }
    }
}

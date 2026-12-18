use super::*;

pub(super) struct Expression(Vec<Term>);

enum Term {
    Slot(usize),
    Field(String),
    Length(String),
    Number(BigDecimal),
    Unary(&'static str),
    Binary(u8),
}

impl Expression {
    pub(super) fn parse(
        source: &str,
        aggregates: Option<&mut Vec<stats::Aggregate>>,
    ) -> Result<Self, String> {
        let mut parser = Parser {
            aggregates,
            rest: source,
            terms: Vec::new(),
        };
        parser.expression(0, 0)?;
        if !parser.rest.trim().is_empty() {
            return Err("Invalid field expression".into());
        }
        Ok(Self(parser.terms))
    }

    pub(super) fn validate(&self, available: &impl Fn(&str) -> bool) -> Result<(), String> {
        for term in &self.0 {
            if let Term::Field(field) | Term::Length(field) = term {
                if !available(field) {
                    return Err(format!("Unavailable field: {field}"));
                }
            }
        }
        Ok(())
    }

    pub(super) fn evaluate(
        &self,
        slots: &[Option<String>],
        resolve: &impl Fn(&str) -> Option<String>,
    ) -> Option<String> {
        if let [Term::Field(field)] = self.0.as_slice() {
            return resolve(field);
        }
        let mut values: Vec<BigDecimal> = Vec::new();
        for term in &self.0 {
            let value = match term {
                Term::Slot(index) => BigDecimal::from_str(slots[*index].as_deref()?).ok()?,
                Term::Field(field) => BigDecimal::from_str(&resolve(field)?).ok()?,
                Term::Length(field) => BigDecimal::from(resolve(field)?.chars().count() as u64),
                Term::Number(number) => number.clone(),
                Term::Unary(function) => {
                    let value = values.pop()?;
                    match *function {
                        "-" => -value,
                        "abs" => value.abs(),
                        "floor" => value.with_scale_round(0, bigdecimal::RoundingMode::Floor),
                        "ceil" => value.with_scale_round(0, bigdecimal::RoundingMode::Ceiling),
                        _ => return None,
                    }
                }
                Term::Binary(operator) => {
                    let right = values.pop()?;
                    let left = values.pop()?;
                    match operator {
                        b'+' => left + right,
                        b'-' => left - right,
                        b'*' => left * right,
                        b'/' | b'%' if right == BigDecimal::from(0) => return None,
                        b'/' => left / right,
                        b'%' => left % right,
                        _ => return None,
                    }
                }
            };
            values.push(value);
        }
        values.pop().map(|value| value.normalized().to_string())
    }
}

struct Parser<'a> {
    aggregates: Option<&'a mut Vec<stats::Aggregate>>,
    rest: &'a str,
    terms: Vec<Term>,
}

impl Parser<'_> {
    fn expression(&mut self, minimum: u8, depth: usize) -> Result<(), String> {
        if depth >= 64 {
            return Err("Field expression is nested too deeply".into());
        }
        self.rest = self.rest.trim_start();
        if self.take(b'-') {
            self.expression(3, depth + 1)?;
            self.terms.push(Term::Unary("-"));
        } else if self.take(b'(') {
            self.expression(0, depth + 1)?;
            self.close()?;
        } else if self
            .rest
            .starts_with(|c: char| c.is_ascii_digit() || c == '.')
        {
            let bytes = self.rest.as_bytes();
            let mut end = 0;
            while end < bytes.len() && (bytes[end].is_ascii_digit() || bytes[end] == b'.') {
                end += 1;
            }
            if bytes.get(end).is_some_and(|c| matches!(c, b'e' | b'E')) {
                end += 1;
                if bytes.get(end).is_some_and(|c| matches!(c, b'+' | b'-')) {
                    end += 1;
                }
                while end < bytes.len() && bytes[end].is_ascii_digit() {
                    end += 1;
                }
            }
            let number =
                BigDecimal::from_str(&self.rest[..end]).map_err(|_| "Invalid decimal literal")?;
            self.rest = &self.rest[end..];
            self.terms.push(Term::Number(number));
        } else {
            let end = self
                .rest
                .find(|c: char| !c.is_ascii_alphanumeric() && !matches!(c, '_' | '@' | '.'))
                .unwrap_or(self.rest.len());
            let start = self.rest;
            let name = &self.rest[..end];
            if !valid_field(name) {
                return Err("Invalid field expression".into());
            }
            self.rest = &self.rest[end..];
            if self.take(b'(') {
                let function = name.to_ascii_lowercase();
                if let Some(aggregates) = &mut self.aggregates
                    && !matches!(function.as_str(), "abs" | "floor" | "ceil")
                {
                    let end = start.find(')').ok_or("Unclosed aggregate")? + 1;
                    let aggregate = stats::Aggregate::operand(&start[..end])?;
                    self.terms.push(Term::Slot(aggregates.len()));
                    aggregates.push(aggregate);
                    self.rest = &start[end..];
                } else if name.eq_ignore_ascii_case("strlen") {
                    self.rest = self.rest.trim_start();
                    let end = self.rest.find(')').ok_or("Unclosed strlen expression")?;
                    let field = self.rest[..end].trim();
                    if !valid_field(field) {
                        return Err("strlen requires a field".into());
                    }
                    self.terms.push(Term::Length(field.into()));
                    self.rest = &self.rest[end + 1..];
                } else {
                    let function = match function.as_str() {
                        "abs" => "abs",
                        "floor" => "floor",
                        "ceil" => "ceil",
                        _ => return Err(format!("Unsupported function: {name}")),
                    };
                    self.expression(0, depth + 1)?;
                    self.close()?;
                    self.terms.push(Term::Unary(function));
                }
            } else {
                if self.aggregates.is_some() {
                    return Err("Expected aggregate function".into());
                }
                self.terms.push(Term::Field(name.into()));
            }
        }
        loop {
            self.rest = self.rest.trim_start();
            let Some(&operator) = self.rest.as_bytes().first() else {
                break;
            };
            let precedence = match operator {
                b'+' | b'-' => 1,
                b'*' | b'/' | b'%' => 2,
                _ => break,
            };
            if precedence < minimum {
                break;
            }
            self.rest = &self.rest[1..];
            self.expression(precedence + 1, depth + 1)?;
            self.terms.push(Term::Binary(operator));
        }
        Ok(())
    }

    fn take(&mut self, byte: u8) -> bool {
        self.rest = self.rest.trim_start();
        if self.rest.as_bytes().first() == Some(&byte) {
            self.rest = &self.rest[1..];
            true
        } else {
            false
        }
    }

    fn close(&mut self) -> Result<(), String> {
        if self.take(b')') {
            Ok(())
        } else {
            Err("Unclosed field expression".into())
        }
    }
}

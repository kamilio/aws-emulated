use super::*;

pub(super) enum Expression {
    Constant(bool),
    State(String, String),
    Not(Box<Self>),
    And(Box<Self>, Box<Self>),
    Or(Box<Self>, Box<Self>),
}
pub(super) struct Rule {
    pub expression: Expression,
    pub references: Vec<String>,
}
impl Expression {
    pub fn evaluate(&self, states: &impl Fn(&str) -> Option<String>) -> bool {
        match self {
            Self::Constant(v) => *v,
            Self::State(state, name) => states(name).as_ref() == Some(state),
            Self::Not(v) => !v.evaluate(states),
            Self::And(a, b) => a.evaluate(states) && b.evaluate(states),
            Self::Or(a, b) => a.evaluate(states) || b.evaluate(states),
        }
    }
    pub fn agreeing(
        &self,
        states: &impl Fn(&str) -> Option<String>,
        result: bool,
        names: &mut HashSet<String>,
    ) {
        match self {
            Self::State(_, name) if self.evaluate(states) == result => {
                names.insert(name.clone());
            }
            Self::Not(v) => v.agreeing(states, !result, names),
            Self::And(a, b) | Self::Or(a, b) => {
                a.agreeing(states, result, names);
                b.agreeing(states, result, names);
            }
            _ => {}
        }
    }
}
struct Parser<'a> {
    input: &'a str,
    elements: usize,
    references: Vec<String>,
}
fn invalid_rule(message: &str) -> Error {
    Error::new("ValidationError", message)
}
pub(super) fn parse(input: &str) -> Result<Rule, Error> {
    if input.trim().is_empty() || input.chars().count() > 10240 {
        return Err(invalid_rule("AlarmRule must contain 1 to 10240 characters"));
    }
    let mut parser = Parser {
        input,
        elements: 0,
        references: Vec::new(),
    };
    let expression = parser.or()?;
    if !parser.input.trim().is_empty() {
        return Err(invalid_rule("Invalid AlarmRule"));
    }
    Ok(Rule {
        expression,
        references: parser.references,
    })
}
impl Parser<'_> {
    fn word(&mut self, word: &str) -> bool {
        self.input = self.input.trim_start();
        if let Some(rest) = self.input.strip_prefix(word) {
            if !rest
                .chars()
                .next()
                .is_some_and(|c| c.is_alphanumeric() || c == '_')
            {
                self.input = rest;
                return true;
            }
        }
        false
    }
    fn character(&mut self, c: char) -> bool {
        self.input = self.input.trim_start();
        if let Some(rest) = self.input.strip_prefix(c) {
            self.input = rest;
            true
        } else {
            false
        }
    }
    fn require(&mut self, c: char) -> Result<(), Error> {
        if self.character(c) {
            Ok(())
        } else {
            Err(invalid_rule(&format!("Expected '{c}' in AlarmRule")))
        }
    }
    fn element(&mut self) -> Result<(), Error> {
        self.elements += 1;
        if self.elements > 500 {
            Err(invalid_rule(
                "AlarmRule exceeds 500 child alarms, booleans, and parentheses",
            ))
        } else {
            Ok(())
        }
    }
    fn or(&mut self) -> Result<Expression, Error> {
        let mut left = self.and()?;
        while self.word("OR") {
            left = Expression::Or(Box::new(left), Box::new(self.and()?));
        }
        Ok(left)
    }
    fn and(&mut self) -> Result<Expression, Error> {
        let mut left = self.atom()?;
        while self.word("AND") {
            left = Expression::And(Box::new(left), Box::new(self.atom()?));
        }
        Ok(left)
    }
    fn atom(&mut self) -> Result<Expression, Error> {
        let mut negate = false;
        while self.word("NOT") {
            negate = !negate;
        }
        let operand = self.primary()?;
        Ok(if negate {
            Expression::Not(Box::new(operand))
        } else {
            operand
        })
    }
    fn primary(&mut self) -> Result<Expression, Error> {
        self.element()?;
        if self.character('(') {
            let nested = self.or()?;
            self.require(')')?;
            self.element()?;
            return Ok(nested);
        }
        if self.word("TRUE") {
            return Ok(Expression::Constant(true));
        }
        if self.word("FALSE") {
            return Ok(Expression::Constant(false));
        }
        let state = STATES
            .into_iter()
            .find(|s| self.word(s))
            .ok_or_else(|| invalid_rule("Expected an alarm state, boolean, NOT, or parenthesis"))?;
        self.require('(')?;
        let name = if self.character('"') {
            let mut name = String::new();
            loop {
                let mut c = self
                    .input
                    .chars()
                    .next()
                    .ok_or_else(|| invalid_rule("Unterminated quoted alarm name"))?;
                self.input = &self.input[c.len_utf8()..];
                if c == '"' {
                    break;
                }
                if c == '\\' {
                    c = self
                        .input
                        .chars()
                        .next()
                        .filter(|c| matches!(c, '\\' | '"'))
                        .ok_or_else(|| invalid_rule("Invalid quoted alarm name escape"))?;
                    self.input = &self.input[c.len_utf8()..];
                }
                name.push(c);
            }
            name
        } else {
            let end = self
                .input
                .find(')')
                .ok_or_else(|| invalid_rule("Expected ')' in AlarmRule"))?;
            let name = self.input[..end].trim().to_owned();
            self.input = &self.input[end..];
            name
        };
        self.require(')')?;
        if name.is_empty() {
            return Err(invalid_rule("An alarm name or ARN is required"));
        }
        if !self.references.contains(&name) {
            self.references.push(name.clone());
        }
        Ok(Expression::State(state.to_owned(), name))
    }
}

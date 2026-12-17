use super::*;

#[derive(Clone, Debug, PartialEq)]
enum Token {
    Word(String),
    Name(String),
    String(String),
    Number(String),
    Mark(String),
}
impl Token {
    fn is(&self, word: &str) -> bool {
        matches!(self,Self::Word(v) if v.eq_ignore_ascii_case(word))
            || matches!(self,Self::Mark(v) if v==word)
    }
}
fn lex(source: &str) -> Result<Vec<Token>, Error> {
    if source.is_empty() || source.len() > 8192 {
        return Err(invalid("Statement must contain 1 to 8192 bytes"));
    }
    let mut chars = source.chars().peekable();
    let mut out = Vec::new();
    while let Some(c) = chars.next() {
        if c.is_whitespace() {
            continue;
        }
        if c == '\'' || c == '"' {
            let mut value = String::new();
            let mut closed = false;
            while let Some(next) = chars.next() {
                if next == c {
                    if chars.peek() == Some(&c) {
                        chars.next();
                        value.push(c);
                    } else {
                        closed = true;
                        break;
                    }
                } else {
                    value.push(next);
                }
            }
            if !closed {
                return Err(invalid("Unterminated quoted PartiQL value"));
            }
            out.push(if c == '\'' {
                Token::String(value)
            } else {
                Token::Name(value)
            });
        } else if c.is_ascii_digit() {
            let mut value = c.to_string();
            while chars
                .peek()
                .is_some_and(|c| c.is_ascii_digit() || matches!(c, '.' | 'e' | 'E'))
            {
                let next = chars.next().unwrap();
                value.push(next);
                if matches!(next, 'e' | 'E') && chars.peek().is_some_and(|c| matches!(c, '+' | '-'))
                {
                    value.push(chars.next().unwrap());
                }
            }
            out.push(Token::Number(value));
        } else if c.is_alphabetic() || c == '_' {
            let mut word = c.to_string();
            while chars
                .peek()
                .is_some_and(|c| c.is_alphanumeric() || *c == '_')
            {
                word.push(chars.next().unwrap());
            }
            out.push(Token::Word(word));
        } else if "?*{}[](),.:;=<>!+-".contains(c) {
            let mut mark = c.to_string();
            if chars.peek().is_some_and(|n| {
                matches!(
                    (c, *n),
                    ('<', '=') | ('>', '=') | ('!', '=') | ('<', '>') | ('<', '<') | ('>', '>')
                )
            }) {
                mark.push(chars.next().unwrap());
            }
            out.push(Token::Mark(mark));
        } else {
            return Err(invalid("Unsupported PartiQL token"));
        }
    }
    if out.last().is_some_and(|v| v.is(";")) {
        out.pop();
    }
    if out.iter().any(|v| v.is(";")) {
        return Err(invalid("Only one PartiQL statement is permitted"));
    }
    Ok(out)
}

pub(super) struct Bindings {
    pub args: Value,
}
impl Bindings {
    fn new() -> Self {
        Self {
            args: json!({"ExpressionAttributeNames":{},"ExpressionAttributeValues":{}}),
        }
    }
    pub fn name(&mut self, name: &str) -> String {
        let key = format!(
            "#n{}",
            self.args["ExpressionAttributeNames"]
                .as_object()
                .unwrap()
                .len()
        );
        self.args["ExpressionAttributeNames"][&key] = json!(name);
        key
    }
    pub fn value(&mut self, mut value: Value) -> Result<String, Error> {
        values::attribute(&mut value, 0)?;
        let key = format!(
            ":v{}",
            self.args["ExpressionAttributeValues"]
                .as_object()
                .unwrap()
                .len()
        );
        self.args["ExpressionAttributeValues"][&key] = value;
        Ok(key)
    }
    fn path(&mut self, path: &[Part]) -> String {
        let mut result = String::new();
        for part in path {
            match part {
                Part::Name(name) => {
                    if !result.is_empty() {
                        result.push('.');
                    }
                    result.push_str(&self.name(name));
                }
                Part::Index(index) => result.push_str(&format!("[{index}]")),
            }
        }
        result
    }
    fn operand(&mut self, operand: &Operand) -> Result<String, Error> {
        Ok(match operand {
            Operand::Path(path) => self.path(path),
            Operand::Literal(value) => self.value(value.clone())?,
            Operand::Size(path) => format!("size({})", self.path(path)),
        })
    }
    pub fn condition(&mut self, c: &Condition) -> Result<String, Error> {
        Ok(match c {
            Condition::And(a, b) => format!("({} AND {})", self.condition(a)?, self.condition(b)?),
            Condition::Or(a, b) => format!("({} OR {})", self.condition(a)?, self.condition(b)?),
            Condition::Not(a) => format!("NOT ({})", self.condition(a)?),
            Condition::Compare(a, op, b) => {
                if op == "=" && matches!(a, Operand::Literal(_)) && matches!(b, Operand::Path(_)) {
                    format!("{} = {}", self.operand(b)?, self.operand(a)?)
                } else {
                    format!("{} {op} {}", self.operand(a)?, self.operand(b)?)
                }
            }
            Condition::Between(a, b, c) => format!(
                "{} BETWEEN {} AND {}",
                self.operand(a)?,
                self.operand(b)?,
                self.operand(c)?
            ),
            Condition::In(a, values) => format!(
                "{} IN ({})",
                self.operand(a)?,
                values
                    .iter()
                    .map(|v| self.operand(v))
                    .collect::<Result<Vec<_>, _>>()?
                    .join(",")
            ),
            Condition::Function(name, args) => format!(
                "{name}({})",
                args.iter()
                    .map(|v| self.operand(v))
                    .collect::<Result<Vec<_>, _>>()?
                    .join(",")
            ),
        })
    }
    pub fn prune(&mut self) -> Result<(), Error> {
        let mut used = BTreeSet::new();
        for field in [
            "ConditionExpression",
            "FilterExpression",
            "KeyConditionExpression",
            "UpdateExpression",
            "ProjectionExpression",
        ] {
            if let Some(source) = self.args[field].as_str() {
                let mut parser = expressions::Parser::new(source, &self.args)?;
                while parser.peek().is_some() {
                    used.insert(parser.take()?);
                }
            }
        }
        for field in ["ExpressionAttributeNames", "ExpressionAttributeValues"] {
            self.args[field]
                .as_object_mut()
                .unwrap()
                .retain(|key, _| used.contains(key));
            if self.args[field].as_object().unwrap().is_empty() {
                self.args.as_object_mut().unwrap().remove(field);
            }
        }
        Ok(())
    }
}
struct Parser {
    tokens: Vec<Token>,
    position: usize,
    parameters: Vec<Value>,
    parameter: usize,
    bindings: Bindings,
}
impl Parser {
    fn accept(&mut self, word: &str) -> bool {
        if self.tokens.get(self.position).is_some_and(|v| v.is(word)) {
            self.position += 1;
            true
        } else {
            false
        }
    }
    fn expect(&mut self, word: &str) -> Result<(), Error> {
        if self.accept(word) {
            Ok(())
        } else {
            Err(invalid(format!("Expected {word} in PartiQL statement")))
        }
    }
    fn take(&mut self) -> Result<Token, Error> {
        let token = self
            .tokens
            .get(self.position)
            .cloned()
            .ok_or_else(|| invalid("Incomplete PartiQL statement"))?;
        self.position += 1;
        Ok(token)
    }
    fn name(&mut self) -> Result<String, Error> {
        match self.take()? {
            Token::Word(v) | Token::Name(v) => Ok(v),
            _ => Err(invalid("Expected an identifier")),
        }
    }
    fn literal(&mut self, depth: usize) -> Result<Value, Error> {
        if depth > 32 {
            return Err(invalid("PartiQL document nesting exceeds 32 levels"));
        }
        let value = match self.take()? {
            Token::String(v) => json!({"S":v}),
            Token::Number(v) => json!({"N":v}),
            Token::Word(v) if v.eq_ignore_ascii_case("true") || v.eq_ignore_ascii_case("false") => {
                json!({"BOOL":v.eq_ignore_ascii_case("true")})
            }
            Token::Word(v) if v.eq_ignore_ascii_case("null") => json!({"NULL":true}),
            Token::Mark(v) if v == "?" => {
                let value = self
                    .parameters
                    .get(self.parameter)
                    .cloned()
                    .ok_or_else(|| invalid("Not enough PartiQL parameters"))?;
                self.parameter += 1;
                value
            }
            Token::Mark(v) if v == "-" || v == "+" => {
                let Token::Number(number) = self.take()? else {
                    return Err(invalid("Expected a number after sign"));
                };
                json!({"N":format!("{}{number}",if v=="-"{"-"}else{""})})
            }
            Token::Mark(v) if v == "{" => {
                let mut map = Map::new();
                if !self.accept("}") {
                    loop {
                        let name = match self.take()? {
                            Token::String(v) | Token::Name(v) | Token::Word(v) => v,
                            _ => return Err(invalid("Expected document attribute name")),
                        };
                        self.expect(":")?;
                        if map.insert(name, self.literal(depth + 1)?).is_some() {
                            return Err(invalid("Duplicate document attribute"));
                        }
                        if self.accept("}") {
                            break;
                        }
                        self.expect(",")?;
                    }
                }
                json!({"M":map})
            }
            Token::Mark(v) if v == "[" || v == "<<" => {
                let end = if v == "[" { "]" } else { ">>" };
                let mut entries = Vec::new();
                if !self.accept(end) {
                    loop {
                        entries.push(self.literal(depth + 1)?);
                        if self.accept(end) {
                            break;
                        }
                        self.expect(",")?;
                    }
                }
                if v == "[" {
                    json!({"L":entries})
                } else {
                    let kind = entries
                        .first()
                        .and_then(Value::as_object)
                        .and_then(|v| v.keys().next())
                        .filter(|k| matches!(k.as_str(), "S" | "N" | "B"))
                        .ok_or_else(|| invalid("Sets require string, number or binary elements"))?
                        .clone();
                    if entries.iter().any(|v| v.get(&kind).is_none()) {
                        return Err(invalid("Set elements must have the same type"));
                    }
                    json!({format!("{kind}S"):entries.into_iter().map(|v|v[&kind].clone()).collect::<Vec<_>>()})
                }
            }
            _ => return Err(invalid("Expected PartiQL literal or parameter")),
        };
        Ok(value)
    }
    fn expression(&mut self, end: usize) -> Result<String, Error> {
        let mut out = Vec::new();
        let mut index = false;
        let mut in_list = false;
        while self.position < end {
            let token = self.tokens[self.position].clone();
            match token {
                Token::Mark(ref v)
                    if matches!(v.as_str(), "-" | "+")
                        && self
                            .tokens
                            .get(self.position + 1)
                            .is_some_and(|v| matches!(v, Token::Number(_)))
                        && out.last().is_none_or(|v: &String| {
                            matches!(
                                v.as_str(),
                                "=" | "<>"
                                    | "<"
                                    | "<="
                                    | ">"
                                    | ">="
                                    | "("
                                    | ","
                                    | "AND"
                                    | "BETWEEN"
                            )
                        }) =>
                {
                    let value = self.literal(0)?;
                    out.push(self.bindings.value(value)?);
                }
                Token::Word(ref v) if v.eq_ignore_ascii_case("IS") => {
                    self.position += 1;
                    let not = self.accept("NOT");
                    let start = out
                        .iter()
                        .rposition(|v: &String| {
                            !(v.starts_with('#')
                                || v.chars().all(|c| c.is_ascii_digit())
                                || matches!(v.as_str(), "." | "[" | "]"))
                        })
                        .map(|i| i + 1)
                        .unwrap_or(0);
                    if start == out.len() {
                        return Err(invalid("IS requires a document path"));
                    }
                    let path = out.split_off(start).join(" ");
                    if self.accept("MISSING") {
                        out.push(format!(
                            "{}({path})",
                            if not {
                                "attribute_exists"
                            } else {
                                "attribute_not_exists"
                            }
                        ));
                    } else if self.accept("NULL") {
                        let value = self.bindings.value(json!({"S":"NULL"}))?;
                        out.push(if not {
                            format!(
                                "(attribute_exists({path}) AND NOT attribute_type({path},{value}))"
                            )
                        } else {
                            format!("attribute_type({path},{value})")
                        });
                    } else {
                        return Err(invalid("IS supports NULL and MISSING"));
                    }
                }
                Token::String(_) | Token::Number(_) => {
                    if index {
                        let Token::Number(v) = self.take()? else {
                            return Err(invalid("List indexes must be integers"));
                        };
                        out.push(v);
                    } else {
                        let v = self.literal(0)?;
                        out.push(self.bindings.value(v)?);
                    }
                }
                Token::Word(ref v)
                    if matches!(v.to_ascii_uppercase().as_str(), "TRUE" | "FALSE" | "NULL") =>
                {
                    let v = self.literal(0)?;
                    out.push(self.bindings.value(v)?);
                }
                Token::Mark(ref v) if matches!(v.as_str(), "?" | "{" | "<<") => {
                    let v = self.literal(0)?;
                    out.push(self.bindings.value(v)?);
                }
                Token::Mark(ref v) if v == "[" => {
                    if out.last().is_some_and(|v| v == "IN") {
                        self.position += 1;
                        out.push("(".into());
                        in_list = true;
                    } else if self.position > 0
                        && matches!(
                            &self.tokens[self.position - 1],
                            Token::Word(_) | Token::Name(_)
                        )
                    {
                        self.position += 1;
                        out.push("[".into());
                        index = true;
                    } else {
                        let v = self.literal(0)?;
                        out.push(self.bindings.value(v)?);
                    }
                }
                Token::Mark(ref v) if v == "]" => {
                    self.position += 1;
                    if index {
                        out.push("]".into());
                        index = false;
                    } else if in_list {
                        out.push(")".into());
                        in_list = false;
                    } else {
                        return Err(invalid("Unexpected closing bracket"));
                    }
                }
                Token::Name(v) => {
                    self.position += 1;
                    out.push(self.bindings.name(&v));
                }
                Token::Word(v) => {
                    self.position += 1;
                    let upper = v.to_ascii_uppercase();
                    if matches!(
                        upper.as_str(),
                        "AND"
                            | "OR"
                            | "NOT"
                            | "BETWEEN"
                            | "IN"
                            | "SET"
                            | "REMOVE"
                            | "ADD"
                            | "DELETE"
                    ) {
                        out.push(upper);
                    } else if self.tokens.get(self.position).is_some_and(|v| v.is("(")) {
                        out.push(v.to_ascii_lowercase());
                    } else {
                        out.push(self.bindings.name(&v));
                    }
                }
                Token::Mark(v) => {
                    self.position += 1;
                    out.push(if v == "!=" { "<>".into() } else { v });
                }
            }
        }
        Ok(out.join(" "))
    }
    fn boundary(&self, words: &[&str]) -> usize {
        let mut depth = 0;
        for i in self.position..self.tokens.len() {
            let token = &self.tokens[i];
            if depth == 0 && words.iter().any(|word| token.is(word)) {
                return i;
            }
            if token.is("(") || token.is("[") || token.is("{") || token.is("<<") {
                depth += 1;
            }
            if token.is(")") || token.is("]") || token.is("}") || token.is(">>") {
                depth -= 1;
            }
        }
        self.tokens.len()
    }
}
pub(super) fn compile(input: &Value) -> Result<Statement, Error> {
    let source = required(input, "Statement")?;
    let parameters = match input.get("Parameters") {
        None => Vec::new(),
        Some(v) => v
            .as_array()
            .filter(|v| v.len() <= 100)
            .cloned()
            .ok_or_else(|| invalid("Parameters must contain at most 100 typed values"))?,
    };
    let mut p = Parser {
        tokens: lex(source)?,
        position: 0,
        parameters,
        parameter: 0,
        bindings: Bindings::new(),
    };
    let check = p.accept("EXISTS");
    if check {
        p.expect("(")?;
        if !p.tokens.last().is_some_and(|v| v.is(")")) {
            return Err(invalid("EXISTS requires a SELECT statement"));
        }
        p.tokens.pop();
    }
    let operation = if p.accept("SELECT") {
        "Select"
    } else if p.accept("INSERT") {
        "Put"
    } else if p.accept("UPDATE") {
        "Update"
    } else if p.accept("DELETE") {
        "Delete"
    } else {
        return Err(invalid(
            "Supported PartiQL statements are SELECT, INSERT, UPDATE and DELETE",
        ));
    };
    if check && operation != "Select" {
        return Err(invalid("EXISTS requires SELECT"));
    }
    if operation == "Select" {
        if !p.accept("*") {
            let end = p.boundary(&["FROM"]);
            let projection = p.expression(end)?;
            p.bindings.args["ProjectionExpression"] = json!(projection);
        }
        p.expect("FROM")?;
    } else if operation == "Put" {
        p.expect("INTO")?;
    } else if operation == "Delete" {
        p.expect("FROM")?;
    }
    let table = p.name()?;
    p.bindings.args["TableName"] = json!(table);
    if p.accept(".") {
        if operation != "Select" {
            return Err(invalid("Writes cannot target secondary indexes"));
        }
        p.bindings.args["IndexName"] = json!(p.name()?);
    }
    if operation == "Put" {
        p.expect("VALUE")?;
        let item = p.literal(0)?;
        p.bindings.args["Item"] = item
            .get("M")
            .cloned()
            .ok_or_else(|| invalid("INSERT VALUE requires a document"))?;
    }
    if operation == "Update" {
        let end = p.boundary(&["WHERE"]);
        let expr = p.expression(end)?;
        p.bindings.args["UpdateExpression"] = json!(normalize_update(&expr, &p.bindings.args)?);
    }
    if operation == "Put" && p.tokens.get(p.position).is_some_and(|v| v.is("WHERE")) {
        return Err(invalid("INSERT does not accept WHERE"));
    }
    if p.accept("WHERE") {
        let end = p.boundary(&["ORDER", "RETURNING"]);
        let condition = p.expression(end)?;
        p.bindings.args["ConditionExpression"] = json!(condition);
    }
    let mut order = None;
    if p.accept("ORDER") {
        p.expect("BY")?;
        let name = p.name()?;
        let forward = if p.accept("DESC") {
            false
        } else {
            p.accept("ASC");
            true
        };
        order = Some((name, forward));
    }
    if p.accept("RETURNING") {
        if !matches!(operation, "Update" | "Delete") {
            return Err(invalid("RETURNING requires UPDATE or DELETE"));
        }
        let all = if p.accept("ALL") {
            true
        } else {
            p.expect("MODIFIED")?;
            false
        };
        let new = if p.accept("NEW") {
            true
        } else {
            p.expect("OLD")?;
            false
        };
        p.expect("*")?;
        let value = match (all, new) {
            (true, true) => "ALL_NEW",
            (true, false) => "ALL_OLD",
            (false, true) => "UPDATED_NEW",
            (false, false) => "UPDATED_OLD",
        };
        p.bindings.args["ReturnValues"] = json!(value);
    }
    if p.position != p.tokens.len() {
        return Err(invalid("Unexpected trailing PartiQL tokens"));
    }
    if p.parameter != p.parameters.len() {
        return Err(invalid("Unused PartiQL parameters"));
    }
    for field in [
        "ConsistentRead",
        "ReturnConsumedCapacity",
        "ReturnValuesOnConditionCheckFailure",
        "Limit",
    ] {
        if let Some(value) = input.get(field) {
            p.bindings.args[field] = value.clone();
        }
    }
    if let Some(value) = input.get("ConsistentRead") {
        if !value.is_boolean() {
            return Err(invalid("ConsistentRead must be boolean"));
        }
    }
    p.bindings.prune()?;
    let condition = expressions::parse(&p.bindings.args, "ConditionExpression")?;
    expressions::projection_paths(&p.bindings.args)?;
    if operation == "Update" {
        update::validate(&p.bindings.args)?;
    }
    Ok(Statement {
        operation: if check { "Check" } else { operation },
        args: p.bindings.args,
        condition,
        order,
    })
}

fn normalize_update(source: &str, args: &Value) -> Result<String, Error> {
    let mut clauses: Vec<(&str, Vec<&str>)> = Vec::new();
    let mut action = None;
    let mut start = 0;
    let mut depth = 0;
    let tokens: Vec<_> = source.split_whitespace().collect();
    for (index, token) in tokens.iter().enumerate() {
        if depth == 0 && matches!(*token, "SET" | "REMOVE") {
            if let Some(previous) = action {
                let text = &tokens[start..index];
                if text.is_empty() {
                    return Err(invalid("Empty UPDATE clause"));
                }
                let i = clauses
                    .iter()
                    .position(|(name, _)| *name == previous)
                    .unwrap();
                if !clauses[i].1.is_empty() {
                    clauses[i].1.push(",");
                }
                clauses[i].1.extend_from_slice(text);
            }
            if !clauses.iter().any(|(name, _)| name == token) {
                clauses.push((token, Vec::new()));
            }
            action = Some(*token);
            start = index + 1;
        }
        if matches!(*token, "(" | "[") {
            depth += 1;
        }
        if matches!(*token, ")" | "]") {
            depth -= 1;
        }
    }
    let action = action.ok_or_else(|| invalid("UPDATE requires SET or REMOVE"))?;
    if start == tokens.len() {
        return Err(invalid("Empty UPDATE clause"));
    }
    let i = clauses
        .iter()
        .position(|(name, _)| *name == action)
        .unwrap();
    if !clauses[i].1.is_empty() {
        clauses[i].1.push(",");
    }
    clauses[i].1.extend_from_slice(&tokens[start..]);
    let mut result = Vec::new();
    let mut adds = Vec::new();
    let mut deletes = Vec::new();
    for (action, tokens) in clauses {
        if action != "SET" {
            result.push(format!("{action} {}", tokens.join(" ")));
            continue;
        }
        let mut sets = Vec::new();
        let mut depth = 0;
        let mut start = 0;
        for i in 0..=tokens.len() {
            if i == tokens.len() || (tokens[i] == "," && depth == 0) {
                let assignment = &tokens[start..i];
                start = i + 1;
                if assignment
                    .iter()
                    .any(|v| matches!(*v, "set_add" | "set_delete"))
                {
                    if assignment.len() != 8
                        || assignment[1] != "="
                        || assignment[3] != "("
                        || assignment[5] != ","
                        || assignment[7] != ")"
                        || !matches!(assignment[2], "set_add" | "set_delete")
                        || !assignment[0].starts_with('#')
                        || !assignment[4].starts_with('#')
                        || args["ExpressionAttributeNames"][assignment[0]]
                            != args["ExpressionAttributeNames"][assignment[4]]
                    {
                        return Err(invalid(
                            "SET_ADD and SET_DELETE require the same top-level destination and source attribute",
                        ));
                    }
                    let value = &args["ExpressionAttributeValues"][assignment[6]];
                    if value.get("SS").is_none() && value.get("NS").is_none() {
                        return Err(invalid(
                            "SET_ADD and SET_DELETE require a string or number set",
                        ));
                    }
                    let target = if assignment[2] == "set_add" {
                        &mut adds
                    } else {
                        &mut deletes
                    };
                    target.push(format!("{} {}", assignment[0], assignment[6]));
                } else {
                    sets.push(assignment.join(" "));
                }
            } else if matches!(tokens[i], "(" | "[") {
                depth += 1;
            } else if matches!(tokens[i], ")" | "]") {
                depth -= 1;
            }
        }
        if !sets.is_empty() {
            result.push(format!("SET {}", sets.join(",")));
        }
    }
    if !adds.is_empty() {
        result.push(format!("ADD {}", adds.join(",")));
    }
    if !deletes.is_empty() {
        result.push(format!("DELETE {}", deletes.join(",")));
    }
    Ok(result.join(" "))
}

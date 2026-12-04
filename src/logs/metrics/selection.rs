use super::*;

// Evaluate while parsing: both system fields are fixed for an ingested batch.
// Explicit stacks keep deeply parenthesized, valid criteria off the call stack.
pub(super) fn selects(source: &str, ctx: &Context) -> Result<bool, Error> {
    if source.chars().count() > 2000 {
        return Err(invalid("fieldSelectionCriteria exceeds 2000 characters"));
    }
    let mut parser = Parser(source.trim());
    if parser.0.is_empty() {
        return Ok(true);
    }
    let mut values = Vec::new();
    let mut operators = Vec::new();
    let mut operand = true;
    loop {
        if operand {
            if parser.consume("(") {
                operators.push('(');
                continue;
            }
            values.push(parser.atom(ctx)?);
            operand = false;
        } else if parser.consume(")") {
            while operators.last().is_some_and(|op| *op != '(') {
                apply(&mut values, operators.pop().expect("operator"))?;
            }
            if operators.pop() != Some('(') {
                return Err(invalid("Unmatched ')' in fieldSelectionCriteria"));
            }
        } else {
            let operator = if parser.consume("&&") || parser.keyword("AND") {
                '&'
            } else if parser.consume("||") || parser.keyword("OR") {
                '|'
            } else {
                break;
            };
            while operators
                .last()
                .is_some_and(|op| *op != '(' && (*op == '&' || operator == '|'))
            {
                apply(&mut values, operators.pop().expect("operator"))?;
            }
            operators.push(operator);
            operand = true;
        }
    }
    if !parser.0.trim().is_empty() {
        return Err(invalid("Unexpected text in fieldSelectionCriteria"));
    }
    while let Some(operator) = operators.pop() {
        if operator == '(' {
            return Err(invalid("Unclosed '(' in fieldSelectionCriteria"));
        }
        apply(&mut values, operator)?;
    }
    Ok(values[0])
}

fn apply(values: &mut Vec<bool>, operator: char) -> Result<(), Error> {
    let right = values
        .pop()
        .ok_or_else(|| invalid("Missing fieldSelectionCriteria operand"))?;
    let left = values
        .pop()
        .ok_or_else(|| invalid("Missing fieldSelectionCriteria operand"))?;
    values.push(if operator == '&' {
        left && right
    } else {
        left || right
    });
    Ok(())
}

struct Parser<'a>(&'a str);
impl Parser<'_> {
    fn consume(&mut self, token: &str) -> bool {
        self.0 = self.0.trim_start();
        if let Some(rest) = self.0.strip_prefix(token) {
            self.0 = rest;
            true
        } else {
            false
        }
    }
    fn keyword(&mut self, keyword: &str) -> bool {
        self.0 = self.0.trim_start();
        if let Some(rest) = self.0.strip_prefix(keyword)
            && !rest
                .chars()
                .next()
                .is_some_and(|c| c.is_alphanumeric() || c == '_')
        {
            self.0 = rest;
            return true;
        }
        false
    }
    fn expect(&mut self, token: &str) -> Result<(), Error> {
        if self.consume(token) {
            Ok(())
        } else {
            Err(invalid(format!(
                "Expected '{token}' in fieldSelectionCriteria"
            )))
        }
    }
    fn value(&mut self) -> Result<String, Error> {
        if self.consume("\"") {
            let mut value = String::new();
            while let Some(c) = self.0.chars().next() {
                self.0 = &self.0[c.len_utf8()..];
                if c == '"' {
                    return Ok(value);
                }
                if c == '\\' && matches!(self.0.chars().next(), Some('"' | '\\')) {
                    value.push(self.0.chars().next().expect("escaped character"));
                    self.0 = &self.0[1..];
                } else {
                    value.push(c);
                }
            }
            return Err(invalid("Unterminated fieldSelectionCriteria value"));
        }
        let end = self
            .0
            .find(|c: char| c.is_whitespace() || ",]()=!<>|&".contains(c))
            .unwrap_or(self.0.len());
        if end == 0 {
            return Err(invalid("Missing fieldSelectionCriteria value"));
        }
        let value = self.0[..end].to_owned();
        self.0 = &self.0[end..];
        Ok(value)
    }
    fn atom(&mut self, ctx: &Context) -> Result<bool, Error> {
        let field = if self.consume("@aws.account") {
            &ctx.account
        } else if self.consume("@aws.region") {
            &ctx.region
        } else {
            return Err(invalid(
                "Expected @aws.account or @aws.region in fieldSelectionCriteria",
            ));
        };
        if self.consume("!=") {
            return Ok(field != &self.value()?);
        }
        if self.consume("=") {
            return Ok(field == &self.value()?);
        }
        let negated = self.keyword("NOT") || self.keyword("not");
        if !self.keyword("IN") && !self.keyword("in") {
            return Err(invalid(
                "Expected '=', '!=', IN or NOT IN in fieldSelectionCriteria",
            ));
        }
        self.expect("[")?;
        let mut found = false;
        loop {
            found |= field == &self.value()?;
            if !self.consume(",") {
                break;
            }
        }
        self.expect("]")?;
        Ok(found != negated)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn context(account: &str, region: &str) -> Context {
        Context {
            account: account.into(),
            region: region.into(),
            endpoint: String::new(),
            identity: None,
            access_key: "test".into(),
        }
    }

    #[test]
    fn account_region_boolean_precedence_membership_and_literals() {
        let a = "@aws.account = \"111111111111\"";
        let b = "@aws.region = \"eu-west-1\"";
        let c = "@aws.region != \"us-east-1\"";
        for account in ["111111111111", "222222222222"] {
            for region in ["eu-west-1", "us-east-1", "ap-south-1"] {
                let ctx = context(account, region);
                let av = account == "111111111111";
                let bv = region == "eu-west-1";
                let cv = region != "us-east-1";
                for operator in ["AND", "&&"] {
                    assert_eq!(
                        selects(&format!("{a} {operator} {b}"), &ctx).unwrap(),
                        av && bv
                    );
                }
                for operator in ["OR", "||"] {
                    assert_eq!(
                        selects(&format!("{a} {operator} {b}"), &ctx).unwrap(),
                        av || bv
                    );
                }
                assert_eq!(
                    selects(&format!("{a} OR {b} AND {c}"), &ctx).unwrap(),
                    av || bv && cv
                );
                assert_eq!(
                    selects(&format!("({a} OR {b}) AND {c}"), &ctx).unwrap(),
                    (av || bv) && cv
                );
                assert_eq!(selects("@aws.account IN [111111111111, 333333333333] AND @aws.region NOT IN [us-east-1]", &ctx).unwrap(), av && cv);
                assert!(selects(" \n\t", &ctx).unwrap());
            }
        }
        let ctx = context("111111111111", "AND OR");
        assert!(selects("@aws.account in [\"111111111111\", \"222222222222\"] AND (@aws.region not in [\"us-east-1\"] OR @aws.region = \"AND OR\")", &ctx).unwrap());
        assert!(
            selects(
                r#"@aws.region = "界 \"quoted\" \\literal""#,
                &context("test", "界 \"quoted\" \\literal")
            )
            .unwrap()
        );
        assert!(!selects("@aws.region = \"eu-*\"", &context("test", "eu-west-1")).unwrap());
        let nested = format!("{}{}{}", "(".repeat(980), a, ")".repeat(980));
        assert!(nested.len() <= 2000);
        assert!(selects(&nested, &ctx).unwrap());
    }

    #[test]
    fn malformed_criteria_never_select_a_batch_even_after_true_or_false_operands() {
        let ctx = context("111111111111", "eu-west-1");
        let a = "@aws.account = \"111111111111\"";
        for operator in [
            "AND", "OR", "&", "|", "&&&", "|||", "AND AND", "OR OR", "XOR", "ANDROID", "ORDER",
        ] {
            assert!(selects(&format!("{a} {operator}"), &ctx).is_err());
            if operator != "AND" && operator != "OR" {
                assert!(selects(&format!("{a} {operator} {a}"), &ctx).is_err());
            }
        }
        for source in [
            "@aws.account == \"111111111111\"",
            "@aws.account = =",
            "@aws.account = ||",
            "@aws.account != &&",
            "@aws.account NOTIN [\"111111111111\"]",
            "@aws.account IN [\"111111111111\",]",
            "@aws.account IN []",
            "@aws.account = \"111111111111\" AND ()",
            "(@aws.account = \"111111111111\"",
            "@aws.account = \"111111111111\")",
            "@aws.region = \"unterminated",
            "@aws.host = anything",
            "@aws.account = 111111111111 OR invalid",
            "@aws.account = 999999999999 AND invalid",
        ] {
            assert!(selects(source, &ctx).is_err(), "{source}");
        }
        assert!(selects(&" ".repeat(2001), &ctx).is_err());
    }
}

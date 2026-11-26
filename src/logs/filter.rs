use super::*;
mod structured;

pub(super) enum Pattern {
    Json(structured::JsonPattern),
    Space(structured::SpacePattern),
    Terms {
        required: Vec<String>,
        optional: Vec<String>,
        excluded: Vec<String>,
    },
    Regex(regex::Regex),
}
impl Pattern {
    pub(super) fn parse(pattern: &str) -> Result<Self, Error> {
        if pattern.chars().count() > 1024 {
            return Err(invalid("Filter pattern exceeds 1024 characters"));
        }
        let pattern = pattern.trim();
        if pattern.starts_with('{') {
            return Ok(Self::Json(structured::JsonPattern::parse(pattern)?));
        }
        if pattern.starts_with('[') {
            return Ok(Self::Space(structured::SpacePattern::parse(pattern)?));
        }
        if let Some(body) = pattern.strip_prefix('%') {
            let (body, trailing) = body
                .split_once('%')
                .ok_or_else(|| invalid("Unterminated regular expression"))?;
            if !trailing.trim().is_empty() {
                return Err(invalid(
                    "A regular expression must be the entire unstructured pattern",
                ));
            }
            return Ok(Self::Regex(compile_regex(body)?));
        }
        let mut required = Vec::new();
        let mut optional = Vec::new();
        let mut excluded = Vec::new();
        let mut chars = pattern.chars().peekable();
        while chars.peek().is_some() {
            while chars.peek().is_some_and(|c| c.is_whitespace()) {
                chars.next();
            }
            let Some(first) = chars.peek().copied() else {
                break;
            };
            let mode = if matches!(first, '-' | '?') {
                chars.next();
                first
            } else {
                '+'
            };
            if mode == '-' {
                while chars.peek().is_some_and(|c| c.is_whitespace()) {
                    chars.next();
                }
            }
            let mut text = String::new();
            if chars.peek() == Some(&'"') {
                chars.next();
                loop {
                    match chars.next() {
                        Some('"') => break,
                        Some('\\') if matches!(chars.peek(), Some('"' | '\\')) => {
                            text.push(chars.next().expect("escaped character"))
                        }
                        Some(c) => text.push(c),
                        None => return Err(invalid("Unterminated quoted term")),
                    }
                }
            } else {
                while chars
                    .peek()
                    .is_some_and(|c| !c.is_whitespace() && !matches!(c, '-' | '?'))
                {
                    let c = chars.next().expect("term character");
                    if !c.is_alphanumeric() && !matches!(c, '_' | '.') {
                        return Err(invalid("Invalid unquoted filter term"));
                    }
                    text.push(c);
                }
            }
            if text.is_empty()
                || chars
                    .peek()
                    .is_some_and(|c| !c.is_whitespace() && !matches!(c, '-' | '?'))
            {
                return Err(invalid("Invalid filter term"));
            }
            match mode {
                '-' => excluded.push(text),
                '?' => optional.push(text),
                _ => required.push(text),
            }
        }
        Ok(Self::Terms {
            required,
            optional,
            excluded,
        })
    }
    pub(super) fn matches(&self, message: &str) -> bool {
        match self {
            Self::Regex(regex) => regex.is_match(message),
            Self::Json(pattern) => pattern.matches(message),
            Self::Space(pattern) => pattern.matches(message).is_some(),
            Self::Terms {
                required,
                optional,
                excluded,
            } => {
                if required.is_empty() && excluded.is_empty() {
                    optional.is_empty() || optional.iter().any(|term| message.contains(term))
                } else {
                    required.iter().all(|term| message.contains(term))
                        && !excluded.iter().any(|term| message.contains(term))
                }
            }
        }
    }
    pub(super) fn declares(&self, reference: &str) -> bool {
        match self {
            Self::Json(pattern) => pattern.declares(reference),
            Self::Space(pattern) => pattern.declares(reference),
            _ => false,
        }
    }
    pub(super) fn value(&self, message: &str, reference: &str) -> Option<String> {
        match self {
            Self::Json(pattern) => pattern.value(message, reference),
            Self::Space(pattern) => pattern.value(message, reference),
            _ => None,
        }
    }
    fn extracted(&self, message: &str) -> Option<Value> {
        match self {
            Self::Space(pattern) => pattern.extracted(message),
            _ => self.matches(message).then(|| json!({})),
        }
    }
}

fn compile_regex(source: &str) -> Result<regex::Regex, Error> {
    if source.is_empty() {
        return Err(invalid("Empty regular expression"));
    }
    let symbols = ":_#=@/;,- ";
    let operators = "^$?[]{}|\\*+.";
    let mut chars = source.chars().peekable();
    let mut translated = String::new();
    let mut in_class = false;
    let mut quantified = false;
    while let Some(c) = chars.next() {
        if c == '\\' {
            let escaped = chars
                .next()
                .ok_or_else(|| invalid("Incomplete regular expression escape"))?;
            // AWS's character escapes use ASCII classes. Keep Unicode matching for
            // ordinary literals/dots while spelling those six classes explicitly.
            let class = match escaped {
                'd' => Some("[0-9]"),
                'D' => Some("[^0-9]"),
                'w' => Some("[a-zA-Z0-9_]"),
                'W' => Some("[^a-zA-Z0-9_]"),
                's' => Some("[\\x09-\\x0D\\x20]"),
                'S' => Some("[^\\x09-\\x0D\\x20]"),
                _ => None,
            };
            if let Some(class) = class {
                translated.push_str(class);
            } else if escaped == 'x' {
                translated.push_str("\\x");
                for _ in 0..2 {
                    let digit = chars
                        .next()
                        .filter(char::is_ascii_hexdigit)
                        .ok_or_else(|| invalid("Hex escapes require two digits"))?;
                    translated.push(digit);
                }
            } else if escaped.is_ascii()
                && (symbols.contains(escaped) || operators.contains(escaped))
            {
                translated.push('\\');
                translated.push(escaped);
            } else {
                return Err(invalid("Unsupported regular expression escape"));
            }
            quantified = false;
            continue;
        }
        if !c.is_ascii()
            || !(c.is_ascii_alphanumeric() || symbols.contains(c) || operators.contains(c))
        {
            return Err(invalid("Unsupported regular expression character"));
        }
        if c == '[' {
            in_class = true;
        } else if c == ']' {
            in_class = false;
        }
        if !in_class && c == '+' && quantified {
            return Err(invalid("Possessive quantifiers are not supported"));
        }
        quantified = !in_class && matches!(c, '*' | '+' | '?' | '}');
        translated.push(c);
    }
    regex::RegexBuilder::new(&translated)
        .size_limit(1024 * 1024)
        .dfa_size_limit(1024 * 1024)
        .build()
        .map_err(|_| invalid("Invalid regular expression"))
}

pub(super) fn test(input: &Value) -> Result<Value, Error> {
    let pattern =
        optional(input, "filterPattern")?.ok_or_else(|| invalid("filterPattern is required"))?;
    let pattern = Pattern::parse(pattern)?;
    let messages = input["logEventMessages"]
        .as_array()
        .filter(|messages| !messages.is_empty() && messages.len() <= 50)
        .ok_or_else(|| invalid("Supply 1 to 50 logEventMessages"))?;
    let mut matches = Vec::new();
    for (index, message) in messages.iter().enumerate() {
        let message = message
            .as_str()
            .filter(|message| !message.is_empty() && message.len() <= 1048576)
            .ok_or_else(|| invalid("Invalid log event message"))?;
        if let Some(values) = pattern.extracted(message) {
            matches.push(
                json!({"eventNumber":index + 1,"eventMessage":message,"extractedValues":values}),
            );
        }
    }
    Ok(json!({"matches":matches}))
}

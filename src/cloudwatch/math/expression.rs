use super::*;

#[derive(Clone)]
pub(super) enum Expression {
    Number(f64),
    Band(Box<Self>, f64, Value),
    Insight(String, String, BTreeMap<i64, f64>),
    Reference(String),
    Negate(Box<Self>),
    Binary(&'static str, Box<Self>, Box<Self>),
    Call(String, Vec<Self>),
    List(Vec<Self>),
    Fill(Box<Self>, FillMode),
}
#[derive(Clone, Copy)]
pub(super) enum FillMode {
    Repeat,
    Linear,
}
#[derive(Clone, Copy, PartialEq)]
pub(super) enum Kind {
    Scalar,
    Series,
    List,
}

impl Expression {
    pub(super) fn parse(source: &str) -> Result<Self, Error> {
        if source.len() > 2048 {
            return Err(invalid(
                "Metric math expressions must not exceed 2048 bytes",
            ));
        }
        let mut parser = Parser {
            rest: source,
            depth: 0,
            nodes: 0,
        };
        let expression = parser.expression(0)?;
        if !parser.rest.trim().is_empty() {
            return Err(invalid("Unexpected metric math input"));
        }
        Ok(expression)
    }
    pub(super) fn references(&self, output: &mut Vec<String>) {
        match self {
            Self::Reference(id) => output.push(id.clone()),
            Self::Negate(value) | Self::Fill(value, _) | Self::Band(value,_,_) => value.references(output),
            Self::Binary(_, left, right) => {
                left.references(output);
                right.references(output);
            }
            Self::Call(_, args) | Self::List(args) => {
                for arg in args {
                    arg.references(output);
                }
            }
            Self::Number(_) | Self::Insight(..) => {}
        }
    }
    pub(super) fn insight_rules(&self, output: &mut std::collections::BTreeSet<(String, String)>) {
        match self {
            Self::Insight(rule, metric, _) => {
                output.insert((rule.clone(), metric.clone()));
            }
            Self::Negate(value) | Self::Fill(value, _) | Self::Band(value,_,_) => value.insight_rules(output),
            Self::Binary(_, left, right) => {
                left.insight_rules(output);
                right.insight_rules(output);
            }
            Self::Call(_, args) | Self::List(args) => {
                for arg in args {
                    arg.insight_rules(output);
                }
            }
            _ => {}
        }
    }
    pub(super) fn bind_insights(
        &mut self,
        series: &BTreeMap<(String, String), BTreeMap<i64, f64>>,
    ) {
        match self {
            Self::Insight(rule, metric, points) => {
                *points = series
                    .get(&(rule.clone(), metric.clone()))
                    .expect("resolved insight metric")
                    .clone()
            }
            Self::Negate(value) | Self::Fill(value, _) | Self::Band(value,_,_) => value.bind_insights(series),
            Self::Binary(_, left, right) => {
                left.bind_insights(series);
                right.bind_insights(series);
            }
            Self::Call(_, args) | Self::List(args) => {
                for arg in args {
                    arg.bind_insights(series);
                }
            }
            _ => {}
        }
    }
    pub(super) fn bind_anomalies(&mut self, resolve:&mut impl FnMut(&Self)->Result<Value,Error>)->Result<(),Error> {
        match self {
            Self::Band(value,_,config)=>{*config=resolve(value)?;},
            Self::Negate(value)|Self::Fill(value,_)=>value.bind_anomalies(resolve)?,
            Self::Binary(_,a,b)=>{a.bind_anomalies(resolve)?;b.bind_anomalies(resolve)?;},
            Self::Call(_,args)|Self::List(args)=>for arg in args {arg.bind_anomalies(resolve)?;},
            _=>{}
        }
        Ok(())
    }
    pub(super) fn has_band(&self)->bool {
        match self {
            Self::Band(..)=>true,
            Self::Negate(v)|Self::Fill(v,_)=>v.has_band(),
            Self::Binary(_,a,b)=>a.has_band()||b.has_band(),
            Self::Call(_,args)|Self::List(args)=>args.iter().any(Self::has_band),
            _=>false
        }
    }
    pub(super) fn kind(
        &self,
        kinds: &BTreeMap<String, Kind>,
        metrics: &HashSet<String>,
    ) -> Result<Kind, Error> {
        match self {
            Self::Band(value,_,_) => {
                if value.has_band() || value.kind(kinds,metrics)?!=Kind::Series {return Err(invalid("ANOMALY_DETECTION_BAND requires one time series"));}
                Ok(Kind::List)
            }
            Self::Number(_) => Ok(Kind::Scalar),
            Self::Insight(..) => Ok(Kind::Series),
            Self::Reference(id) => kinds
                .get(id)
                .copied()
                .ok_or_else(|| invalid("Unknown metric query reference")),
            Self::Fill(value, _) => {
                let kind = value.kind(kinds, metrics)?;
                if kind == Kind::Scalar {
                    return Err(invalid("Invalid arguments to FILL"));
                }
                Ok(kind)
            }
            Self::Negate(value) => {
                let kind = value.kind(kinds, metrics)?;
                if kind == Kind::List {
                    return Err(invalid("Arithmetic on series lists is unsupported"));
                }
                Ok(kind)
            }
            Self::Binary(_, left, right) => {
                let (a, b) = (left.kind(kinds, metrics)?, right.kind(kinds, metrics)?);
                if a == Kind::List || b == Kind::List {
                    return Err(invalid("Arithmetic on series lists is unsupported"));
                }
                Ok(if a == Kind::Series || b == Kind::Series {
                    Kind::Series
                } else {
                    Kind::Scalar
                })
            }
            Self::List(args) => {
                if args.is_empty()
                    || args
                        .iter()
                        .any(|a| a.kind(kinds, metrics).ok() != Some(Kind::Series))
                {
                    return Err(invalid("Metric lists must contain time series"));
                }
                Ok(Kind::List)
            }
            Self::Call(name, args) => {
                let types = args
                    .iter()
                    .map(|a| a.kind(kinds, metrics))
                    .collect::<Result<Vec<_>, _>>()?;
                let valid = match name.as_str() {
                    "IF" => {
                        (2..=3).contains(&types.len()) && types.iter().all(|t| *t != Kind::List)
                    }
                    "FIRST" | "LAST" => types==[Kind::List],
                    "FILL" => matches!(types.as_slice(), [Kind::Series | Kind::List, Kind::Scalar | Kind::Series]),
                    "TIME_SERIES" => types == [Kind::Scalar],
                    "PERIOD" => {
                        types == [Kind::Series]
                            && matches!(&args[0], Self::Reference(id) if metrics.contains(id))
                    }
                    "SUM" | "AVG" | "MIN" | "MAX" => types.len() == 1 && types[0] != Kind::Scalar,
                    "ABS" | "CEIL" | "FLOOR" | "SQRT" | "LOG" | "LOG10" => {
                        types.len() == 1 && types[0] != Kind::List
                    }
                    _ => false,
                };
                if !valid {
                    return Err(invalid(&format!("Invalid arguments to {name}")));
                }
                Ok(match name.as_str() {
                    "TIME_SERIES" | "FIRST" | "LAST" => Kind::Series,
                    "FILL" => types[0],
                    "PERIOD" => Kind::Scalar,
                    "SUM" | "AVG" | "MIN" | "MAX" => {
                        if types[0] == Kind::List {
                            Kind::Series
                        } else {
                            Kind::Scalar
                        }
                    }
                    _ => {
                        if types.contains(&Kind::Series) {
                            Kind::Series
                        } else {
                            Kind::Scalar
                        }
                    }
                })
            }
        }
    }
}
struct Parser<'a> {
    rest: &'a str,
    depth: usize,
    nodes: usize,
}
impl Parser<'_> {
    fn string(&mut self) -> Result<String, Error> {
        self.rest = self.rest.trim_start();
        if !self.rest.starts_with('"') {
            return Err(invalid(
                "INSIGHT_RULE_METRIC requires double-quoted strings",
            ));
        }
        let mut escaped = false;
        for (offset, ch) in self.rest.char_indices().skip(1) {
            if ch == '"' && !escaped {
                let value = serde_json::from_str::<String>(&self.rest[..=offset])
                    .map_err(|_| invalid("Invalid metric math string"))?;
                self.rest = &self.rest[offset + 1..];
                return Ok(value);
            }
            escaped = ch == '\\' && !escaped;
        }
        Err(invalid("Unterminated metric math string"))
    }
    fn take(&mut self, value: &str) -> bool {
        self.rest = self.rest.trim_start();
        if let Some(rest) = self.rest.strip_prefix(value) {
            self.rest = rest;
            true
        } else {
            false
        }
    }
    fn expression(&mut self, minimum: u8) -> Result<Expression, Error> {
        self.depth += 1;
        self.nodes += 1;
        if self.depth > 64 || self.nodes > 512 {
            return Err(invalid("Metric math expression is too complex"));
        }
        let mut left = if self.take("-") {
            Expression::Negate(Box::new(self.expression(6)?))
        } else if self.take("+") {
            self.expression(6)?
        } else if self.take("(") {
            let value = self.expression(0)?;
            if !self.take(")") {
                return Err(invalid("Unclosed metric math parentheses"));
            }
            value
        } else if self.take("[") {
            Expression::List(self.arguments("]")?)
        } else {
            self.rest = self.rest.trim_start();
            let first = self
                .rest
                .chars()
                .next()
                .ok_or_else(|| invalid("Missing metric math operand"))?;
            if first.is_ascii_digit() || first == '.' {
                let mut length = 0;
                let mut previous = ' ';
                for c in self.rest.chars() {
                    if c.is_ascii_digit()
                        || matches!(c, '.' | 'e' | 'E')
                        || (matches!(c, '+' | '-') && matches!(previous, 'e' | 'E'))
                    {
                        length += 1;
                        previous = c;
                    } else {
                        break;
                    }
                }
                let value = self.rest[..length]
                    .parse::<f64>()
                    .ok()
                    .filter(|v| v.is_finite())
                    .ok_or_else(|| invalid("Invalid metric math number"))?;
                self.rest = &self.rest[length..];
                Expression::Number(value)
            } else if first.is_ascii_alphabetic() {
                let length = self
                    .rest
                    .bytes()
                    .take_while(|b| b.is_ascii_alphanumeric() || *b == b'_')
                    .count();
                let name = self.rest[..length].to_owned();
                self.rest = &self.rest[length..];
                if self.take("(") {
                    if name == "INSIGHT_RULE_METRIC" {
                        let rule = self.string()?;
                        super::super::contributors::valid_name(&rule)?;
                        if !self.take(",") {
                            return Err(invalid(
                                "INSIGHT_RULE_METRIC requires rule and metric strings",
                            ));
                        }
                        let metric = self.string()?;
                        if !super::super::contributors::report::METRICS.contains(&metric.as_str())
                            || !self.take(")")
                        {
                            return Err(invalid("Invalid INSIGHT_RULE_METRIC metric or arguments"));
                        }
                        Expression::Insight(rule, metric, BTreeMap::new())
                    } else {
                        if ![
                            "ANOMALY_DETECTION_BAND",
                            "FIRST",
                            "LAST",
                            "IF",
                            "TIME_SERIES",
                            "FILL",
                            "PERIOD",
                            "SUM",
                            "AVG",
                            "MIN",
                            "MAX",
                            "ABS",
                            "CEIL",
                            "FLOOR",
                            "SQRT",
                            "LOG",
                            "LOG10",
                        ]
                        .contains(&name.as_str())
                        {
                            return Err(Error::unsupported(&format!(
                                "Metric math function {name}"
                            )));
                        }
                        let args = self.arguments(")")?;
                        let mode = if name == "FILL" && args.len() == 2 {
                            match &args[1] {
                                Expression::Reference(mode) if mode == "REPEAT" => {
                                    Some(FillMode::Repeat)
                                }
                                Expression::Reference(mode) if mode == "LINEAR" => {
                                    Some(FillMode::Linear)
                                }
                                _ => None,
                            }
                        } else {
                            None
                        };
                        if name=="ANOMALY_DETECTION_BAND" {
                            if !(1..=2).contains(&args.len()) {return Err(invalid("ANOMALY_DETECTION_BAND takes a series and optional positive deviation"));}
                            let width=match args.get(1) {None=>2.0,Some(Expression::Number(value)) if *value>0.0=>*value,_=>return Err(invalid("Anomaly band deviation must be a positive number"))};
                            Expression::Band(Box::new(args.into_iter().next().unwrap()),width,json!({}))
                        } else if let Some(mode) = mode {
                            Expression::Fill(Box::new(args.into_iter().next().unwrap()), mode)
                        } else {
                            Expression::Call(name, args)
                        }
                    }
                } else {
                    Expression::Reference(name)
                }
            } else {
                return Err(invalid("Invalid metric math operand"));
            }
        };
        loop {
            self.rest = self.rest.trim_start();
            let operator = [
                ("OR", 1),
                ("||", 1),
                ("AND", 2),
                ("&&", 2),
                ("==", 3),
                ("!=", 3),
                ("<=", 3),
                (">=", 3),
                ("<", 3),
                (">", 3),
                ("+", 4),
                ("-", 4),
                ("*", 5),
                ("/", 5),
                ("^", 7),
            ]
            .into_iter()
            .find(|(op, _)| self.rest.starts_with(op));
            let Some((operator, precedence)) = operator.filter(|(_, p)| *p >= minimum) else {
                break;
            };
            self.rest = &self.rest[operator.len()..];
            self.nodes += 1;
            if self.nodes > 512 {
                return Err(invalid("Metric math expression is too complex"));
            }
            let right = self.expression(if operator == "^" {
                precedence
            } else {
                precedence + 1
            })?;
            left = Expression::Binary(operator, Box::new(left), Box::new(right));
        }
        self.depth -= 1;
        Ok(left)
    }
    fn arguments(&mut self, end: &str) -> Result<Vec<Expression>, Error> {
        let mut args = Vec::new();
        if self.take(end) {
            return Ok(args);
        }
        loop {
            args.push(self.expression(0)?);
            if self.take(end) {
                return Ok(args);
            }
            if !self.take(",") {
                return Err(invalid("Expected metric math argument separator"));
            }
        }
    }
}

pub(super) enum Values {
    Scalar(f64),
    Series(BTreeMap<i64, f64>),
    List(Vec<Self>),
}
impl Values {
    fn fill(self, start: i64, end: i64, period: i64, remaining: &mut usize,
        mut operation: impl FnMut(&mut BTreeMap<i64, f64>)) -> Result<Self, Error> {
        let (list, mut values) = match self {
            Self::List(values) => (true, values),
            value => (false, vec![value]),
        };
        let count = (end.saturating_sub(start) as u64).div_ceil(period as u64);
        if count.saturating_mul(values.len() as u64) > *remaining as u64 {
            return Err(invalid("Metric math exceeds one million evaluated points"));
        }
        for value in &mut values {
            let Self::Series(points) = value else { unreachable!("validated FILL input") };
            operation(points);
            *remaining = remaining.checked_sub(points.len())
                .ok_or_else(|| invalid("Metric math exceeds one million evaluated points"))?;
        }
        Ok(if list { Self::List(values) } else { values.pop().unwrap() })
    }
    fn at(&self, at: i64) -> f64 {
        match self {
            Self::Scalar(v) => *v,
            Self::Series(points) => points.get(&at).copied().unwrap_or(0.0),
            Self::List(_) => unreachable!(),
        }
    }
    fn times(&self, times: &mut std::collections::BTreeSet<i64>) {
        match self {
            Self::Series(points) => times.extend(points.keys()),
            Self::List(values) => {
                for v in values {
                    v.times(times)
                }
            }
            _ => {}
        }
    }
    fn map(args: &[Self], operation: impl Fn(&[f64]) -> f64) -> Self {
        if args.iter().all(|v| matches!(v, Self::Scalar(_))) {
            return Self::Scalar(operation(&args.iter().map(|v| v.at(0)).collect::<Vec<_>>()));
        }
        let mut times = std::collections::BTreeSet::new();
        for arg in args {
            arg.times(&mut times);
        }
        Self::Series(
            times
                .into_iter()
                .filter_map(|time| {
                    let value = operation(&args.iter().map(|v| v.at(time)).collect::<Vec<_>>());
                    value.is_finite().then_some((time, value))
                })
                .collect(),
        )
    }
}
fn reduce(name: &str, values: &[f64]) -> f64 {
    if values.is_empty() {
        return f64::NAN;
    }
    match name {
        "SUM" => values.iter().sum(),
        "AVG" => values.iter().sum::<f64>() / values.len() as f64,
        "MIN" => values.iter().copied().fold(f64::INFINITY, f64::min),
        "MAX" => values.iter().copied().fold(f64::NEG_INFINITY, f64::max),
        _ => unreachable!(),
    }
}
impl Expression {
    pub(super) fn evaluate(
        &self,
        queries: &[Query],
        points: &[Evaluated],
        start: i64,
        end: i64,
        period: i64,
        remaining: &mut usize,
    ) -> Result<Values, Error> {
        let mut evaluate =
            |expression: &Self| expression.evaluate(queries, points, start, end, period, remaining);
        let result = match self {
            Self::Band(value,width,config) => {
                let Values::Series(points)=evaluate(value)? else {unreachable!("validated band input")};
                Values::List(super::super::anomaly::band(&points,*width,config).into_iter().map(Values::Series).collect())
            }
            Self::Number(value) => Values::Scalar(*value),
            Self::Insight(_, _, points) => Values::Series(points.clone()),
            Self::Reference(id) => {
                let index = queries
                    .iter()
                    .position(|q| q.id == *id)
                    .expect("validated reference");
                if let Some(series) = &points[index].list {
                    Values::List(series.iter().cloned().map(Values::Series).collect())
                } else if let Some(value) = points[index].scalar {
                    Values::Scalar(value)
                } else {
                    Values::Series(
                        points[index]
                            .points
                            .iter()
                            .map(|p| {
                                (
                                    p["Timestamp"].as_i64().unwrap(),
                                    p["Value"].as_f64().unwrap(),
                                )
                            })
                            .collect(),
                    )
                }
            }
            Self::Fill(value, mode) => {
                let value = evaluate(value)?;
                return value.fill(start, end, period, remaining, |points| {
                    // Only actual observations bound gaps. Leading gaps have no
                    // previous value, and LINEAR also requires a following value.
                    let mut observations = points.iter().peekable();
                    let mut previous = None;
                    let mut generated = Vec::new();
                    for at in (start..end).step_by(period as usize) {
                        while observations.peek().is_some_and(|(time, _)| **time <= at) {
                            previous = observations.next().map(|(time, value)| (*time, *value));
                        }
                        let Some((time, value)) = previous else { continue };
                        if time == at { continue; }
                        let value = match mode {
                            FillMode::Repeat => value,
                            FillMode::Linear => {
                                let Some((next_time, next_value)) = observations.peek() else { continue };
                                let fraction = (at - time) as f64 / (**next_time - time) as f64;
                                value * (1.0 - fraction) + **next_value * fraction
                            }
                        };
                        if value.is_finite() { generated.push((at, value)); }
                    }
                    points.extend(generated);
                });
            }
            Self::Negate(value) => Values::map(&[evaluate(value)?], |v| -v[0]),
            Self::Binary(operator, left, right) => {
                Values::map(&[evaluate(left)?, evaluate(right)?], |v| {
                    let (a, b) = (v[0], v[1]);
                    if !a.is_finite() || !b.is_finite() {
                        return f64::NAN;
                    }
                    match *operator {
                        "+" => a + b,
                        "-" => a - b,
                        "*" => a * b,
                        "/" => {
                            if b == 0.0 {
                                f64::NAN
                            } else {
                                a / b
                            }
                        }
                        "^" => a.powf(b),
                        "<" => (a < b) as u8 as f64,
                        ">" => (a > b) as u8 as f64,
                        "<=" => (a <= b) as u8 as f64,
                        ">=" => (a >= b) as u8 as f64,
                        "==" => (a == b) as u8 as f64,
                        "!=" => (a != b) as u8 as f64,
                        "AND" | "&&" => (a != 0.0 && b != 0.0) as u8 as f64,
                        "OR" | "||" => (a != 0.0 || b != 0.0) as u8 as f64,
                        _ => unreachable!(),
                    }
                })
            }
            Self::List(args) => Values::List(args.iter().map(evaluate).collect::<Result<_, _>>()?),
            Self::Call(name, args) => {
                if name == "PERIOD" {
                    let Self::Reference(id) = &args[0] else {
                        unreachable!()
                    };
                    return Ok(Values::Scalar(
                        queries.iter().find(|q| q.id == *id).unwrap().period as f64,
                    ));
                }
                let values = args.iter().map(evaluate).collect::<Result<Vec<_>, _>>()?;
                match name.as_str() {
                    "FIRST" | "LAST" => {
                        let Values::List(mut values)=values.into_iter().next().unwrap() else {unreachable!("validated series list")};
                        if name=="FIRST" {values.remove(0)} else {values.pop().unwrap()}
                    }
                    "IF" => Values::map(&values, |v| {
                        if !v[0].is_finite() {
                            f64::NAN
                        } else if v[0] != 0.0 {
                            v[1]
                        } else {
                            v.get(2).copied().unwrap_or(f64::NAN)
                        }
                    }),
                    "TIME_SERIES" | "FILL" => {
                        let mut args = values.into_iter();
                        let (value, fill) = match args.next().unwrap() {
                            Values::Scalar(value) => (Values::Series(BTreeMap::new()), Values::Scalar(value)),
                            value => (value, args.next().unwrap()),
                        };
                        return value.fill(start, end, period, remaining, |points| {
                            for t in (start..end).step_by(period as usize) {
                                let value = match &fill {
                                    Values::Scalar(value) => *value,
                                    Values::Series(other) => match other.get(&t) {
                                        Some(value) => *value,
                                        None => continue,
                                    },
                                    Values::List(_) => unreachable!(),
                                };
                                if value.is_finite() {
                                    points.entry(t).or_insert(value);
                                }
                            }
                        });
                    }
                    "SUM" | "AVG" | "MIN" | "MAX" => match values.into_iter().next().unwrap() {
                        Values::Series(points) => {
                            Values::Scalar(reduce(name, &points.into_values().collect::<Vec<_>>()))
                        }
                        Values::List(values) => Values::map(&values, |v| reduce(name, v)),
                        _ => unreachable!(),
                    },
                    _ => Values::map(&values, |v| match name.as_str() {
                        "ABS" => v[0].abs(),
                        "CEIL" => v[0].ceil(),
                        "FLOOR" => v[0].floor(),
                        "SQRT" => v[0].sqrt(),
                        "LOG" => v[0].ln(),
                        "LOG10" => v[0].log10(),
                        _ => unreachable!(),
                    }),
                }
            }
        };
        let size = match &result {
            Values::Series(points) => points.len(),
            Values::List(values) if matches!(self, Self::Reference(_) | Self::Band(..)) => values.iter().map(|v| match v { Values::Series(points) => points.len(), _ => 0 }).sum(),
            _ => 0,
        };
        *remaining = remaining
            .checked_sub(size)
            .ok_or_else(|| invalid("Metric math exceeds one million evaluated points"))?;
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn list_fill_shares_the_evaluation_budget() {
        for fill in ["0", "TIME_SERIES(3)", "REPEAT", "LINEAR"] {
            let expression = Expression::parse(&format!("SUM(FILL([TIME_SERIES(1), TIME_SERIES(2)], {fill}))")).unwrap();
            let budget = if fill == "TIME_SERIES(3)" { 36 } else { 30 };
            assert!(expression.evaluate(&[], &[], 0, 360, 60, &mut (budget - 1)).is_err());
            let mut remaining = budget;
            let Values::Series(points) = expression.evaluate(&[], &[], 0, 360, 60, &mut remaining).unwrap() else { panic!("expected series") };
            assert_eq!(points.len(), 6);
            assert!(points.values().all(|v| *v == 3.));
        }
        assert!(Expression::parse("SUM(FILL([TIME_SERIES(1), TIME_SERIES(2)], 0))").unwrap()
            .evaluate(&[], &[], 0, i64::MAX, 1, &mut 100).is_err());
    }
    #[test]
    fn generated_series_share_the_budget_across_nested_calls() {
        let expression = Expression::parse("SUM([TIME_SERIES(1), TIME_SERIES(2)])").unwrap();
        assert!(expression.evaluate(&[], &[], 0, 360, 60, &mut 10).is_err());
        let result = expression.evaluate(&[], &[], 0, 360, 60, &mut 18).unwrap();
        let Values::Series(points) = result else {
            panic!("expected series")
        };
        assert_eq!(points.len(), 6);
        assert!(points.values().all(|v| *v == 3.));
        for mode in ["REPEAT", "LINEAR"] {
            let expression = Expression::parse(&format!("FILL(TIME_SERIES(1), {mode})")).unwrap();
            assert!(expression.evaluate(&[], &[], 0, 360, 60, &mut 10).is_err());
            assert!(expression.evaluate(&[], &[], 0, 360, 60, &mut 12).is_ok());
        }
        assert!(
            Expression::parse("TIME_SERIES(1)")
                .unwrap()
                .evaluate(&[], &[], 0, i64::MAX, 1, &mut 100)
                .is_err()
        );
    }
}

//! A bounded Metrics Insights SELECT parser; expressions never execute as SQL.
use super::*;

pub(super) struct Query {
    pub namespace: String,
    pub metric: String,
    pub statistic: &'static str,
    schema: Option<HashSet<String>>,
    filters: Vec<(String, String)>,
}
struct Parser<'a> {
    rest: &'a str,
}
impl<'a> Parser<'a> {
    fn word(&mut self) -> Result<String, Error> {
        self.rest = self.rest.trim_start();
        if self.rest.starts_with('"') {
            return self.quoted('"');
        }
        let len = self
            .rest
            .find(|c: char| !c.is_ascii_alphanumeric() && !matches!(c, '_' | '.' | '/'))
            .unwrap_or(self.rest.len());
        if len == 0 {
            return Err(invalid("Expected Metrics Insights identifier"));
        }
        let word = self.rest[..len].to_owned();
        self.rest = &self.rest[len..];
        Ok(word)
    }
    fn quoted(&mut self, quote: char) -> Result<String, Error> {
        self.rest = self.rest.trim_start();
        if !self.rest.starts_with(quote) {
            return Err(invalid("Expected quoted Metrics Insights value"));
        }
        self.rest = &self.rest[1..];
        let mut result = String::new();
        loop {
            let Some(index) = self.rest.find(quote) else {
                return Err(invalid("Unterminated Metrics Insights value"));
            };
            result.push_str(&self.rest[..index]);
            self.rest = &self.rest[index + 1..];
            if self.rest.starts_with(quote) {
                result.push(quote);
                self.rest = &self.rest[1..];
            } else {
                return Ok(result);
            }
        }
    }
    fn symbol(&mut self, symbol: char) -> Result<(), Error> {
        self.rest = self.rest.trim_start();
        if !self.rest.starts_with(symbol) {
            return Err(invalid(format!(
                "Expected {symbol} in Metrics Insights query"
            )));
        }
        self.rest = &self.rest[symbol.len_utf8()..];
        Ok(())
    }
    fn keyword(&mut self, word: &str) -> Result<(), Error> {
        if !self.word()?.eq_ignore_ascii_case(word) {
            return Err(Error::unsupported("Metrics Insights query syntax"));
        }
        Ok(())
    }
}
impl Query {
    pub(super) fn parse(expression: &str) -> Result<Self, Error> {
        if expression.len() > 8192 {
            return Err(invalid("Metrics Insights expression is too long"));
        }
        let mut parser = Parser { rest: expression };
        parser.keyword("SELECT")?;
        let statistic = match parser.word()?.to_ascii_uppercase().as_str() {
            "AVG" => "Average",
            "SUM" => "Sum",
            "MIN" => "Minimum",
            "MAX" => "Maximum",
            "COUNT" => "SampleCount",
            _ => return Err(Error::unsupported("Metrics Insights aggregation")),
        };
        parser.symbol('(')?;
        let metric = parser.word()?;
        parser.symbol(')')?;
        parser.keyword("FROM")?;
        let (namespace, schema) = if parser.rest.trim_start().starts_with('"') {
            (parser.quoted('"')?, None)
        } else {
            parser.keyword("SCHEMA")?;
            parser.symbol('(')?;
            let namespace = parser.quoted('"')?;
            let mut schema = HashSet::new();
            while parser.rest.trim_start().starts_with(',') {
                parser.symbol(',')?;
                if !schema.insert(parser.word()?) {
                    return Err(invalid("Duplicate SCHEMA dimension"));
                }
            }
            parser.symbol(')')?;
            (namespace, Some(schema))
        };
        if namespace.is_empty() || metric.is_empty() {
            return Err(invalid(
                "Metrics Insights namespace and metric must be nonempty",
            ));
        }
        let mut filters = vec![];
        if !parser.rest.trim().is_empty() {
            parser.keyword("WHERE")?;
            loop {
                let name = parser.word()?;
                parser.symbol('=')?;
                let value = parser.quoted('\'')?;
                filters.push((name, value));
                if parser.rest.trim().is_empty() {
                    break;
                }
                parser.keyword("AND")?;
            }
        }
        Ok(Self {
            namespace,
            metric,
            statistic,
            schema,
            filters,
        })
    }
    pub(super) fn ids(&self, db: &Connection, ctx: &Context) -> Result<Vec<i64>, Error> {
        let mut statement=db.prepare("SELECT id,dimensions FROM cloudwatch_metrics WHERE account=?1 AND region=?2 AND namespace=?3 AND name=?4")?;
        let mut ids = vec![];
        for row in statement.query_map(
            params![ctx.account, ctx.region, self.namespace, self.metric],
            |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?)),
        )? {
            let (id, raw) = row?;
            let dims: Vec<Value> = serde_json::from_str(&raw)?;
            if self.schema.as_ref().is_some_and(|schema| {
                schema.len() != dims.len()
                    || !dims
                        .iter()
                        .all(|d| d["Name"].as_str().is_some_and(|name| schema.contains(name)))
            }) {
                continue;
            }
            if self.filters.iter().all(|(name, value)| {
                dims.iter()
                    .any(|d| d["Name"] == *name && d["Value"] == *value)
            }) {
                ids.push(id);
            }
        }
        Ok(ids)
    }
    pub(super) fn aggregate(
        &self,
        db: &Connection,
        ctx: &Context,
        start: f64,
        end: f64,
        period: i64,
        watermark: i64,
        origin: i64,
    ) -> Result<Vec<Value>, Error> {
        let ids = self.ids(db, ctx)?;
        let mut statement=db.prepare("SELECT CAST((timestamp-?6)/?1 AS INTEGER)*?1+?6,unit,SUM(sample_count),SUM(sum),MIN(minimum),MAX(maximum) FROM cloudwatch_samples WHERE metric IN (SELECT value FROM json_each(?2)) AND timestamp>=?3 AND timestamp<?4 AND id<=?5 AND (resolution=1 OR ?1>=60) GROUP BY 1,2 ORDER BY 1,2")?;
        statement.query_map(params![period,json!(ids).to_string(),start,end,watermark,origin],|r|{let count:f64=r.get(2)?;let sum:f64=r.get(3)?;Ok(json!({"Timestamp":r.get::<_,i64>(0)?,"Unit":r.get::<_,String>(1)?,"SampleCount":count,"Sum":sum,"Minimum":r.get::<_,f64>(4)?,"Maximum":r.get::<_,f64>(5)?,"Average":sum/count}))})?.collect::<Result<_,_>>().map_err(Into::into)
    }
}

// Alarms and GetMetricData use the same supported single-series query contract.
pub(super) fn definition(input: &Value) -> Result<Value, Error> {
    if let Some(queries) = input.get("Metrics") {
        for key in [
            "Namespace",
            "MetricName",
            "Dimensions",
            "Period",
            "Unit",
            "Statistic",
            "ExtendedStatistic",
        ] {
            if input.get(key).is_some() {
                return Err(invalid(
                    "Metrics cannot be combined with individual metric fields",
                ));
            }
        }
        let queries = queries.as_array().filter(|q| q.len() == 1).ok_or_else(|| {
            Error::unsupported(
                "Alarms currently require one metric query returning one time series",
            )
        })?;
        let query = &queries[0];
        let id = required(query, "Id")?;
        if !id.starts_with(|c: char| c.is_ascii_lowercase())
            || !id.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
        {
            return Err(invalid("Invalid metric query Id"));
        }
        if query.get("ReturnData").is_some_and(|v| v != true) {
            return Err(invalid("The alarm query must return data"));
        }
        return metric(query);
    }
    Ok(input.clone())
}
pub(super) fn metric(query: &Value) -> Result<Value, Error> {
    if let Some(expression) = query["Expression"].as_str() {
        if query.get("MetricStat").is_some() {
            return Err(invalid("Specify Expression or MetricStat"));
        }
        let parsed = Query::parse(expression)?;
        super::period(query)?;
        Ok(
            json!({"Expression":expression,"Namespace":parsed.namespace,"MetricName":parsed.metric,"Statistic":parsed.statistic,"Period":query["Period"],"Dimensions":[]}),
        )
    } else {
        let metric = &query["MetricStat"];
        let mut definition = metric["Metric"].clone();
        if !definition.is_object() {
            return Err(invalid("MetricStat.Metric is required"));
        }
        definition["Statistic"] = json!(required(metric, "Stat")?);
        definition["Period"] = metric["Period"].clone();
        if let Some(unit) = metric.get("Unit") {
            definition["Unit"] = unit.clone();
        }
        Ok(definition)
    }
}

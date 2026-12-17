use super::*;
mod expression;
use expression::{Expression, Kind, Values};

struct Query {
    id: String,
    label: String,
    returns: bool,
    period: i64,
    source: Source,
    dependencies: Vec<usize>,
}
enum Source {
    Metric(Value),
    Math(Expression),
}
pub(super) struct Plan {
    inputs: Value,
    pub threshold: Option<usize>,
    queries: Vec<Query>,
    order: Vec<usize>,
}
#[derive(Default)]
pub(super) struct Evaluated {
    pub points: Vec<Value>,
    pub ambiguous_units: bool,
    scalar: Option<f64>,
    pub list: Option<Vec<BTreeMap<i64, f64>>>,
}
impl Plan {
    pub(super) fn new(queries: &Value, ctx: &Context, alarm: bool) -> Result<Self, Error> {
        let input = queries
            .as_array()
            .filter(|q| !q.is_empty() && q.len() <= if alarm { 20 } else { 500 })
            .ok_or_else(|| invalid("Invalid number of metric queries"))?;
        let mut ids = BTreeMap::new();
        let mut queries = Vec::new();
        for (index, query) in input.iter().enumerate() {
            let id = text(query, "Id", 255)?;
            if !id.starts_with(|c: char| c.is_ascii_lowercase())
                || !id.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
                || ids.insert(id.clone(), index).is_some()
            {
                return Err(invalid(
                    "Metric query IDs must be unique and start with a lowercase letter",
                ));
            }
            if query.get("AccountId").is_some_and(|v| v != &ctx.account) {
                return Err(Error::unsupported(
                    "CloudWatch cross-account metric queries",
                ));
            }
            let returns = query
                .get("ReturnData")
                .map(|v| {
                    v.as_bool()
                        .ok_or_else(|| invalid("ReturnData must be a boolean"))
                })
                .transpose()?
                .unwrap_or(true);
            let (source, period, label) = if let Some(value) = query.get("Expression") {
                let expression = value
                    .as_str()
                    .filter(|s| !s.trim().is_empty())
                    .ok_or_else(|| invalid("Expression must be a nonempty string"))?;
                if query.get("MetricStat").is_some() {
                    return Err(invalid("Specify Expression or MetricStat"));
                }
                if expression
                    .split_whitespace()
                    .next()
                    .is_some_and(|word| word.eq_ignore_ascii_case("SELECT"))
                {
                    let identity = insights::metric(query)?;
                    let period = super::period(&identity)?;
                    let label = required(&identity, "MetricName")?.to_owned();
                    (Source::Metric(identity), period, label)
                } else {
                    let period = query
                        .get("Period")
                        .map(|_| super::period(query))
                        .transpose()?
                        .unwrap_or(0);
                    (
                        Source::Math(Expression::parse(expression)?),
                        period,
                        expression.to_owned(),
                    )
                }
            } else {
                let identity = insights::metric(query)?;
                text(&identity, "Namespace", 255)?;
                text(&identity, "MetricName", 255)?;
                dimensions(&identity)?;
                unit(&identity)?;
                if !STATISTICS.contains(&required(&identity, "Statistic")?) {
                    return Err(Error::unsupported("CloudWatch extended statistics"));
                }
                let period = super::period(&identity)?;
                let label = required(&identity, "MetricName")?.to_owned();
                (Source::Metric(identity), period, label)
            };
            let label = query
                .get("Label")
                .map(|_| text(query, "Label", 1024))
                .transpose()?
                .unwrap_or(label);
            queries.push(Query {
                id,
                label,
                returns,
                period,
                source,
                dependencies: Vec::new(),
            });
        }
        if alarm {
            let metrics = input
                .iter()
                .filter(|q| q.get("MetricStat").is_some())
                .count();
            if metrics > 10 || input.len() - metrics > 10 {
                return Err(invalid(
                    "Alarms support at most ten metrics and ten expressions",
                ));
            }
            if queries.iter().filter(|q| q.returns).count() != 1 {
                return Err(invalid("Exactly one alarm query must return data"));
            }
        }
        for query in &mut queries {
            if let Source::Math(expression) = &query.source {
                let mut references = Vec::new();
                expression.references(&mut references);
                for reference in references {
                    query
                        .dependencies
                        .push(*ids.get(&reference).ok_or_else(|| {
                            invalid(&format!("Unknown metric query {reference}"))
                        })?);
                }
                query.dependencies.sort_unstable();
                query.dependencies.dedup();
            }
        }
        let mut order = Vec::new();
        let mut visited = vec![0; queries.len()];
        for index in 0..queries.len() {
            visit(index, &queries, &mut visited, &mut order, 0)?;
        }
        let metrics = queries
            .iter()
            .filter_map(|query| match &query.source {
                Source::Metric(identity) if identity.get("Expression").is_none() => {
                    Some(query.id.clone())
                }
                _ => None,
            })
            .collect::<HashSet<_>>();
        let mut kinds = BTreeMap::new();
        for index in &order {
            let query = &queries[*index];
            let kind = match &query.source {
                Source::Metric(_) => Kind::Series,
                Source::Math(expression) => expression.kind(&kinds, &metrics)?,
            };
            if query.returns && kind == Kind::List && !alarm && !matches!(&query.source,Source::Math(expression) if expression.has_band()) {
                return Err(Error::unsupported("Returning metric math series lists"));
            }
            if query.returns && kind != Kind::Series && !(kind==Kind::List && !alarm) {
                return Err(invalid(
                    "Returned metric queries must produce one time series",
                ));
            }
            let mut periods = query
                .dependencies
                .iter()
                .map(|i| queries[*i].period)
                .collect::<Vec<_>>();
            periods.sort_unstable();
            periods.dedup();
            if periods.len() > 1
                || (query.period != 0 && periods.first().is_some_and(|p| *p != query.period))
            {
                return Err(Error::unsupported(
                    "Metric math with different input periods",
                ));
            }
            let period = if query.period == 0 {
                periods.first().copied().unwrap_or(60)
            } else {
                query.period
            };
            if alarm && period < 60 && ![10, 20, 30].contains(&period) {
                return Err(invalid(
                    "Alarm Period must be 10, 20, 30, or a positive multiple of 60",
                ));
            }
            kinds.insert(query.id.clone(), kind);
            queries[*index].period = period;
        }
        Ok(Self { inputs:json!(input),threshold:None,queries, order })
    }
    pub(super) fn for_alarm(alarm:&Value,ctx:&Context)->Result<Self,Error> {
        let mut queries=alarm["Metrics"].clone();
        let threshold=if let Some(id)=alarm.get("ThresholdMetricId") {
            let id=id.as_str().filter(|v|!v.is_empty()).ok_or_else(||invalid("Invalid ThresholdMetricId"))?;
            let index=queries.as_array().ok_or_else(||invalid("Anomaly alarms require Metrics"))?.iter().position(|q|q["Id"]==id).ok_or_else(||invalid("ThresholdMetricId does not identify a query"))?;
            queries[index]["ReturnData"]=json!(false);Some(index)
        }else{None};
        let mut plan=Self::new(&queries,ctx,true)?;
        if let Some(index)=threshold {
            let Source::Math(Expression::Band(value,_,_))=&plan.queries[index].source else {return Err(invalid("ThresholdMetricId must identify ANOMALY_DETECTION_BAND"));};
            let Expression::Reference(id)=&**value else {return Err(invalid("Alarm band must reference the returned metric query"));};
            if plan.queries[plan.alarm_index()].id!=*id {return Err(invalid("Alarm band must reference the returned metric query"));}
        }
        plan.threshold=threshold;Ok(plan)
    }
    fn anomaly_config(&self,db:&Connection,ctx:&Context,value:&Expression)->Result<Value,Error> {
        let Expression::Reference(id)=value else {return Ok(json!({}));};
        let index=self.queries.iter().position(|q|q.id==*id).expect("reference");
        let identity=if let Source::Metric(metric)=&self.queries[index].source {
            if metric.get("Expression").is_some(){return Ok(json!({}));}
            super::anomaly::identity(ctx,&json!({"Namespace":metric["Namespace"],"MetricName":metric["MetricName"],"Dimensions":metric.get("Dimensions").cloned().unwrap_or(json!([])),"Stat":metric["Statistic"]}))?
        } else {
            let mut needed=HashSet::new();let mut pending=vec![index];
            while let Some(i)=pending.pop(){if needed.insert(i){pending.extend(self.queries[i].dependencies.iter().copied());}}
            let queries=self.inputs.as_array().unwrap().iter().enumerate().filter(|(i,_)|needed.contains(i)).map(|(i,q)|{let mut q=q.clone();q["ReturnData"]=json!(i==index);q}).collect::<Vec<_>>();
            super::anomaly::identity(ctx,&json!({"MetricMathAnomalyDetector":{"MetricDataQueries":queries}}))?
        };
        super::anomaly::configuration(db,ctx,&identity)
    }
    pub(super) fn alarm_index(&self) -> usize {
        self.queries
            .iter()
            .position(|q| q.returns)
            .expect("one alarm output")
    }
    pub(super) fn alarm_period(&self) -> i64 {
        self.queries[self.alarm_index()].period
    }
    pub(super) fn evaluate(
        &self,
        db: &Connection,
        ctx: &Context,
        start: f64,
        end: f64,
        watermark: i64,
        origin: Option<i64>,
        insight_watermark: i64,
    ) -> Result<Vec<Evaluated>, Error> {
        let requested_start=start;
        let training=self.queries.iter().any(|q|matches!(&q.source,Source::Math(expression) if expression.has_band()));
        let start=if training {(start-1209600.0).max(0.0)}else{start};
        let mut output = (0..self.queries.len())
            .map(|_| Evaluated::default())
            .collect::<Vec<_>>();
        let mut remaining = if self
            .queries
            .iter()
            .any(|q| matches!(q.source, Source::Math(_)))
        {
            1_000_000usize
        } else {
            usize::MAX
        };
        let mut insight_cache = BTreeMap::<(String, i64), Vec<Value>>::new();
        for index in &self.order {
            let query = &self.queries[*index];
            let origin=if training {origin.map(|o|o-(((o as f64-start)/query.period as f64).ceil() as i64)*query.period)}else{origin};
            let result = match &query.source {
                Source::Metric(identity) => {
                    let raw = if let Some(expression) = identity["Expression"].as_str() {
                        insights::Query::parse(expression)?.aggregate(
                            db,
                            ctx,
                            start,
                            end,
                            query.period,
                            watermark,
                            origin.unwrap_or(0),
                        )?
                    } else {
                        super::aggregate(
                            db,
                            ctx,
                            identity,
                            start,
                            end,
                            query.period,
                            watermark,
                            origin,
                        )?
                    };
                    remaining = remaining.checked_sub(raw.len()).ok_or_else(|| {
                        invalid("Metric math exceeds one million evaluated points")
                    })?;
                    let statistic = required(identity, "Statistic")?;
                    let units = raw
                        .iter()
                        .map(|p| p["Unit"].as_str().unwrap_or("None"))
                        .collect::<HashSet<_>>();
                    Evaluated {ambiguous_units:units.len()>1,scalar:None,list:None,points:raw.iter().map(|p|json!({"Timestamp":p["Timestamp"],"Value":p[statistic],"Unit":p["Unit"],"SampleCount":p["SampleCount"]})).collect()}
                }
                Source::Math(expression) => {
                    if query
                        .dependencies
                        .iter()
                        .any(|i| output[*i].ambiguous_units)
                    {
                        Evaluated {
                            ambiguous_units: true,
                            ..Evaluated::default()
                        }
                    } else {
                        let mut expression = expression.clone();
                        expression.bind_anomalies(&mut |value|self.anomaly_config(db,ctx,value))?;
                        let mut rules = std::collections::BTreeSet::new();
                        expression.insight_rules(&mut rules);
                        let mut series = BTreeMap::new();
                        for (rule, metric) in rules {
                            let key = (rule.clone(), query.period);
                            if !insight_cache.contains_key(&key) {
                                let points = match super::contributors::report::series(
                                    db,
                                    ctx,
                                    &rule,
                                    start,
                                    end,
                                    query.period,
                                    insight_watermark,
                                    origin.unwrap_or(0),
                                ) {
                                    Err(error) if origin.is_some() && error.code == "ResourceNotFoundException" => {
                                        Vec::new()
                                    }
                                    result => result?,
                                };
                                insight_cache.insert(key.clone(), points);
                            }
                            let values = insight_cache[&key]
                                .iter()
                                .map(|point| {
                                    (
                                        point["Timestamp"].as_i64().expect("bucket"),
                                        point[&metric].as_f64().expect("insight metric"),
                                    )
                                })
                                .collect();
                            series.insert((rule, metric), values);
                        }
                        expression.bind_insights(&series);
                        let start = origin.unwrap_or((start as i64 / query.period) * query.period);
                        match expression.evaluate(&self.queries,&output,start,end.ceil() as i64,query.period,&mut remaining)? {
                            Values::Scalar(value)=>Evaluated {scalar:Some(value),..Evaluated::default()},
                            Values::Series(points)=>Evaluated {points:points.into_iter().map(|(at,value)|json!({"Timestamp":at,"Value":value,"SampleCount":1,"Unit":"None"})).collect(),..Evaluated::default()},
                            Values::List(values)=>Evaluated {list:Some(values.into_iter().map(|v| match v { Values::Series(points)=>points, _=>unreachable!("validated series list") }).collect()),..Evaluated::default()},
                        }
                    }
                }
            };
            output[*index] = result;
        }
        if training {
            for result in &mut output {
                result.points.retain(|p|p["Timestamp"].as_f64().is_some_and(|at|at>=requested_start));
                if let Some(list)=&mut result.list {for series in list {series.retain(|at,_|*at as f64>=requested_start);}}
            }
        }
        Ok(output)
    }
    pub(super) fn sample(&self, db: &Connection, ctx: &Context) -> Result<i64, Error> {
        let mut maximum = 0;
        for query in &self.queries {
            if let Source::Metric(identity) = &query.source {
                let ids = if let Some(expression) = identity["Expression"].as_str() {
                    insights::Query::parse(expression)?.ids(db, ctx)?
                } else {
                    let id:Option<i64>=db.query_row("SELECT id FROM cloudwatch_metrics WHERE account=?1 AND region=?2 AND namespace=?3 AND name=?4 AND dimensions=?5",params![ctx.account,ctx.region,required(identity,"Namespace")?,required(identity,"MetricName")?,dimensions(identity)?.to_string()],|r|r.get(0)).optional()?;
                    id.into_iter().collect()
                };
                let sample:i64=db.query_row("SELECT COALESCE(MAX(id),0) FROM cloudwatch_samples WHERE metric IN (SELECT value FROM json_each(?1))",[json!(ids).to_string()],|r|r.get(0))?;
                maximum = maximum.max(sample);
            }
        }
        let mut rules = std::collections::BTreeSet::new();
        for query in &self.queries {
            if let Source::Math(expression) = &query.source {
                expression.insight_rules(&mut rules);
            }
        }
        let mut insight_maximum = 0;
        for (rule, _) in rules {
            match super::contributors::report::sample(db, ctx, &rule) {
                Ok(sample) => insight_maximum = insight_maximum.max(sample),
                Err(error) if error.code == "ResourceNotFoundException" => {}
                Err(error) => return Err(error),
            }
        }
        Ok(maximum.saturating_add(insight_maximum))
    }
    pub(super) fn results(
        &self,
        evaluated: Vec<Evaluated>,
    ) -> impl Iterator<Item = (String, String, Evaluated)> {
        self.queries
            .iter()
            .zip(evaluated)
            .filter(|(query, _)| query.returns)
            .flat_map(|(q, mut v)| {
                if let Some(series)=v.list.take() {
                    series.into_iter().enumerate().map(|(index,points)| (q.id.clone(),format!("{} {}",q.label,if index==0 {"Lower"} else {"Upper"}),Evaluated{points:points.into_iter().map(|(at,value)|json!({"Timestamp":at,"Value":value,"Unit":"None","SampleCount":1})).collect(),..Evaluated::default()})).collect::<Vec<_>>()
                } else {vec![(q.id.clone(),q.label.clone(),v)]}
            })
    }
}
fn visit(
    index: usize,
    queries: &[Query],
    visited: &mut [u8],
    order: &mut Vec<usize>,
    depth: usize,
) -> Result<(), Error> {
    if visited[index] == 2 {
        return Ok(());
    }
    if visited[index] == 1 {
        return Err(invalid("Metric math queries contain a cycle"));
    }
    if depth > 64 {
        return Err(invalid("Metric math dependency chain is too deep"));
    }
    visited[index] = 1;
    for child in &queries[index].dependencies {
        visit(*child, queries, visited, order, depth + 1)?;
    }
    visited[index] = 2;
    order.push(index);
    Ok(())
}
pub(super) fn alarm_period(input: &Value, ctx: &Context) -> Result<i64, Error> {
    if input.get("Metrics").is_some() {
        Ok(Plan::for_alarm(input, ctx)?.alarm_period())
    } else {
        super::period(input)
    }
}

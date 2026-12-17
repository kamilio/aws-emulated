use super::*;

pub(super) fn graph(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let id = required(input, "InsightId")?;
    let (start, end) = traces::window(input)?;
    if start < now() - 30.0 * 86400.0 || end - start > 6.0 * 3600.0 {
        return Err(invalid(
            "StartTime must be within 30 days and the time range cannot exceed six hours",
        ));
    }
    let insight = load(db, ctx, id)?;
    let scope = json!([
        "GetInsightImpactGraph",
        ctx.account,
        ctx.region,
        id,
        start,
        end
    ]);
    if input.get("NextToken").is_some_and(|value| {
        value
            .as_str()
            .is_none_or(|token| token.is_empty() || token.len() > 2000)
    }) {
        return Err(invalid("Invalid NextToken"));
    }
    let after = cursor(input, &scope)?;
    let offset = match after {
        Some(value) => value
            .as_u64()
            .and_then(|value| usize::try_from(value).ok())
            .ok_or_else(|| invalid("Invalid NextToken"))?,
        None => 0,
    };
    let mut selected = Vec::new();
    for trace in insight["_Traces"].as_array().into_iter().flatten() {
        let Some(trace) = trace.as_str() else {
            continue;
        };
        let within: bool = db.query_row(
            "SELECT EXISTS(SELECT 1 FROM xray_traces WHERE account=?1 AND region=?2 AND id=?3 AND start<?5 AND end>=?4)",
            params![ctx.account, ctx.region, trace, start, end],
            |row| row.get(0),
        )?;
        if within {
            selected.push(traces::nodes(db, ctx, trace));
        }
    }
    let built = super::super::graph::build(selected)?;
    let services = built.as_array().expect("service graph");
    if offset > services.len() {
        return Err(invalid("Invalid NextToken"));
    }
    let mut result = json!({"InsightId":id,"StartTime":start,"EndTime":end});
    if !services.is_empty() {
        result["ServiceGraphStartTime"] = json!(
            services
                .iter()
                .filter_map(|service| service["StartTime"].as_f64())
                .fold(f64::INFINITY, f64::min)
        );
        result["ServiceGraphEndTime"] = json!(
            services
                .iter()
                .filter_map(|service| service["EndTime"].as_f64())
                .fold(f64::NEG_INFINITY, f64::max)
        );
    }
    result["Services"] = json!(
        services
            .iter()
            .skip(offset)
            .take(100)
            .map(|service| {
                let mut value = json!({
                    "ReferenceId":service["ReferenceId"],
                    "Name":service["Name"],
                    "Names":service["Names"],
                    "AccountId":ctx.account,
                    "Edges":service["Edges"].as_array().into_iter().flatten()
                        .map(|edge| json!({"ReferenceId":edge["ReferenceId"]}))
                        .collect::<Vec<_>>()
                });
                if let Some(kind) = service.get("Type") {
                    value["Type"] = kind.clone();
                }
                value
            })
            .collect::<Vec<_>>()
    );
    if services.len() - offset > 100 {
        result["NextToken"] = token(&scope, &json!(offset + 100));
    }
    Ok(result)
}

use super::*;

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if input.get("NextToken").is_some() {
        return Err(invalid("Invalid NextToken"));
    }
    let default = json!({"Name":"Default","ModifiedAt":now(),"Rule":{"Probabilistic":{"DesiredSamplingPercentage":1.0,"ActualSamplingPercentage":1.0}}});
    db.execute(
        "INSERT OR IGNORE INTO xray_indexing_rules(account,region,document) VALUES(?1,?2,?3)",
        params![ctx.account, ctx.region, default.to_string()],
    )?;
    let raw: String = db.query_row(
        "SELECT document FROM xray_indexing_rules WHERE account=?1 AND region=?2",
        params![ctx.account, ctx.region],
        |r| r.get(0),
    )?;
    let mut rule: Value = serde_json::from_str(&raw)?;
    if action == "GetIndexingRules" {
        return Ok(json!({"IndexingRules":[rule]}));
    }
    if required(input, "Name")? != "Default" {
        return Err(Error::new(
            "ResourceNotFoundException",
            "Indexing rule does not exist",
        ));
    }
    let configuration = input["Rule"]
        .as_object()
        .filter(|v| v.len() == 1 && v.contains_key("Probabilistic"))
        .ok_or_else(|| invalid("Rule must contain only Probabilistic"))?;
    let probabilistic = &configuration["Probabilistic"];
    if !probabilistic
        .as_object()
        .is_some_and(|v| v.len() == 1 && v.contains_key("DesiredSamplingPercentage"))
    {
        return Err(invalid(
            "Probabilistic must contain DesiredSamplingPercentage",
        ));
    }
    let percentage = number(probabilistic, "DesiredSamplingPercentage")?;
    if !(0.0..=100.0).contains(&percentage) {
        return Err(invalid(
            "DesiredSamplingPercentage must be between 0 and 100",
        ));
    }
    // Indexing rules apply to the CloudWatchLogs destination, not direct X-Ray ingestion.
    rule["ModifiedAt"] = json!(now());
    rule["Rule"]["Probabilistic"] =
        json!({"DesiredSamplingPercentage":percentage,"ActualSamplingPercentage":percentage});
    db.execute(
        "UPDATE xray_indexing_rules SET document=?3 WHERE account=?1 AND region=?2",
        params![ctx.account, ctx.region, rule.to_string()],
    )?;
    Ok(json!({"IndexingRule":rule}))
}

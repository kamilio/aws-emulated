use super::*;

/// Private service handoff. All dimensions and their retry receipt commit together.
pub fn publish(store: &Store, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let id = required(input, "Id")?;
    uuid::Uuid::parse_str(id).map_err(|_| invalid("Invalid metric batch Id"))?;
    let metrics = &input["Metrics"];
    let document = metrics.to_string();
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let saved:Option<String>=tx.query_row("SELECT document FROM cloudwatch_metric_receipts WHERE account=?1 AND region=?2 AND id=?3",params![ctx.account,ctx.region,id],|r|r.get(0)).optional()?;
    if let Some(saved) = saved {
        if saved != document {
            return Err(invalid(
                "Metric batch Id was already used with different data",
            ));
        }
        return Ok(json!({}));
    }
    put(&tx, ctx, metrics)?;
    tx.execute(
        "INSERT INTO cloudwatch_metric_receipts(account,region,id,document) VALUES(?1,?2,?3,?4)",
        params![ctx.account, ctx.region, id, document],
    )?;
    tx.commit()?;
    Ok(json!({}))
}

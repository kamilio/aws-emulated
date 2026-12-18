use super::*;

pub(crate) fn read(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    if !input.is_object() {
        return Err(invalid("Request must be a JSON object"));
    }
    let source = required(input, "source")?;
    let parts: Vec<_> = source.splitn(6, ':').collect();
    if parts.len() != 6
        || parts[0] != "arn"
        || parts[1].is_empty()
        || parts[2] != "cloudtrail"
        || parts[3].is_empty()
        || parts[4].len() != 12
        || !parts[4].bytes().all(|byte| byte.is_ascii_digit())
        || !parts[5]
            .strip_prefix("eventdatastore/")
            .is_some_and(|id| uuid::Uuid::parse_str(id).is_ok())
    {
        return Err(invalid("Invalid event data store ARN"));
    }
    let raw: String = db
        .query_row(
            "SELECT document FROM cloudtrail_stores WHERE arn=?1 AND account=?2 AND region=?3 AND deleted IS NULL",
            params![source, ctx.account, ctx.region],
            |row| row.get(0),
        )
        .optional()?
        .ok_or_else(|| Error::new("ResourceNotFoundException", "CloudTrail event data store not found"))?;
    let lake: Value = serde_json::from_str(&raw)?;
    if !["start", "end", "highWater", "time", "cursor"]
        .iter()
        .any(|key| input.get(key).is_some())
    {
        let high_water: i64 = db.query_row(
            "SELECT coalesce(max(rowid),0) FROM cloudtrail_store_events",
            [],
            |row| row.get(0),
        )?;
        return Ok(json!({"lake":lake,"highWater":high_water}));
    }
    let integer = |key: &str| {
        input[key]
            .as_i64()
            .ok_or_else(|| invalid(format!("{key} must be an integer")))
    };
    let start = integer("start")?;
    let end = integer("end")?;
    let high_water = integer("highWater")?;
    let mut cursor = integer("cursor")?;
    // Event timestamps originate in whole milliseconds. Keep the wire cursor exact.
    let mut time = integer("time")?;
    let current = now();
    if start > end || end as f64 > current * 1000. || high_water < 0 || cursor < 0 {
        return Err(invalid("Invalid import range or cursor"));
    }
    let retention = lake["RetentionPeriod"]
        .as_i64()
        .filter(|days| *days > 0)
        .ok_or_else(|| invalid("Missing store retention"))?;
    let oldest = current - retention as f64 * 86400.;
    let mut statement = db.prepare_cached(
        "SELECT time,rowid,document FROM cloudtrail_store_events WHERE arn=?1 AND time>=max(?2,?5,?7) AND time<=?3 AND rowid<=?4 AND (time,rowid)>(?5,?6) ORDER BY time,rowid LIMIT 101",
    )?;
    let mut rows = statement.query(params![
        source,
        start as f64 / 1000.,
        end as f64 / 1000.,
        high_water,
        time as f64 / 1000.,
        cursor,
        oldest
    ])?;
    let mut events = Vec::new();
    let mut bytes = 0;
    let mut first = None;
    let mut more = false;
    while let Some(row) = rows.next()? {
        let stamp: f64 = row.get(0)?;
        let ms = (stamp * 1000.).round() as i64;
        let message: String = row.get(2)?;
        if events.len() == 100
            || bytes + message.len() + 26 * (events.len() + 1) > 1048576
            || ms - *first.get_or_insert(ms) >= 86400000
        {
            if events.is_empty() {
                return Err(invalid("Source event exceeds the import batch size limit"));
            }
            more = true;
            break;
        }
        bytes += message.len();
        time = ms;
        cursor = row.get(1)?;
        events.push(json!({"timestamp":ms,"message":message}));
    }
    Ok(json!({"events":events,"time":time,"cursor":cursor,"more":more}))
}

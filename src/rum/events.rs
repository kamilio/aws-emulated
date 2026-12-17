//! Durable RUM telemetry. Metadata follows the open-source aws-rum-web schema.
use super::*;

pub(super) fn migrate(db: &Connection) -> Result<(), Error> {
    db.execute_batch("CREATE TABLE IF NOT EXISTS rum_events(seq INTEGER PRIMARY KEY AUTOINCREMENT, account TEXT NOT NULL, region TEXT NOT NULL, monitor TEXT NOT NULL, event_id TEXT NOT NULL, timestamp REAL NOT NULL, document TEXT NOT NULL, UNIQUE(account,region,monitor,event_id)); CREATE INDEX IF NOT EXISTS rum_events_page ON rum_events(account,region,monitor,seq); CREATE INDEX IF NOT EXISTS rum_monitors_id ON rum_monitors(account,region,json_extract(document,'$.Id'));")?;
    Ok(())
}
fn uuid(input: &Value, key: &str) -> Result<(), Error> {
    let value = text(input, key)?;
    if value.len() != 36 || uuid::Uuid::parse_str(value).is_err() {
        return Err(invalid(format!("{key} must be a UUID")));
    }
    Ok(())
}
fn object(input: &Value, key: &str) -> Result<Value, Error> {
    let value = input
        .get(key)
        .ok_or_else(|| invalid(format!("{key} is required")))?;
    // REST JSON jsonvalue members arrive as serialized JSON strings.
    let decoded = match value.as_str() {
        Some(s) => {
            serde_json::from_str(s).map_err(|_| invalid(format!("{key} must contain JSON")))?
        }
        None => value.clone(),
    };
    if !decoded.is_object() {
        return Err(invalid(format!("{key} must contain an object")));
    }
    Ok(decoded)
}
pub(super) fn put(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    uuid(input, "Id")?;
    uuid(input, "BatchId")?;
    let id = text(input, "Id")?;
    let monitor: Option<String> = db.query_row("SELECT document FROM rum_monitors WHERE account=?1 AND region=?2 AND json_extract(document,'$.Id')=?3", params![ctx.account,ctx.region,id],|r|r.get(0)).optional()?;
    let monitor: Value = serde_json::from_str(&monitor.ok_or_else(|| resource_error(id, false))?)?;
    let app = object(input, "AppMonitorDetails")?;
    for key in ["id", "name", "version"] {
        if app.get(key).is_some_and(|v| !v.is_string()) {
            return Err(invalid(format!("AppMonitorDetails.{key} must be a string")));
        }
    }
    let user = object(input, "UserDetails")?;
    for key in ["userId", "sessionId"] {
        if user.get(key).is_some() {
            uuid(&user, key)?;
        }
    }
    let session = if input.get("SessionMetadata").is_some() {
        object(input, "SessionMetadata")?
    } else {
        json!({})
    };
    let events = input
        .get("RumEvents")
        .and_then(Value::as_array)
        .ok_or_else(|| invalid("RumEvents must be an array"))?;
    let definitions = super::metrics::load(db, ctx, id)?;
    for event in events {
        uuid(event, "id")?;
        let timestamp = event
            .get("timestamp")
            .and_then(Value::as_f64)
            .filter(|v| v.is_finite() && *v >= 0.)
            .ok_or_else(|| invalid("timestamp must be epoch seconds"))?;
        let kind = text(event, "type")?;
        let details = object(event, "details")?;
        let mut metadata = session.clone();
        if event.get("metadata").is_some() {
            metadata
                .as_object_mut()
                .unwrap()
                .extend(object(event, "metadata")?.as_object().unwrap().clone());
        }
        let document = json!({"event_id":event["id"],"event_timestamp":timestamp*1000.,"event_type":kind,"event_details":details,"metadata":metadata,"application_id":id,"application_version":app.get("version").cloned().unwrap_or(Value::Null),"application_name":monitor["Name"],"user_details":user});
        let inserted = db.execute("INSERT INTO rum_events(account,region,monitor,event_id,timestamp,document) VALUES(?1,?2,?3,?4,?5,?6) ON CONFLICT(account,region,monitor,event_id) DO NOTHING",params![ctx.account,ctx.region,id,text(event,"id")?,timestamp,document.to_string()])?;
        if inserted != 0 {
            super::metrics::emit(db, ctx, &definitions, &document, timestamp)?;
        }
    }
    Ok(json!({}))
}
fn matches(event: &Value, filters: &[Value]) -> bool {
    filters.iter().all(|filter| {
        let name = filter["Name"].as_str().unwrap();
        let values = filter["Values"].as_array().unwrap();
        let field = match name {
            "Browser" => "browserName",
            "Device" => "deviceType",
            "Country" => "countryCode",
            "Page" => "pageId",
            "OS" => "osName",
            _ => "",
        };
        if name == "Invert" {
            !values.iter().any(|v| {
                [
                    "browserName",
                    "deviceType",
                    "countryCode",
                    "pageId",
                    "osName",
                ]
                .iter()
                .any(|k| event["metadata"][k] == *v)
                    || event["event_type"] == *v
            })
        } else {
            values.contains(if name == "EventType" {
                &event["event_type"]
            } else {
                &event["metadata"][field]
            })
        }
    })
}
pub(super) fn query(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let monitor = get(db, ctx, text(input, "Name")?)?;
    let id = text(&monitor, "Id")?;
    let after = input["TimeRange"]["After"]
        .as_i64()
        .filter(|v| *v >= 0)
        .ok_or_else(|| invalid("TimeRange.After must be nonnegative epoch seconds"))?;
    let before = input["TimeRange"]
        .get("Before")
        .map(|v| {
            v.as_i64()
                .filter(|v| *v >= after)
                .ok_or_else(|| invalid("TimeRange.Before must be at least After"))
        })
        .transpose()?;
    let filters = input
        .get("Filters")
        .map(|v| {
            v.as_array()
                .ok_or_else(|| invalid("Filters must be an array"))
        })
        .transpose()?
        .cloned()
        .unwrap_or_default();
    for f in &filters {
        if ![
            "Browser",
            "Device",
            "Country",
            "Page",
            "OS",
            "EventType",
            "Invert",
        ]
        .contains(&text(f, "Name")?)
            || !f["Values"]
                .as_array()
                .is_some_and(|vs| vs.iter().all(Value::is_string))
        {
            return Err(invalid("Invalid query filter"));
        }
    }
    let limit = input
        .get("MaxResults")
        .map(|v| {
            v.as_u64()
                .filter(|v| *v <= 100)
                .ok_or_else(|| invalid("MaxResults must be 0..100"))
        })
        .transpose()?
        .unwrap_or(100)
        .max(1) as usize;
    let scope = json!([ctx.account, ctx.region, id, after, before, filters]);
    let (end, watermark, last) = if let Some(token) = input.get("NextToken") {
        let token = token
            .as_str()
            .filter(|s| s.len() < 16384)
            .ok_or_else(|| invalid("Invalid NextToken"))?;
        let decoded: Value = serde_json::from_slice(
            &URL_SAFE_NO_PAD
                .decode(token)
                .map_err(|_| invalid("Invalid NextToken"))?,
        )
        .map_err(|_| invalid("Invalid NextToken"))?;
        if decoded["scope"] != scope {
            return Err(invalid("NextToken belongs to another query"));
        }
        (
            decoded["end"]
                .as_i64()
                .ok_or_else(|| invalid("Invalid NextToken"))?,
            decoded["watermark"]
                .as_i64()
                .ok_or_else(|| invalid("Invalid NextToken"))?,
            decoded["last"]
                .as_i64()
                .ok_or_else(|| invalid("Invalid NextToken"))?,
        )
    } else {
        (
            before.unwrap_or_else(|| {
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs() as i64
            }),
            db.query_row("SELECT COALESCE(MAX(seq),0) FROM rum_events", [], |r| {
                r.get::<_, i64>(0)
            })?,
            0,
        )
    };
    let mut statement = db.prepare("SELECT seq,document FROM rum_events WHERE account=?1 AND region=?2 AND monitor=?3 AND timestamp>=?4 AND timestamp<=?5 AND seq>?6 AND seq<=?7 ORDER BY seq")?;
    let mut rows = statement.query(params![
        ctx.account,
        ctx.region,
        id,
        after,
        end,
        last,
        watermark
    ])?;
    let mut events = Vec::new();
    let mut cursor = last;
    let mut more = false;
    while let Some(row) = rows.next()? {
        let seq: i64 = row.get(0)?;
        let document: String = row.get(1)?;
        if !filters.is_empty() && !matches(&serde_json::from_str(&document)?, &filters) {
            continue;
        }
        if events.len() == limit {
            more = true;
            break;
        }
        events.push(document);
        cursor = seq;
    }
    let mut output = json!({"Events":events});
    if more {
        output["NextToken"] = json!(URL_SAFE_NO_PAD.encode(
            json!({"scope":scope,"end":end,"watermark":watermark,"last":cursor}).to_string()
        ));
    }
    Ok(output)
}

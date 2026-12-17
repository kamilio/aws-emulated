#[cfg(feature = "discovery")]
mod discovered;
mod export;
mod otel;
mod statistics;
#[cfg(feature = "discovery")]
pub use discovered::deliver as deliver_discovered;
pub use export::deliver;
pub(crate) use export::enqueue;

use super::{Connection, Context, Error, OptionalExtension, Value, invalid, json, now, params};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use std::collections::BTreeMap;

fn required<'a>(input: &'a Value, key: &str) -> Result<&'a str, Error> {
    input[key]
        .as_str()
        .filter(|v| !v.trim().is_empty())
        .ok_or_else(|| {
            Error::new(
                "MissingParameter",
                format!("The parameter {key} is required"),
            )
        })
}
fn name(input: &Value) -> Result<&str, Error> {
    let name = required(input, "Name")?;
    if name.len() > 255
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
    {
        return Err(invalid("Invalid Name"));
    }
    Ok(name)
}
fn missing() -> Error {
    let mut error = Error::new("ResourceNotFoundException", "Metric stream does not exist");
    error.status = axum::http::StatusCode::NOT_FOUND;
    error
}
fn load(db: &Connection, ctx: &Context, name: &str) -> Result<Option<Value>, Error> {
    let saved: Option<String> = db.query_row(
        "SELECT document FROM cloudwatch_metric_streams WHERE account=?1 AND region=?2 AND name=?3",
        params![ctx.account, ctx.region, name], |row| row.get(0)).optional()?;
    saved
        .map(|v| serde_json::from_str(&v).map_err(Error::from))
        .transpose()
}
fn valid_filter_name(name: &str) -> bool {
    name.len() <= 255 && !name.trim().is_empty() && name.bytes().all(|b| (32..=126).contains(&b))
}

pub(super) fn filters(input: &Value, field: &str) -> Result<Value, Error> {
    let Some(value) = input.get(field) else {
        return Ok(json!([]));
    };
    for filter in value
        .as_array()
        .ok_or_else(|| invalid(format!("{field} must be a list")))?
    {
        let namespace = required(filter, "Namespace")?;
        if namespace.starts_with(':') || !valid_filter_name(namespace) {
            return Err(invalid("Invalid filter namespace"));
        }
        if let Some(names) = filter.get("MetricNames") {
            for metric in names
                .as_array()
                .ok_or_else(|| invalid("MetricNames must be a list"))?
            {
                if !metric.as_str().is_some_and(valid_filter_name) {
                    return Err(invalid("Invalid MetricNames entry"));
                }
            }
        }
    }
    Ok(value.clone())
}
fn statistics(input: &Value, format: &str) -> Result<Value, Error> {
    let Some(value) = input.get("StatisticsConfigurations") else {
        return Ok(json!([]));
    };
    for config in value
        .as_array()
        .ok_or_else(|| invalid("StatisticsConfigurations must be a list"))?
    {
        for metric in config["IncludeMetrics"]
            .as_array()
            .filter(|v| !v.is_empty())
            .ok_or_else(|| invalid("StatisticsConfigurations requires IncludeMetrics"))?
        {
            required(metric, "Namespace")?;
            required(metric, "MetricName")?;
        }
        for stat in config["AdditionalStatistics"]
            .as_array()
            .filter(|v| !v.is_empty() && v.len() <= 20)
            .ok_or_else(|| invalid("StatisticsConfigurations requires AdditionalStatistics"))?
        {
            let statistic = stat
                .as_str()
                .and_then(statistics::Statistic::parse)
                .ok_or_else(|| invalid("Invalid AdditionalStatistics entry"))?;
            if format != "json" && !statistic.is_percentile() {
                return Err(invalid(
                    "OpenTelemetry streams support only percentile additional statistics",
                ));
            }
        }
    }
    Ok(value.clone())
}

pub(super) fn put_bound(
    db: &Connection,
    ctx: &Context,
    input: &Value,
    discovery: bool,
) -> Result<Value, Error> {
    let name = name(input)?;
    let firehose = required(input, "FirehoseArn")?;
    let role = required(input, "RoleArn")?;
    let format = required(input, "OutputFormat")?;
    if !matches!(format, "json" | "opentelemetry0.7" | "opentelemetry1.0") {
        return Err(invalid("Invalid OutputFormat"));
    }
    let include = filters(input, "IncludeFilters")?;
    let exclude = filters(input, "ExcludeFilters")?;
    if !include.as_array().expect("filters").is_empty()
        && !exclude.as_array().expect("filters").is_empty()
    {
        return Err(Error::new(
            "InvalidParameterCombination",
            "IncludeFilters and ExcludeFilters cannot both be specified",
        ));
    }
    let total_names: usize = [&include, &exclude]
        .into_iter()
        .flat_map(|list| list.as_array().expect("validated filters"))
        .map(|filter| 1 + filter["MetricNames"].as_array().map_or(0, Vec::len))
        .sum();
    if total_names > 1000 {
        return Err(invalid("Metric stream filters allow 1000 namespace and metric names combined"));
    }
    let statistics = statistics(input, format)?;
    let linked = input
        .get("IncludeLinkedAccountsMetrics")
        .map(|v| {
            v.as_bool()
                .ok_or_else(|| invalid("IncludeLinkedAccountsMetrics must be a boolean"))
        })
        .transpose()?
        .unwrap_or(false);
    let saved = load(db, ctx, name)?;
    let tags = if saved.is_none() {
        super::dashboards::tags(input.get("Tags"))?
    } else {
        BTreeMap::new()
    };
    let clock = now();
    let arn = format!(
        "arn:{}:cloudwatch:{}:{}:metric-stream/{name}",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    let doc = json!({"Name":name,"Arn":arn,"FirehoseArn":firehose,"RoleArn":role,"OutputFormat":format,
        "IncludeFilters":include,"ExcludeFilters":exclude,"StatisticsConfigurations":statistics,
        "IncludeLinkedAccountsMetrics":linked,"CreationDate":saved.as_ref().map(|v| v["CreationDate"].clone()).unwrap_or(json!(clock)),
        "State":saved.as_ref().map(|v| v["State"].clone()).unwrap_or(json!("running")),"LastUpdateDate":clock});
    db.execute("INSERT INTO cloudwatch_metric_streams(account,region,name,document,tags,remote_firehose) VALUES(?1,?2,?3,?4,?5,?6) ON CONFLICT(account,region,name) DO UPDATE SET document=excluded.document",
        params![ctx.account,ctx.region,name,doc.to_string(),serde_json::to_string(&tags)?,discovery && !cfg!(feature = "firehose")])?;
    Ok(json!({"Arn":arn}))
}

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    match action {
        "PutMetricStream" => put_bound(db, ctx, input, false),
        "GetMetricStream" => load(db, ctx, name(input)?)?.ok_or_else(missing),
        "DeleteMetricStream" => {
            db.execute(
                "DELETE FROM cloudwatch_metric_streams WHERE account=?1 AND region=?2 AND name=?3",
                params![ctx.account, ctx.region, required(input, "Name")?],
            )?;
            Ok(json!({}))
        }
        "StartMetricStreams" | "StopMetricStreams" => {
            let names = input["Names"]
                .as_array()
                .filter(|v| !v.is_empty())
                .ok_or_else(|| Error::new("MissingParameter", "Names is required"))?;
            let mut streams = Vec::new();
            for name in names {
                let name = name
                    .as_str()
                    .ok_or_else(|| invalid("Names must contain strings"))?;
                let stream = load(db, ctx, name)?
                    .ok_or_else(|| invalid(format!("Metric stream {name} does not exist")))?;
                streams.push((name, stream));
            }
            let clock = now();
            for (name, mut stream) in streams {
                stream["State"] = json!(if action == "StartMetricStreams" {
                    "running"
                } else {
                    "stopped"
                });
                stream["LastUpdateDate"] = json!(clock);
                db.execute("UPDATE cloudwatch_metric_streams SET document=?4 WHERE account=?1 AND region=?2 AND name=?3", params![ctx.account,ctx.region,name,stream.to_string()])?;
            }
            Ok(json!({}))
        }
        "ListMetricStreams" => list(db, ctx, input),
        "TagResource" | "UntagResource" | "ListTagsForResource" => tags(db, ctx, action, input),
        _ => Err(Error::unsupported(action)),
    }
}

fn list(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let bad_token = || {
        Error::new(
            "InvalidNextToken",
            "Invalid metric stream pagination token or page size",
        )
    };
    let limit = input
        .get("MaxResults")
        .map(|v| {
            v.as_i64()
                .filter(|v| (1..=500).contains(v))
                .ok_or_else(bad_token)
        })
        .transpose()?
        .unwrap_or(500);
    let after = if let Some(token) = input.get("NextToken") {
        let bytes = URL_SAFE_NO_PAD
            .decode(token.as_str().ok_or_else(bad_token)?)
            .map_err(|_| bad_token())?;
        let token: Value = serde_json::from_slice(&bytes).map_err(|_| bad_token())?;
        if token["account"] != ctx.account
            || token["region"] != ctx.region
            || token["kind"] != "metric-streams"
        {
            return Err(bad_token());
        }
        token["after"]
            .as_str()
            .filter(|v| !v.is_empty())
            .ok_or_else(bad_token)?
            .to_owned()
    } else {
        String::new()
    };
    let mut statement = db.prepare("SELECT document FROM cloudwatch_metric_streams WHERE account=?1 AND region=?2 AND name>?3 ORDER BY name LIMIT ?4")?;
    let mut entries = statement
        .query_map(params![ctx.account, ctx.region, after, limit + 1], |row| {
            row.get::<_, String>(0)
        })?
        .map(|row| Ok(serde_json::from_str::<Value>(&row?)?))
        .collect::<Result<Vec<_>, Error>>()?;
    let more = entries.len() > limit as usize;
    entries.truncate(limit as usize);
    let token = if more {
        Some(URL_SAFE_NO_PAD.encode(json!({"kind":"metric-streams","account":ctx.account,"region":ctx.region,"after":entries.last().expect("page")["Name"]}).to_string()))
    } else {
        None
    };
    for entry in &mut entries {
        entry.as_object_mut().expect("stream").retain(|key, _| {
            matches!(
                key.as_str(),
                "Arn"
                    | "Name"
                    | "FirehoseArn"
                    | "State"
                    | "OutputFormat"
                    | "CreationDate"
                    | "LastUpdateDate"
            )
        });
    }
    let mut output = json!({"Entries":entries});
    if let Some(token) = token {
        output["NextToken"] = json!(token);
    }
    Ok(output)
}

fn tags(db: &Connection, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    let arn = required(input, "ResourceARN")?;
    let prefix = format!(
        "arn:{}:cloudwatch:{}:{}:metric-stream/",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    let name = arn.strip_prefix(&prefix).ok_or_else(missing)?;
    let saved: Option<String> = db
        .query_row(
            "SELECT tags FROM cloudwatch_metric_streams WHERE account=?1 AND region=?2 AND name=?3",
            params![ctx.account, ctx.region, name],
            |row| row.get(0),
        )
        .optional()?;
    let mut tags: BTreeMap<String, String> = serde_json::from_str(&saved.ok_or_else(missing)?)?;
    if action == "ListTagsForResource" {
        return Ok(
            json!({"Tags":tags.into_iter().map(|(key,value)|json!({"Key":key,"Value":value})).collect::<Vec<_>>()}),
        );
    }
    if action == "TagResource" {
        if input.get("Tags").is_none() {
            return Err(invalid("Tags is required"));
        }
        tags.extend(super::dashboards::tags(input.get("Tags"))?);
        if tags.len() > 50 {
            return Err(invalid("A metric stream can have at most 50 tags"));
        }
    } else {
        let keys = input["TagKeys"]
            .as_array()
            .filter(|v| v.len() <= 50)
            .ok_or_else(|| invalid("TagKeys must contain at most 50 keys"))?;
        for key in keys {
            tags.remove(key.as_str().ok_or_else(|| invalid("Invalid tag key"))?);
        }
    }
    db.execute(
        "UPDATE cloudwatch_metric_streams SET tags=?4 WHERE account=?1 AND region=?2 AND name=?3",
        params![ctx.account, ctx.region, name, serde_json::to_string(&tags)?],
    )?;
    Ok(json!({}))
}

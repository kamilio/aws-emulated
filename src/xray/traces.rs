use super::*;
const RETENTION: f64 = 30.0 * 86400.0;
fn hex(value: &str, n: usize) -> bool {
    value.len() == n
        && value
            .bytes()
            .all(|v| v.is_ascii_digit() || (b'a'..=b'f').contains(&v))
}
fn trace_id(value: &str) -> bool {
    hex(value, 32)
        || value
            .strip_prefix("1-")
            .unwrap_or(value)
            .split_once('-')
            .is_some_and(|(a, b)| hex(a, 8) && hex(b, 24))
}
fn validate(document: &str) -> Result<Value, Error> {
    if document.len() > 64 * 1024 {
        return Err(invalid("A segment document cannot exceed 64 KiB"));
    }
    let node: Value =
        serde_json::from_str(document).map_err(|_| invalid("Invalid segment JSON"))?;
    if !node.is_object() {
        return Err(invalid("Segment must be an object"));
    }
    if !trace_id(required(&node, "trace_id")?) {
        return Err(invalid("Invalid trace_id"));
    }
    if !hex(required(&node, "id")?, 16) {
        return Err(invalid("Invalid segment id"));
    }
    if required(&node, "name")?.chars().count() > 200 {
        return Err(invalid("Segment name exceeds 200 characters"));
    }
    let start = number(&node, "start_time")?;
    if node.get("end_time").is_some() && number(&node, "end_time")? < start {
        return Err(invalid("end_time is before start_time"));
    }
    Ok(node)
}
pub(super) fn put(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let documents = list(input, "TraceSegmentDocuments", 100)?;
    if documents.is_empty() {
        return Err(invalid("TraceSegmentDocuments cannot be empty"));
    }
    if documents.iter().any(|v| !v.is_string()) {
        return Err(invalid("TraceSegmentDocuments must contain JSON strings"));
    }
    let mut rejected = Vec::new();
    let mut search = search::Ingestion::new(db, ctx)?;
    let mut affected = BTreeSet::new();
    for document in documents {
        let raw = document.as_str().expect("document string");
        let node = match validate(raw) {
            Ok(node) => node,
            Err(error) => {
                let id = serde_json::from_str::<Value>(raw)
                    .ok()
                    .and_then(|v| v["id"].as_str().map(str::to_owned))
                    .unwrap_or_default();
                rejected
                    .push(json!({"Id":id,"ErrorCode":"InvalidSegment","Message":error.message}));
                continue;
            }
        };
        let trace = required(&node, "trace_id")?;
        let id = required(&node, "id")?;
        let start = number(&node, "start_time")?;
        let end = node["end_time"].as_f64().unwrap_or(start);
        if !search.accept(trace, raw) {
            continue;
        }
        db.execute(
            "INSERT OR IGNORE INTO xray_traces(account,region,id,start,end) VALUES(?1,?2,?3,?4,?5)",
            params![ctx.account, ctx.region, trace, start, end],
        )?;
        db.execute("INSERT INTO xray_segments(account,region,trace,id,start,end,document) VALUES(?1,?2,?3,?4,?5,?6,?7) ON CONFLICT(account,region,trace,id) DO UPDATE SET start=excluded.start,end=excluded.end,document=excluded.document",params![ctx.account,ctx.region,trace,id,start,end,raw])?;
        affected.insert(trace.to_owned());
    }
    search.flush(db, ctx)?;
    let has_groups: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM xray_groups WHERE account=?1 AND region=?2 AND (name!='Default' OR json_extract(document,'$.InsightsConfiguration.InsightsEnabled')=1))",params![ctx.account,ctx.region],|r|r.get(0))?;
    let mut ingested = Vec::new();
    for trace in affected {
        db.execute("UPDATE xray_traces SET (start,end)=(SELECT min(start),max(end) FROM xray_segments WHERE account=?1 AND region=?2 AND trace=?3) WHERE account=?1 AND region=?2 AND id=?3",params![ctx.account,ctx.region,trace])?;
        if has_groups {
            let (start, end): (f64, f64) = db.query_row(
                "SELECT start,end FROM xray_traces WHERE account=?1 AND region=?2 AND id=?3",
                params![ctx.account, ctx.region, trace],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?;
            let segments = nodes(db, ctx, &trace)?;
            ingested.push((summary(&trace, start, end, &segments), segments));
        }
    }
    if has_groups {
        ingested.sort_by(|a,b| a.0["StartTime"].as_f64().partial_cmp(&b.0["StartTime"].as_f64()).unwrap());
        groups::ingest(db, ctx, &ingested)?;
    }
    db.execute("DELETE FROM xray_insights WHERE account=?1 AND region=?2 AND json_extract(document,'$.LastUpdateTime')<?3",
        params![ctx.account,ctx.region,now()-RETENTION])?;
    db.execute(
        "DELETE FROM xray_traces WHERE account=?1 AND region=?2 AND end<?3",
        params![ctx.account, ctx.region, now() - RETENTION],
    )?;
    db.execute("DELETE FROM xray_traces WHERE account=?1 AND region=?2 AND id IN (SELECT id FROM xray_traces WHERE account=?1 AND region=?2 ORDER BY start DESC,id LIMIT -1 OFFSET 10000)",params![ctx.account,ctx.region])?;
    Ok(json!({"UnprocessedTraceSegments":rejected}))
}
pub(super) fn ids(input: &Value, max: usize) -> Result<Vec<&str>, Error> {
    list(input, "TraceIds", max)?
        .iter()
        .map(|v| {
            v.as_str()
                .filter(|s| trace_id(s))
                .ok_or_else(|| invalid("Invalid trace ID"))
        })
        .collect()
}
fn documents(db: &Connection, ctx: &Context, id: &str) -> Result<Vec<(String, String)>, Error> {
    let mut stmt=db.prepare("SELECT id,document FROM xray_segments WHERE account=?1 AND region=?2 AND trace=?3 ORDER BY start,id")?;
    stmt.query_map(params![ctx.account, ctx.region, id], |r| {
        Ok((r.get(0)?, r.get(1)?))
    })?
    .collect::<Result<_, _>>()
    .map_err(Error::from)
}
pub(super) fn batch(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    if input.get("NextToken").is_some() {
        return Err(invalid("BatchGetTraces does not support pagination"));
    }
    let mut traces = Vec::new();
    let mut seen = BTreeSet::new();
    for id in ids(input, 5)? {
        if !seen.insert(id) {
            continue;
        }
        let bounds:Option<(f64,f64)>=db.query_row("SELECT start,end FROM xray_traces WHERE account=?1 AND region=?2 AND id=?3 AND end>=?4",params![ctx.account,ctx.region,id,now()-RETENTION],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
        if let Some((start, end)) = bounds {
            traces.push(json!({"Id":id,"Duration":end-start,"Segments":documents(db,ctx,id)?.into_iter().map(|(id,document)|json!({"Id":id,"Document":document})).collect::<Vec<_>>()}))
        }
    }
    Ok(json!({"Traces":traces,"UnprocessedTraceIds":[]}))
}
#[derive(Clone)]
pub(super) struct Segment {
    pub id: String,
    pub parent: String,
    pub name: String,
    pub start: f64,
    pub end: f64,
    pub fault: bool,
    pub error: bool,
    pub throttle: bool,
    pub kind: Option<String>,
    pub http: Value,
    pub annotations: Value,
}
fn collect(
    value: &Value,
    parent: &str,
    explicit: &BTreeSet<&str>,
    out: &mut BTreeMap<String, Segment>,
) {
    let id = value["id"].as_str().unwrap_or_default();
    if let (Some(start), Some(end)) = (value["start_time"].as_f64(), value["end_time"].as_f64()) {
        if !id.is_empty() && end >= start {
            let kind = value["origin"].as_str().map(str::to_owned).or_else(|| {
                (value.get("aws").is_none()
                    && (value["http"]["response"].get("status").is_some()
                        || value["http"]["request"].get("url").is_some()))
                .then(|| "client".into())
            });
            out.insert(
                id.into(),
                Segment {
                    id: id.into(),
                    parent: value["parent_id"].as_str().unwrap_or(parent).into(),
                    name: value["name"].as_str().unwrap_or_default().into(),
                    start,
                    end,
                    fault: value["fault"] == true,
                    error: value["error"] == true,
                    throttle: value["throttle"] == true,
                    kind,
                    http: value["http"].clone(),
                    annotations: value["annotations"].clone(),
                },
            );
        }
    }
    for child in value["subsegments"].as_array().into_iter().flatten() {
        if !explicit.contains(child["id"].as_str().unwrap_or_default()) {
            collect(child, id, explicit, out)
        }
    }
}
pub(super) fn nodes(db: &Connection, ctx: &Context, id: &str) -> Result<Vec<Segment>, Error> {
    let documents = documents(db, ctx, id)?
        .into_iter()
        .map(|(_, raw)| serde_json::from_str::<Value>(&raw))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(flatten(&documents))
}
pub(super) fn flatten(documents: &[Value]) -> Vec<Segment> {
    // A separately submitted subsegment replaces its whole older embedded subtree.
    let explicit = documents.iter().filter_map(|v| v["id"].as_str()).collect();
    let mut out = BTreeMap::new();
    for document in documents {
        collect(document, "", &explicit, &mut out)
    }
    let mut nodes = out.into_values().collect::<Vec<_>>();
    nodes.sort_by(|a, b| a.start.total_cmp(&b.start).then_with(|| a.id.cmp(&b.id)));
    nodes
}
fn summary(id: &str, start: f64, end: f64, nodes: &[Segment]) -> Value {
    let entry = nodes.iter().find(|n| n.parent.is_empty());
    let mut summary = json!({"Id":id,"StartTime":start,"Duration":end-start,"ResponseTime":end-start,"HasError":nodes.iter().any(|n|n.error),"HasFault":nodes.iter().any(|n|n.fault),"HasThrottle":nodes.iter().any(|n|n.throttle)});
    let mut services = BTreeMap::new();
    for node in nodes {
        let service = services
            .entry(&node.name)
            .or_insert_with(|| json!({"Name":node.name}));
        if let Some(kind) = &node.kind {
            service["Type"] = json!(kind)
        }
    }
    summary["ServiceIds"] = json!(services.into_values().collect::<Vec<_>>());
    if let Some(entry) = entry {
        summary["EntryPoint"] = json!({"Name":entry.name});
        let mut annotations = serde_json::Map::new();
        for (key, value) in entry.annotations.as_object().into_iter().flatten() {
            let kind = if value.is_string() {
                "StringValue"
            } else if value.is_number() {
                "NumberValue"
            } else if value.is_boolean() {
                "BooleanValue"
            } else {
                continue;
            };
            annotations.insert(key.clone(), json!([{"AnnotationValue":{kind:value}}]));
        }
        if !annotations.is_empty() {
            summary["Annotations"] = Value::Object(annotations)
        }
    }
    if let Some(node) = entry
        .filter(|n| !n.http.is_null())
        .or_else(|| nodes.iter().find(|n| !n.http.is_null()))
    {
        let mut http = json!({});
        for (path, key) in [
            ("/request/method", "HttpMethod"),
            ("/request/url", "HttpURL"),
            ("/request/client_ip", "ClientIp"),
            ("/response/status", "HttpStatus"),
        ] {
            if let Some(value) = node.http.pointer(path) {
                http[key] = value.clone()
            }
        }
        if http.as_object().is_some_and(|m| !m.is_empty()) {
            summary["Http"] = http
        }
    }
    summary
}
pub(super) fn window(input: &Value) -> Result<(f64, f64), Error> {
    let start = number(input, "StartTime")?;
    let end = number(input, "EndTime")?;
    if end <= start {
        return Err(invalid("EndTime must be later than StartTime"));
    }
    Ok((start, end))
}
fn within(
    db: &Connection,
    ctx: &Context,
    start: f64,
    end: f64,
) -> Result<Vec<(String, f64, f64)>, Error> {
    let mut stmt=db.prepare("SELECT id,start,end FROM xray_traces WHERE account=?1 AND region=?2 AND start<=?4 AND end>=?3 AND end>=?5 ORDER BY start DESC,id")?;
    stmt.query_map(
        params![ctx.account, ctx.region, start, end, now() - RETENTION],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    )?
    .collect::<Result<_, _>>()
    .map_err(Error::from)
}
pub(super) fn summaries(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let (start, end) = window(input)?;
    if input["Sampling"] == true || input.get("SamplingStrategy").is_some() {
        return Err(Error::unsupported("X-Ray summary sampling"));
    }
    if input
        .get("TimeRangeType")
        .is_some_and(|v| !matches!(v.as_str(), Some("TraceId" | "Event")))
    {
        return Err(Error::unsupported("X-Ray service time ranges"));
    }
    let expression = input
        .get("FilterExpression")
        .map(|v| {
            v.as_str()
                .ok_or_else(|| invalid("FilterExpression must be a string"))
        })
        .transpose()?
        .unwrap_or("");
    let filter = filter::parse(expression)?;
    if filter.needs_groups() {
        groups::ensure_default(db, ctx)?;
    }
    let scope = json!([
        ctx.account,
        ctx.region,
        "summaries",
        start,
        end,
        expression,
        input["TimeRangeType"]
    ]);
    let after = cursor(input, &scope)?
        .map(|v| {
            Ok::<_, Error>((
                v[0].as_f64().ok_or_else(|| invalid("Invalid NextToken"))?,
                v[1].as_str()
                    .ok_or_else(|| invalid("Invalid NextToken"))?
                    .to_owned(),
            ))
        })
        .transpose()?;
    let rows = within(db, ctx, start, end)?;
    let processed = rows.len();
    let mut results = Vec::new();
    let mut next = None;
    for (id, begin, finish) in rows {
        if after
            .as_ref()
            .is_some_and(|(time, key)| begin > *time || (begin == *time && id <= *key))
        {
            continue;
        }
        let nodes = nodes(db, ctx, &id)?;
        let mut item = summary(&id, begin, finish, &nodes);
        if filter.needs_groups() {
            groups::annotate(db, ctx, &mut item)?;
        }
        if !filter.matches(&item) {
            continue;
        }
        if results.len() == 100 {
            next = results
                .last()
                .map(|item: &Value| token(&scope, &json!([item["StartTime"], item["Id"]])));
            break;
        }
        item.as_object_mut().expect("summary").remove("_Groups");
        results.push(item);
    }
    let mut result =
        json!({"TraceSummaries":results,"ApproximateTime":now(),"TracesProcessedCount":processed});
    if let Some(next) = next {
        result["NextToken"] = next
    }
    Ok(result)
}
pub(super) fn graph(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if input.get("NextToken").is_some() {
        return Err(invalid("Invalid NextToken"));
    }
    let mut result = json!({});
    let selected = if action == "GetServiceGraph" {
        let (start, end) = window(input)?;
        result = json!({"StartTime":start,"EndTime":end,"ContainsOldGroupVersions":false});
        let (ids, old) = selected(db, ctx, input, start, end)?;
        result["ContainsOldGroupVersions"] = json!(!old.is_empty());
        ids
    } else {
        let ids = ids(input, 5)?;
        if ids.is_empty() {
            return Err(invalid("TraceIds cannot be empty"));
        }
        let mut found = BTreeSet::new();
        for id in ids {
            if db.query_row("SELECT EXISTS(SELECT 1 FROM xray_traces WHERE account=?1 AND region=?2 AND id=?3 AND end>=?4)",params![ctx.account,ctx.region,id,now()-RETENTION],|r|r.get::<_,bool>(0))?{found.insert(id.to_owned());}
        }
        found.into_iter().collect()
    };
    result["Services"] = graph::build(selected.into_iter().map(|id| nodes(db, ctx, &id)))?;
    Ok(result)
}

pub(super) fn selected(
    db: &Connection,
    ctx: &Context,
    input: &Value,
    start: f64,
    end: f64,
) -> Result<(Vec<String>, BTreeSet<String>), Error> {
    let group = if input.get("GroupName").is_some() || input.get("GroupARN").is_some() {
        Some(groups::load(db, ctx, input)?)
    } else {
        None
    };
    if let Some(group) = group.as_ref().filter(|g| g["GroupName"] != "Default") {
        let mut stmt = db.prepare("SELECT t.id,m.version!=g.version FROM xray_group_traces m JOIN xray_traces t ON t.account=m.account AND t.region=m.region AND t.id=m.trace JOIN xray_groups g ON g.account=m.account AND g.region=m.region AND g.name=m.group_name WHERE m.account=?1 AND m.region=?2 AND m.group_name=?3 AND t.start<=?5 AND t.end>=?4 AND t.end>=?6 ORDER BY t.start DESC,t.id")?;
        let rows = stmt
            .query_map(
                params![
                    ctx.account,
                    ctx.region,
                    group["GroupName"].as_str(),
                    start,
                    end,
                    now() - RETENTION
                ],
                |r| Ok((r.get::<_, String>(0)?, r.get::<_, bool>(1)?)),
            )?
            .collect::<Result<Vec<_>, _>>()?;
        let old = rows
            .iter()
            .filter(|(_, old)| *old)
            .map(|(id, _)| id.clone())
            .collect();
        Ok((rows.into_iter().map(|(id, _)| id).collect::<Vec<_>>(), old))
    } else {
        Ok((
            within(db, ctx, start, end)?
                .into_iter()
                .map(|(id, _, _)| id)
                .collect::<Vec<_>>(),
            BTreeSet::new(),
        ))
    }
}

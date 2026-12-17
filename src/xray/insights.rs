use super::*;
mod impact;
mod queries;

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if action == "GetInsightImpactGraph" {
        impact::graph(db, ctx, input)
    } else {
        queries::handle(db, ctx, action, input)
    }
}

fn load(db: &Connection, ctx: &Context, id: &str) -> Result<Value, Error> {
    let raw: String = db
        .query_row(
            "SELECT document FROM xray_insights WHERE account=?1 AND region=?2 AND id=?3",
            params![ctx.account, ctx.region, id],
            |r| r.get(0),
        )
        .optional()?
        .ok_or_else(|| invalid("Insight does not exist"))?;
    Ok(serde_json::from_str(&raw)?)
}

fn count(stats: &mut Value, fault: bool) {
    for key in ["TotalCount", if fault { "FaultCount" } else { "OkCount" }] {
        stats[key] = json!(stats[key].as_u64().unwrap_or_default() + 1);
    }
}

// Local deterministic approximation: a completed fault opens an incident,
// and the next successful observation of that service closes it.
pub(super) fn observe(
    db: &Connection,
    ctx: &Context,
    group: &Value,
    trace: &str,
    nodes: &[traces::Segment],
) -> Result<(), Error> {
    let mut services = BTreeMap::new();
    for node in nodes {
        if node.name.is_empty() {
            continue;
        }
        let service = services.entry(&node.name).or_insert(node);
        if node.fault || (!service.fault && (node.error || node.throttle)) {
            *service = node;
        }
    }
    let Some(root) = nodes.iter().find(|n| n.parent.is_empty()) else {
        return Ok(());
    };
    let arn = required(group, "GroupARN")?;
    let mut duplicates = db.prepare_cached(
        "SELECT json_extract(i.document,'$.RootCauseServiceId.Name')
         FROM xray_insight_events e JOIN xray_insights i
         ON e.account=i.account AND e.region=i.region AND e.insight=i.id
         WHERE e.account=?1 AND e.region=?2 AND e.trace=?3 AND json_extract(i.document,'$.GroupARN')=?4")?;
    for prior in duplicates.query_map(params![ctx.account, ctx.region, trace, arn], |row| {
        row.get::<_, String>(0)
    })? {
        services.remove(&prior?);
    }
    let mut latest = db.prepare_cached(
        "SELECT document FROM xray_insights
 WHERE account=?1 AND region=?2 AND json_extract(document,'$.GroupARN')=?3
 AND json_extract(document,'$.RootCauseServiceId.Name')=?4
 ORDER BY json_extract(document,'$.LastUpdateTime') DESC,rowid DESC LIMIT 1",
    )?;
    for (name, node) in services {
        if !node.fault && (node.error || node.throttle) {
            continue;
        }
        let raw: Option<String> = latest
            .query_row(params![ctx.account, ctx.region, arn, name], |r| r.get(0))
            .optional()?;
        let mut doc: Value = match raw {
            Some(raw) => serde_json::from_str(&raw)?,
            None => Value::Null,
        };
        if doc["LastUpdateTime"]
            .as_f64()
            .is_some_and(|time| time > node.end)
        {
            continue;
        }
        if doc["State"] != "ACTIVE" {
            if !node.fault {
                continue;
            }
            let mut service = json!({"Name":name,"Names":[name],"AccountId":ctx.account});
            if let Some(kind) = &node.kind {
                service["Type"] = json!(kind);
            }
            let stats = json!({"FaultCount":0,"OkCount":0,"TotalCount":0});
            doc = json!({"InsightId":uuid::Uuid::new_v4().to_string(),"GroupARN":arn,"GroupName":group["GroupName"],
 "RootCauseServiceId":service,"Categories":["FAULT"],"State":"ACTIVE","StartTime":node.start,
 "ClientRequestImpactStatistics":stats,"RootCauseServiceRequestImpactStatistics":stats,
 "TopAnomalousServices":[{"ServiceId":service}]});
        }
        let id = required(&doc, "InsightId")?.to_owned();
        count(&mut doc["ClientRequestImpactStatistics"], root.fault);
        count(
            &mut doc["RootCauseServiceRequestImpactStatistics"],
            node.fault,
        );
        doc["LastUpdateTime"] = json!(node.end);
        if node.fault {
            doc["Summary"] = json!(format!("Fault observed in {name}"));
        } else {
            doc["State"] = json!("CLOSED");
            doc["EndTime"] = json!(node.end);
            doc["Summary"] = json!(format!("{name} recovered"));
        }
        let event = json!({"EventTime":node.end,"Summary":doc["Summary"],"ClientRequestImpactStatistics":doc["ClientRequestImpactStatistics"],
 "RootCauseServiceRequestImpactStatistics":doc["RootCauseServiceRequestImpactStatistics"],"TopAnomalousServices":doc["TopAnomalousServices"]});
        db.execute("INSERT INTO xray_insights(account,region,id,document) VALUES(?1,?2,?3,?4) ON CONFLICT(account,region,id) DO UPDATE SET document=excluded.document",params![ctx.account,ctx.region,id,doc.to_string()])?;
        db.execute("INSERT INTO xray_insight_events(account,region,insight,trace,document) VALUES(?1,?2,?3,?4,?5)",params![ctx.account,ctx.region,id,trace,event.to_string()])?;
        if group["InsightsConfiguration"]["NotificationsEnabled"] == true {
            notifications::emit(db, ctx, &doc)?;
        }
    }
    Ok(())
}

use super::*;

pub(super) fn dispatch(
    db: &Connection,
    ctx: &Context,
    method: &Method,
    id: &str,
    input: Value,
) -> Result<Output, Error> {
    control::load(db, ctx, id)?;
    let stored: Option<String> = db.query_row(
        "SELECT document FROM cloudfront_monitoring_subscriptions WHERE partition=?1 AND account=?2 AND distribution=?3",
        params![ctx.partition(), ctx.account, id], |r| r.get(0),
    ).optional()?;
    match method.as_str() {
        "POST" => {
            if stored.is_some() {
                return Err(error(
                    "MonitoringSubscriptionAlreadyExists",
                    "A monitoring subscription already exists for this distribution",
                    StatusCode::CONFLICT,
                ));
            }
            if !matches!(
                text(
                    &input["RealtimeMetricsSubscriptionConfig"],
                    "RealtimeMetricsSubscriptionStatus"
                ),
                "Enabled" | "Disabled"
            ) {
                return Err(invalid(
                    "RealtimeMetricsSubscriptionStatus must be Enabled or Disabled",
                ));
            }
            db.execute("INSERT INTO cloudfront_monitoring_subscriptions(partition,account,distribution,document) VALUES(?1,?2,?3,?4)", params![ctx.partition(), ctx.account, id, input.to_string()])?;
            Ok(Output::new("MonitoringSubscription", input))
        }
        "GET" | "DELETE" => {
            let stored = stored.ok_or_else(|| {
                error(
                    "NoSuchMonitoringSubscription",
                    "The specified monitoring subscription does not exist",
                    StatusCode::NOT_FOUND,
                )
            })?;
            if *method == Method::GET {
                Ok(Output::new(
                    "MonitoringSubscription",
                    serde_json::from_str(&stored)?,
                ))
            } else {
                db.execute("DELETE FROM cloudfront_monitoring_subscriptions WHERE partition=?1 AND account=?2 AND distribution=?3", params![ctx.partition(), ctx.account, id])?;
                Ok(Output::empty(StatusCode::OK))
            }
        }
        _ => Err(Error::unsupported(method.as_str())),
    }
}

#[cfg(feature = "cloudwatch")]
pub(super) fn record(db: &Connection, ctx: &Context, id: &str, status: u16) -> Result<(), Error> {
    let enabled: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM cloudfront_monitoring_subscriptions WHERE partition=?1 AND account=?2 AND distribution=?3 AND json_extract(document,'$.RealtimeMetricsSubscriptionConfig.RealtimeMetricsSubscriptionStatus')='Enabled')",
        params![ctx.partition(), ctx.account, id], |r| r.get(0),
    )?;
    let dimensions =
        json!([{"Name":"DistributionId","Value":id},{"Name":"Region","Value":"Global"}]);
    let mut data =
        vec![json!({"MetricName":"Requests","Value":1,"Unit":"Count","Dimensions":dimensions})];
    for (name, matches) in [
        ("4xxErrorRate", (400..500).contains(&status)),
        ("5xxErrorRate", (500..600).contains(&status)),
        ("TotalErrorRate", (400..600).contains(&status)),
    ] {
        data.push(json!({"MetricName":name,"Value":if matches {100} else {0},"Unit":"Percent","Dimensions":dimensions}));
    }
    if enabled {
        for code in [401, 403, 404, 502, 503, 504] {
            data.push(json!({"MetricName":format!("{code}ErrorRate"),"Value":if status==code {100} else {0},"Unit":"Percent","Dimensions":dimensions}));
        }
    }
    crate::cloudwatch::put(
        db,
        ctx,
        &json!({"Namespace":"AWS/CloudFront","MetricData":data}),
    )?;
    Ok(())
}

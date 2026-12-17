//! Regional SES endpoint catalogs and deterministic local routing.
use super::*;

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if action == "ListMultiRegionEndpoints" {
        let rows = tenants::resources(db, ctx, "multi-region-endpoint")?
            .into_iter()
            .map(|mut v| {
                v["Regions"] = json!(
                    v["Routes"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|r| r["Region"].clone())
                        .collect::<Vec<_>>()
                );
                for key in ["Routes", "Tags", "Local"] {
                    v.as_object_mut().unwrap().remove(key);
                }
                v
            })
            .collect();
        return tenants::page(ctx, action, input, "MultiRegionEndpoints", rows);
    }
    let n = required(input, "EndpointName")?;
    name(n)?;
    match action {
        "CreateMultiRegionEndpoint" => {
            let routes = input["Details"]["RoutesDetails"]
                .as_array()
                .filter(|v| v.len() == 1)
                .ok_or_else(|| invalid("Exactly one secondary region is required"))?;
            let region = required(&routes[0], "Region")?;
            if region == ctx.region
                || region.len() > 32
                || !region
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
                || !region.contains('-')
            {
                return Err(invalid("Invalid secondary region"));
            }
            let id = format!("{}.{}", uuid::Uuid::new_v4().simple(), ctx.region);
            let t = now();
            let doc = json!({"EndpointName":n,"EndpointId":id,"Routes":[{"Region":ctx.region},{"Region":region}],"Status":"READY","CreatedTimestamp":t,"LastUpdatedTimestamp":t,"Tags":tags(input.get("Tags"))?,"Local":{"NextRoute":0}});
            create(db, ctx, "multi-region-endpoint", n, &doc)?;
            Ok(json!({"EndpointId":id,"Status":"READY"}))
        }
        "GetMultiRegionEndpoint" => {
            let mut v = load(db, ctx, "multi-region-endpoint", n)?;
            v.as_object_mut().unwrap().remove("Local");
            v.as_object_mut().unwrap().remove("Tags");
            Ok(v)
        }
        "DeleteMultiRegionEndpoint" => {
            load(db, ctx, "multi-region-endpoint", n)?;
            delete(db, ctx, "multi-region-endpoint", n)?;
            Ok(json!({"Status":"DELETING"}))
        }
        _ => Err(Error::unsupported(action)),
    }
}
pub(super) fn route(db: &Connection, ctx: &Context, input: &Value) -> Result<Context, Error> {
    let Some(id) = input.get("EndpointId") else {
        return Ok(ctx.clone());
    };
    let id = id
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| invalid("Invalid EndpointId"))?;
    let row:Option<(String,String)>=db.query_row("SELECT region,document FROM ses_resources WHERE account=?1 AND kind='multi-region-endpoint' AND json_extract(document,'$.EndpointId')=?2",params![ctx.account,id],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    let (region, raw) =
        row.ok_or_else(|| Error::new("NotFoundException", "Multi-region endpoint does not exist"))?;
    let mut doc: Value = serde_json::from_str(&raw)?;
    // SigV4a credentials omit the region; the shared context sees the service
    // component here. Resolve that global SES request from its endpoint owner.
    let mut source = ctx.clone();
    if source.region == "ses" {
        source.region = region.clone();
    }
    let ctx = &source;

    let routes = doc["Routes"]
        .as_array()
        .ok_or_else(|| Error::internal("Invalid endpoint routes"))?;
    if !routes.iter().any(|r| r["Region"] == ctx.region) {
        return Err(invalid("Endpoint is not configured in this region"));
    }
    let next = doc["Local"]["NextRoute"].as_u64().unwrap_or(0) as usize % routes.len();
    let mut target = ctx.clone();
    let mut selected = None;
    for offset in 0..routes.len() {
        let index = (next + offset) % routes.len();
        target.region = required(&routes[index], "Region")?.to_owned();
        if dispatch(db, &target, "GetAccountSendingEnabled", &json!({}))?["Enabled"] != false {
            selected = Some(index);
            break;
        }
    }
    let selected = selected.ok_or_else(|| {
        Error::new(
            "AccountSendingPausedException",
            "Sending is disabled in both endpoint regions",
        )
    })?;
    let mut owner = ctx.clone();
    owner.region = region;
    doc["Local"]["NextRoute"] = json!((selected + 1) % routes.len());
    save(
        db,
        &owner,
        "multi-region-endpoint",
        required(&doc, "EndpointName")?,
        &doc,
    )?;
    Ok(target)
}

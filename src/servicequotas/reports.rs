use super::*;
use base64::engine::general_purpose::STANDARD;

pub(super) fn start(db: &Connection, ctx: &Context, standard_vcpus: u32) -> Result<Value, Error> {
    let mut rows = Vec::new();
    if db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='ec2_resources')",
        [],
        |row| row.get::<_, bool>(0),
    )? {
        // For per-resource limits, report the busiest VPC or availability zone.
        let (vpcs, subnets, gateways, vcpus): (i64,i64,i64,i64) = db.query_row(
            "
        WITH resources AS (SELECT kind,id,document FROM ec2_resources WHERE account=?1 AND region=?2 AND kind IN ('vpc','subnet','natgateway','instance')),
        subnets AS (SELECT id,document->>'vpcId' AS vpc,document->>'availabilityZone' AS zone FROM resources WHERE kind='subnet')
        SELECT (SELECT count(*) FROM resources WHERE kind='vpc'),
        coalesce((SELECT count(*) FROM subnets GROUP BY vpc ORDER BY 1 DESC LIMIT 1),0),
        coalesce((SELECT count(*) FROM resources n JOIN subnets s ON s.id=n.document->>'subnetId'
            WHERE n.kind='natgateway' AND n.document->>'state' IN ('pending','available','deleting') GROUP BY zone ORDER BY 1 DESC LIMIT 1),0),
        coalesce((SELECT sum(json_extract(document,'$.cpuOptions.coreCount') * json_extract(document,'$.cpuOptions.threadsPerCore'))
            FROM resources WHERE kind='instance' AND json_extract(document,'$.instanceState.name')='running'
            AND document->>'instanceLifecycle' IS NULL AND document->>'instanceType' GLOB '[acdhimrtz]*'),0)",
            params![ctx.account,ctx.region],
            |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?)),
        )?;
        for service in ["vpc", "ec2"] {
            for mut q in catalog(ctx, service, false, standard_vcpus) {
                let used = match q["QuotaCode"].as_str() {
                    Some("L-F678F1CE") => vpcs,
                    Some("L-407747CB") => subnets,
                    Some("L-FE5A380F") => gateways,
                    Some("L-1216C47A") => vcpus,
                    _ => continue,
                };
                let default = q["Value"].clone();
                if service == "ec2" {
                    q["Value"] = json!(standard_vcpus);
                }
                apply_limit(db, ctx, service, &mut q)?;
                let limit = q["Value"].as_f64().unwrap();
                if limit > 0.0 {
                    rows.push(json!({
                        "QuotaCode": q["QuotaCode"], "QuotaName": q["QuotaName"],
                        "ServiceName": q["ServiceName"], "ServiceCode": service,
                        "Namespace": "AWS/Usage", "Adjustable": q["Adjustable"],
                        "DefaultValue": default, "AppliedValue": limit,
                        "Utilization": 100.0 * used as f64 / limit
                    }));
                }
            }
        }
    }
    rows.sort_by(|a, b| {
        b["Utilization"]
            .as_f64()
            .unwrap()
            .total_cmp(&a["Utilization"].as_f64().unwrap())
    });
    let id = uuid::Uuid::new_v4().to_string();
    db.execute(
        "DELETE FROM servicequotas_reports WHERE generated<=unixepoch()-900",
        [],
    )?;
    db.execute(
        "INSERT INTO servicequotas_reports VALUES(?1,?2,?3,unixepoch(),?4)",
        params![id, ctx.account, ctx.region, json!(rows).to_string()],
    )?;
    Ok(json!({"ReportId":id,"Status":"PENDING"}))
}

pub(super) fn get(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let id = required(input, "ReportId")?;
    let size = match input.get("MaxResults") {
        None => 100,
        Some(v) => v
            .as_u64()
            .filter(|n| (1..=1000).contains(n))
            .ok_or_else(|| invalid("MaxResults must be between 1 and 1000"))?
            as usize,
    };
    let (generated, doc): (i64, String) = db
        .query_row(
            "SELECT generated,quotas FROM servicequotas_reports
         WHERE id=?1 AND account=?2 AND region=?3 AND generated>unixepoch()-900",
            params![id, ctx.account, ctx.region],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?
        .ok_or_else(|| Error::new("NoSuchResourceException", "Report not found or expired"))?;
    let rows: Vec<Value> = serde_json::from_str(&doc)?;
    let token = |offset| STANDARD.encode(format!("{id}:{offset}"));
    let start = match input.get("NextToken") {
        None => 0,
        Some(t) => (1..rows.len())
            .find(|n| t == &token(*n))
            .ok_or_else(|| Error::new("InvalidPaginationTokenException", "Invalid report token"))?,
    };
    let end = (start + size).min(rows.len());
    let mut result = json!({"ReportId":id,"Status":"COMPLETED","GeneratedAt":generated,"TotalCount":rows.len(),"Quotas":&rows[start..end]});
    if end < rows.len() {
        result["NextToken"] = json!(token(end));
    }
    Ok(result)
}

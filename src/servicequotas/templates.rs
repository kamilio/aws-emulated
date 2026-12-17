//! Account-local template simulation. Association never propagates to Organizations accounts.
use super::*;
use base64::engine::general_purpose::STANDARD;

fn region(value: String) -> Result<String, Error> {
    if !Context::DEFAULT_REGIONS.contains(&value.as_str()) {
        return Err(Error::new(
            "TemplatesNotAvailableInRegionException",
            "Quota templates require a commercial Region without opt-in",
        ));
    }
    Ok(value)
}
fn code(input: &Value) -> Result<String, Error> {
    let value = required(input, "QuotaCode")?;
    if !(2..=128).contains(&value.len())
        || !value.as_bytes()[0].is_ascii_alphabetic()
        || !value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-')
    {
        return Err(invalid("Invalid QuotaCode"));
    }
    Ok(value)
}
fn missing() -> Error {
    Error::new(
        "NoSuchResourceException",
        "Quota increase request is not in the template",
    )
}
pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
    standard_vcpus: u32,
) -> Result<Value, Error> {
    region(ctx.region.clone())?;
    if matches!(
        action,
        "AssociateServiceQuotaTemplate"
            | "DisassociateServiceQuotaTemplate"
            | "GetAssociationForServiceQuotaTemplate"
    ) {
        let associated = db
            .query_row(
                "SELECT associated FROM servicequotas_template_associations WHERE account=?1",
                [&ctx.account],
                |r| r.get::<_, bool>(0),
            )
            .optional()?
            .unwrap_or(false);
        if action == "GetAssociationForServiceQuotaTemplate" {
            return Ok(
                json!({"ServiceQuotaTemplateAssociationStatus":if associated {"ASSOCIATED"} else {"DISASSOCIATED"}}),
            );
        }
        if action == "DisassociateServiceQuotaTemplate" && !associated {
            return Err(Error::new(
                "ServiceQuotaTemplateNotInUseException",
                "The quota template is not associated",
            ));
        }
        db.execute("INSERT INTO servicequotas_template_associations(account,associated) VALUES(?1,?2) ON CONFLICT(account) DO UPDATE SET associated=excluded.associated",params![ctx.account,action=="AssociateServiceQuotaTemplate"])?;
        return Ok(json!({}));
    }
    if action == "ListServiceQuotaIncreaseRequestsInTemplate" {
        return list(db, ctx, input);
    }
    let service = service(input)?;
    let code = code(input)?;
    let target = region(required(input, "AwsRegion")?)?;
    let previous:Option<String>=db.query_row("SELECT document FROM servicequotas_templates WHERE account=?1 AND service=?2 AND quota=?3 AND region=?4",params![ctx.account,service,code,target],|r|r.get(0)).optional()?;
    if action == "GetServiceQuotaIncreaseRequestFromTemplate" {
        let document: Value = serde_json::from_str(&previous.ok_or_else(missing)?)?;
        return Ok(json!({"ServiceQuotaIncreaseRequestInTemplate":document}));
    }
    if action == "DeleteServiceQuotaIncreaseRequestFromTemplate" {
        if previous.is_none() {
            return Err(missing());
        }
        db.execute("DELETE FROM servicequotas_templates WHERE account=?1 AND service=?2 AND quota=?3 AND region=?4",params![ctx.account,service,code,target])?;
        return Ok(json!({}));
    }
    let quota = catalog(ctx, &service, false, standard_vcpus)
        .into_iter()
        .find(|q| q["QuotaCode"] == code)
        .ok_or_else(missing_quota)?;
    let desired = input["DesiredValue"]
        .as_f64()
        .filter(|v| v.is_finite() && (0.0..=10000000000.0).contains(v))
        .ok_or_else(|| invalid("DesiredValue must be between 0 and 10000000000"))?;
    if quota["Adjustable"] != true || desired <= quota["Value"].as_f64().unwrap_or(0.0) {
        return Err(invalid(
            "DesiredValue must exceed the adjustable default quota",
        ));
    }
    if previous.is_none() {
        let count: i64 = db.query_row(
            "SELECT count(*) FROM servicequotas_templates WHERE account=?1",
            [&ctx.account],
            |r| r.get(0),
        )?;
        if count >= 10 {
            return Err(Error::new(
                "QuotaExceededException",
                "A quota request template can contain at most 10 requests",
            ));
        }
    }
    let document = json!({"ServiceCode":service,"ServiceName":quota["ServiceName"],"QuotaCode":code,"QuotaName":quota["QuotaName"],
        "DesiredValue":desired,"AwsRegion":target,"Unit":quota["Unit"],"GlobalQuota":quota["GlobalQuota"]});
    db.execute("INSERT INTO servicequotas_templates(account,service,quota,region,document) VALUES(?1,?2,?3,?4,?5) ON CONFLICT(account,service,quota,region) DO UPDATE SET document=excluded.document",params![ctx.account,service,code,target,document.to_string()])?;
    Ok(json!({"ServiceQuotaIncreaseRequestInTemplate":document}))
}

fn list(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let service = if input.get("ServiceCode").is_some() {
        Some(service(input)?)
    } else {
        None
    };
    let region = if input.get("AwsRegion").is_some() {
        Some(region(required(input, "AwsRegion")?)?)
    } else {
        None
    };
    let max = max_results(input)?.unwrap_or(100);
    if !(1..=100).contains(&max) {
        return Err(invalid("MaxResults must be between 1 and 100"));
    }
    let scope = json!([
        ctx.account,
        ctx.region,
        "ListServiceQuotaIncreaseRequestsInTemplate",
        service,
        region
    ]);
    let invalid_token = || Error::new("InvalidPaginationTokenException", "Invalid NextToken");
    let mut after = vec![String::new(); 3];
    if let Some(token) = input.get("NextToken") {
        let bytes = STANDARD
            .decode(token.as_str().ok_or_else(invalid_token)?)
            .map_err(|_| invalid_token())?;
        let saved: Value = serde_json::from_slice(&bytes).map_err(|_| invalid_token())?;
        if saved["scope"] != scope {
            return Err(invalid_token());
        }
        let keys = saved["after"]
            .as_array()
            .filter(|v| v.len() == 3)
            .ok_or_else(invalid_token)?;
        after = keys
            .iter()
            .map(|key| key.as_str().map(str::to_owned).ok_or_else(invalid_token))
            .collect::<Result<_, _>>()?;
    }
    let mut stmt=db.prepare("SELECT service,quota,region,document FROM servicequotas_templates WHERE account=?1 AND (?2 IS NULL OR service=?2) AND (?3 IS NULL OR region=?3) AND (service,quota,region)>(?4,?5,?6) ORDER BY service,quota,region LIMIT ?7")?;
    let mut rows = stmt
        .query_map(
            params![
                ctx.account,
                service,
                region,
                after[0],
                after[1],
                after[2],
                max + 1
            ],
            |r| {
                Ok((
                    vec![r.get::<_, String>(0)?, r.get(1)?, r.get(2)?],
                    r.get::<_, String>(3)?,
                ))
            },
        )?
        .collect::<Result<Vec<_>, _>>()?;
    let more = rows.len() > max as usize;
    rows.truncate(max as usize);
    let documents = rows
        .iter()
        .map(|(_, raw)| serde_json::from_str::<Value>(raw).map_err(Into::into))
        .collect::<Result<Vec<_>, Error>>()?;
    let mut result = json!({"ServiceQuotaIncreaseRequestInTemplateList":documents});
    if more {
        result["NextToken"] = json!(STANDARD.encode(serde_json::to_vec(
            &json!({"scope":scope,"after":rows.last().expect("nonempty page").0})
        )?));
    }
    Ok(result)
}

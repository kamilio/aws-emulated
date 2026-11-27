use super::*;

pub fn family(kind: &str) -> Option<&str> {
    let family = kind.split('.').next()?;
    matches!(family, "t2" | "t3" | "t3a" | "t4g" | "t8i").then_some(family)
}

fn value(value: &str) -> Result<&str, Error> {
    if matches!(value, "standard" | "unlimited") {
        Ok(value)
    } else {
        Err(invalid("CpuCredits must be standard or unlimited"))
    }
}

pub fn launch<'a>(input: &'a Value, kind: Option<&str>) -> Result<Option<&'a str>, Error> {
    if input.as_object().into_iter().flatten().any(|(key, _)| {
        key.starts_with("CreditSpecification.") && key != "CreditSpecification.CpuCredits"
    }) {
        return Err(invalid("Unknown credit specification field"));
    }
    input["CreditSpecification.CpuCredits"]
        .as_str()
        .map(|credits| {
            value(credits)?;
            if kind.is_some_and(|kind| family(kind).is_none()) {
                return Err(invalid(
                    "CreditSpecification requires a burstable instance type",
                ));
            }
            Ok(credits)
        })
        .transpose()
}

fn built_in(family: &str) -> &'static str {
    if family == "t2" {
        "standard"
    } else {
        "unlimited"
    }
}

pub fn default(db: &Connection, ctx: &Context, family: &str) -> Result<String, Error> {
    let document: Option<String> = db.query_row(
        "SELECT document FROM ec2_resources WHERE account=?1 AND region=?2 AND kind='credit-default' AND id=?3",
        params![ctx.account, ctx.region, family], |row| row.get(0),
    ).optional()?;
    Ok(match document {
        Some(document) => required(&serde_json::from_str(&document)?, "cpuCredits")?.to_owned(),
        None => built_in(family).to_owned(),
    })
}

// Old instances predate the saved field. Their launch request and family establish
// the fallback; a later account-default change must not rewrite their configuration.
pub fn stored(instance: &Value, attrs: &Value) -> Option<String> {
    attrs["cpuCredits"]
        .as_str()
        .or_else(|| attrs["request"]["CreditSpecification.CpuCredits"].as_str())
        .map(str::to_owned)
        .or_else(|| {
            family(text(instance, "instanceType")).map(|family| built_in(family).to_owned())
        })
}

pub fn control(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    match action {
        "GetDefaultCreditSpecification" | "ModifyDefaultCreditSpecification" => {
            let name = required(input, "InstanceFamily")?;
            if family(name) != Some(name) {
                return Err(invalid("Unsupported burstable instance family"));
            }
            let credits = if action == "ModifyDefaultCreditSpecification" {
                value(required(input, "CpuCredits")?)?.to_owned()
            } else {
                default(db, ctx, name)?
            };
            let spec = json!({"instanceFamily":name,"cpuCredits":credits});
            if action == "ModifyDefaultCreditSpecification" {
                save(db, ctx, "credit-default", name, &spec)?;
            }
            Ok(json!({"instanceFamilyCreditSpecification":spec}))
        }
        "ModifyInstanceCreditSpecification" => modify(db, ctx, input),
        "DescribeInstanceCreditSpecifications" => describe(db, ctx, input),
        _ => Err(Error::unsupported(action)),
    }
}

fn modify(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let token = input["ClientToken"].as_str();
    if let Some(token) = token {
        if token.is_empty() || token.len() > 64 || !token.is_ascii() {
            return Err(invalid("ClientToken must contain 1 to 64 ASCII characters"));
        }
        let prior: Option<String> = db.query_row(
            "SELECT document FROM ec2_resources WHERE account=?1 AND region=?2 AND kind='credit-request' AND id=?3",
            params![ctx.account,ctx.region,token], |row| row.get(0),
        ).optional()?;
        if let Some(prior) = prior {
            let prior: Value = serde_json::from_str(&prior)?;
            if prior["request"] != *input {
                return Err(Error::new(
                    "IdempotentParameterMismatch",
                    "ClientToken was used with different parameters",
                ));
            }
            return Ok(prior["response"].clone());
        }
    }
    let specs = indexed(input, "InstanceCreditSpecification");
    if specs.is_empty() || specs.len() > 1000 {
        return Err(invalid(
            "Specify between 1 and 1000 instance credit specifications",
        ));
    }
    let mut seen = BTreeSet::new();
    let mut instances = Vec::new();
    // Resolve request errors before any writes; state/type failures are per-item.
    for spec in &specs {
        let id = required(spec, "InstanceId")?;
        if !id.strip_prefix("i-").is_some_and(|suffix| {
            matches!(suffix.len(), 8 | 17) && suffix.bytes().all(|b| b.is_ascii_hexdigit())
        }) {
            return Err(Error::new(
                "InvalidInstanceID.Malformed",
                "Invalid instance ID",
            ));
        }
        if !seen.insert(id) {
            return Err(invalid("Duplicate instance credit specification"));
        }
        value(required(spec, "CpuCredits")?)?;
        let instance = load(db, ctx, "instance", id)?;
        if instance["instanceState"]["name"] == "terminated" {
            return Err(missing("instance", id));
        }
        instances.push(instance);
    }
    let mut successful = Vec::new();
    let mut unsuccessful = Vec::new();
    for (spec, instance) in specs.iter().zip(instances) {
        let id = required(spec, "InstanceId")?;
        let failure = if !matches!(
            text(&instance["instanceState"], "name"),
            "running" | "stopped"
        ) {
            Some((
                "IncorrectInstanceState",
                "Instance must be running or stopped",
            ))
        } else if family(text(&instance, "instanceType")).is_none() {
            Some((
                "InstanceCreditSpecification.NotSupported",
                "Instance type does not support CPU credits",
            ))
        } else {
            None
        };
        if let Some((code, message)) = failure {
            unsuccessful.push(json!({"instanceId":id,"error":{"code":code,"message":message}}));
        } else {
            let mut attrs = attributes(db, ctx, id)?;
            attrs["cpuCredits"] = spec["CpuCredits"].clone();
            save_attributes(db, ctx, id, &attrs)?;
            successful.push(json!({"instanceId":id}));
        }
    }
    let result = json!({"successfulInstanceCreditSpecificationSet":successful,"unsuccessfulInstanceCreditSpecificationSet":unsuccessful});
    if let Some(token) = token {
        save(
            db,
            ctx,
            "credit-request",
            token,
            &json!({"request":input,"response":result}),
        )?;
    }
    Ok(result)
}

fn describe(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let ids = values(input, "InstanceId");
    if ids.len() > 1000
        || (!ids.is_empty()
            && (input.get("MaxResults").is_some() || input.get("NextToken").is_some()))
    {
        return Err(invalid(
            "Specify at most 1000 instance IDs without pagination",
        ));
    }
    let max = input["MaxResults"]
        .as_str()
        .unwrap_or("1000")
        .parse::<usize>()
        .ok()
        .filter(|size| (5..=1000).contains(size))
        .ok_or_else(|| invalid("MaxResults must be 5 to 1000"))?;
    let filters = indexed(input, "Filter");
    for filter in &filters {
        if required(filter, "Name")? != "instance-id" {
            return Err(invalid("Only instance-id credit filters are supported"));
        }
    }
    let scope = format!(
        "{:x}",
        sha2::Sha256::digest(json!(["ec2-credits", ctx.account, ctx.region, filters]).to_string())
    );
    let after = if let Some(token) = input.get("NextToken") {
        let bad = || invalid("Invalid credit specification NextToken");
        let token = token
            .as_str()
            .filter(|token| token.len() <= 4096)
            .ok_or_else(bad)?;
        let decoded = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(token)
            .map_err(|_| bad())?;
        let cursor: Value = serde_json::from_slice(&decoded).map_err(|_| bad())?;
        if cursor["scope"] != scope {
            return Err(bad());
        }
        Some(
            cursor["after"]
                .as_str()
                .filter(|id| id.starts_with("i-"))
                .ok_or_else(bad)?
                .to_owned(),
        )
    } else {
        None
    };
    let mut rows = Vec::new();
    for instance in selected(db, ctx, "instance", "InstanceId", input)? {
        let id = text(&instance, "instanceId");
        let credits =
            stored(&instance, &attributes(db, ctx, id)?).unwrap_or_else(|| "standard".to_owned());
        if (ids.is_empty() && credits != "unlimited")
            || after.as_deref().is_some_and(|after| id <= after)
        {
            continue;
        }
        rows.push(json!({"instanceId":id,"cpuCredits":credits}));
    }
    rows.sort_by(|a, b| text(a, "instanceId").cmp(text(b, "instanceId")));
    rows.dedup_by(|a, b| a["instanceId"] == b["instanceId"]);
    let more = rows.len() > max;
    rows.truncate(max);
    let mut result = json!({"instanceCreditSpecificationSet":rows});
    if more {
        result["nextToken"] =
            json!(base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(
                json!({"scope":scope,"after":rows.last().unwrap()["instanceId"]}).to_string()
            ));
    }
    Ok(result)
}

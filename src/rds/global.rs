//! Partition-wide Aurora global catalogs share the existing durable RDS resources.
use super::*;
pub(super) fn context(ctx: &Context) -> Context {
    let mut global = ctx.clone();
    global.region = match ctx.partition() {
        "aws-cn" => "cn-global",
        "aws-us-gov" => "us-gov-global",
        _ => "aws-global",
    }
    .into();
    global
}
pub(super) fn identifier(ctx: &Context, value: &str) -> Result<String, Error> {
    let value = if value.starts_with("arn:") {
        let parts: Vec<_> = value.splitn(7, ':').collect();
        if parts.len() != 7
            || parts[1] != ctx.partition()
            || parts[2] != "rds"
            || !parts[3].is_empty()
            || parts[4] != ctx.account
            || parts[5] != "global-cluster"
        {
            return Err(invalid(
                "Expected a global cluster ARN in this account and partition",
            ));
        }
        parts[6]
    } else {
        value
    };
    let name = name(
        &json!({"GlobalClusterIdentifier":value}),
        "GlobalClusterIdentifier",
    )?;
    if name.len() > 63 {
        return Err(invalid(
            "GlobalClusterIdentifier cannot exceed 63 characters",
        ));
    }
    Ok(name)
}
pub(super) fn arn(ctx: &Context, name: &str) -> String {
    format!(
        "arn:{}:rds::{}:global-cluster:{name}",
        ctx.partition(),
        ctx.account
    )
}
pub(super) fn load(db: &Connection, ctx: &Context, value: &str) -> Result<Value, Error> {
    super::load(
        db,
        &context(ctx),
        "global-cluster",
        &identifier(ctx, value)?,
    )
}
pub(super) fn save(db: &Connection, ctx: &Context, doc: &Value) -> Result<(), Error> {
    super::save(
        db,
        &context(ctx),
        "global-cluster",
        required(doc, "GlobalClusterIdentifier")?,
        doc,
    )
}
pub(super) fn regional(ctx: &Context, value: &str) -> Result<(Context, String), Error> {
    let parts: Vec<_> = value.splitn(7, ':').collect();
    if parts.len() != 7
        || parts[1] != ctx.partition()
        || parts[2] != "rds"
        || parts[3].is_empty()
        || parts[4] != ctx.account
        || parts[5] != "cluster"
    {
        return Err(invalid(
            "Expected a regional cluster ARN in this account and partition",
        ));
    }
    let mut region = ctx.clone();
    region.region = parts[3].into();
    if region.partition() != ctx.partition() {
        return Err(invalid("Cluster belongs to a different partition"));
    }
    Ok((region, parts[6].to_owned()))
}
pub(super) fn state(message: &str) -> Error {
    Error::new("InvalidGlobalClusterStateFault", message)
}
pub(super) fn writer(doc: &Value) -> Option<&str> {
    doc["GlobalClusterMembers"]
        .as_array()?
        .iter()
        .find(|v| v["IsWriter"] == true)?["DBClusterArn"]
        .as_str()
}
pub(super) fn describe(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    // RDS validates the page size before resolving a requested identifier, but
    // resolves the identifier before parsing a continuation marker.
    if let Some(limit) = text(input, "MaxRecords") {
        if !limit
            .parse::<usize>()
            .is_ok_and(|n| (20..=100).contains(&n))
        {
            return Err(invalid("MaxRecords must be 20 to 100"));
        }
    }
    let mut values = if let Some(name) =
        text(input, "GlobalClusterIdentifier").filter(|s| !s.trim().is_empty())
    {
        vec![load(db, ctx, name)?]
    } else {
        list(db, &context(ctx), "global-cluster")?
    };
    for filter in members(input, "Filters")?.into_values() {
        if required(&filter, "Name")? != "region" {
            return Err(invalid("Global cluster filters support region"));
        }
        let regions = members(&filter, "Values")?
            .into_values()
            .map(|v| required(&v, "Value").map(str::to_owned))
            .collect::<Result<Vec<_>, _>>()?;
        if regions.is_empty() {
            return Err(invalid("Filter Values must not be empty"));
        }
        values.retain(|doc| {
            doc["GlobalClusterMembers"]
                .as_array()
                .unwrap()
                .iter()
                .any(|member| {
                    member["DBClusterArn"].as_str().is_some_and(|arn| {
                        regions
                            .iter()
                            .any(|region| arn.split(':').nth(3) == Some(region))
                    })
                })
        });
    }
    page(
        ctx,
        "DescribeGlobalClusters",
        input,
        "GlobalClusters",
        values.into_iter().map(public).collect(),
    )
}
pub(super) fn refresh(doc: &mut Value) {
    let readers = doc["GlobalClusterMembers"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|v| v["IsWriter"] != true)
        .map(|v| v["DBClusterArn"].clone())
        .collect::<Vec<_>>();
    for member in doc["GlobalClusterMembers"].as_array_mut().unwrap() {
        member["Readers"] = if member["IsWriter"] == true {
            json!(readers)
        } else {
            json!([])
        };
        member["SynchronizationStatus"] = json!("connected");
        member["GlobalWriteForwardingStatus"] = json!("disabled");
    }
}
pub(super) fn prepare(
    db: &Connection,
    ctx: &Context,
    input: &Value,
) -> Result<Option<Value>, Error> {
    let Some(id) = text(input, "GlobalClusterIdentifier") else {
        return Ok(None);
    };
    let global = load(db, ctx, id)?;
    if global["Status"] != "available" {
        return Err(state("Global cluster is not available"));
    }
    if required(input, "Engine")? != required(&global, "Engine")? {
        return Err(invalid("Engine must match the global cluster"));
    }
    if text(input, "EngineVersion").is_some_and(|v| {
        v != global["EngineVersion"].as_str().unwrap_or("")
            && !global["EngineVersion"]
                .as_str()
                .is_some_and(|version| version.starts_with(&format!("{v}.")))
    }) {
        return Err(invalid("EngineVersion must match the global cluster"));
    }
    if global["GlobalClusterMembers"].as_array().unwrap().len() >= 11 {
        return Err(Error::new(
            "GlobalClusterQuotaExceededFault",
            "A global cluster supports one primary and ten secondary regions",
        ));
    }
    if global["GlobalClusterMembers"]
        .as_array()
        .unwrap()
        .iter()
        .any(|member| {
            member["DBClusterArn"]
                .as_str()
                .is_some_and(|arn| arn.split(':').nth(3) == Some(ctx.region.as_str()))
        })
    {
        return Err(state(
            "A global cluster can have only one DB cluster in each region",
        ));
    }
    if let Some(source) = writer(&global) {
        let (source_ctx, name) = regional(ctx, source)?;
        let source = super::load(db, &source_ctx, "cluster", &name)?;
        if source["Status"] != "available" {
            return Err(state(
                "The primary cluster must be available to add a region",
            ));
        }
        if source["StorageEncrypted"] == true {
            return Err(Error::unsupported("Encrypted global cluster replication"));
        }
        if source.get("MasterUserSecret").is_some() {
            return Err(Error::unsupported(
                "Global clusters with managed master credentials",
            ));
        }
        return Ok(Some(source));
    }
    Ok(None)
}
pub(super) fn attach(
    db: &Connection,
    ctx: &Context,
    input: &Value,
    doc: &mut Value,
) -> Result<(), Error> {
    let Some(id) = text(input, "GlobalClusterIdentifier") else {
        return Ok(());
    };
    let source = prepare(db, ctx, input)?;
    let mut global = load(db, ctx, id)?;
    if doc["EngineVersion"] != global["EngineVersion"] {
        return Err(invalid(
            "Regional engine version must match the global cluster",
        ));
    }
    if doc["StorageEncrypted"] != global["StorageEncrypted"] {
        return Err(invalid("Encryption must match the global cluster"));
    }
    doc["GlobalClusterIdentifier"] = global["GlobalClusterIdentifier"].clone();
    if let Some(source) = source {
        doc["Local"]["GlobalSource"] = source["DBClusterArn"].clone();
        doc["Local"]["StandbySource"] = source["Local"]["Id"].clone();
    }
    let primary = writer(&global).is_none();
    global["GlobalClusterMembers"]
        .as_array_mut()
        .unwrap()
        .push(json!({"DBClusterArn":doc["DBClusterArn"],"IsWriter":primary}));
    refresh(&mut global);
    save(db, ctx, &global)
}

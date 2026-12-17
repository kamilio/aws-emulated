//! Global endpoint control plane and colocated, durable regional replication.
//! EndpointId uses local Route 53 metric health checks to select a region.
//! DNS failover, AWS failover propagation delays, manual-reset latching without
//! replication and independently hosted regional emulators are not implemented.
//! Managed replication rules reuse the normal target queue, retries and restart
//! recovery; forwarded events do not reenter replication.
use super::*;

fn region(value: &str) -> Result<(), Error> {
    if !(9..=20).contains(&value.len())
        || !value
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
    {
        return Err(invalid("Invalid endpoint region"));
    }
    Ok(())
}
fn load(db: &Connection, ctx: &Context, n: &str) -> Result<Value, Error> {
    let raw: String = db
        .query_row(
            "SELECT document FROM eventbridge_endpoints WHERE account=?1 AND region=?2 AND name=?3",
            params![ctx.account, ctx.region, n],
            |r| r.get(0),
        )
        .optional()?
        .ok_or_else(missing)?;
    Ok(serde_json::from_str(&raw)?)
}
fn buses(ctx: &Context, doc: &Value) -> Result<Vec<(Context, String, String)>, Error> {
    let list = doc["EventBuses"]
        .as_array()
        .filter(|v| v.len() == 2)
        .ok_or_else(|| invalid("Exactly two EventBuses are required"))?;
    let mut result = Vec::new();
    for item in list {
        let value = required(item, "EventBusArn")?;
        let parts: Vec<_> = value.splitn(6, ':').collect();
        if value.len() > 512
            || parts.len() != 6
            || parts[0] != "arn"
            || parts[1] != ctx.partition()
            || parts[2] != "events"
            || parts[4] != ctx.account
        {
            return Err(invalid(
                "Event buses must belong to this account and partition",
            ));
        }
        region(parts[3])?;
        let n = parts[5]
            .strip_prefix("event-bus/")
            .ok_or_else(|| invalid("Expected an event-bus ARN"))?;
        name(n, 256)?;
        result.push((
            Context {
                region: parts[3].into(),
                ..ctx.clone()
            },
            n.to_owned(),
            value.to_owned(),
        ));
    }
    if result[0].1 != result[1].1 || result[0].0.region == result[1].0.region {
        return Err(invalid(
            "Endpoint buses must have the same name in different regions",
        ));
    }
    let secondary = required(
        &doc["RoutingConfig"]["FailoverConfig"]["Secondary"],
        "Route",
    )?;
    region(secondary)?;
    if secondary == ctx.region
        || !result.iter().any(|(c, _, _)| c.region == ctx.region)
        || !result.iter().any(|(c, _, _)| c.region == secondary)
    {
        return Err(invalid(
            "Event buses must match the home and secondary regions",
        ));
    }
    Ok(result)
}
fn validate(db: &Connection, ctx: &Context, doc: &Value) -> Result<(), Error> {
    if let Some(description) = doc.get("Description") {
        if !description
            .as_str()
            .is_some_and(|s| s.chars().count() <= 512)
        {
            return Err(invalid("Description must contain at most 512 characters"));
        }
    }
    let health = required(
        &doc["RoutingConfig"]["FailoverConfig"]["Primary"],
        "HealthCheck",
    )?;
    let prefix = format!("arn:{}:route53:::healthcheck/", ctx.partition());
    if health.len() > 1600
        || !health.strip_prefix(&prefix).is_some_and(|s| {
            !s.is_empty()
                && s.bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        })
    {
        return Err(invalid("Invalid Route 53 HealthCheck ARN"));
    }
    let replication = required(&doc["ReplicationConfig"], "State")?;
    if !matches!(replication, "ENABLED" | "DISABLED") {
        return Err(invalid("Invalid replication State"));
    }
    if replication == "ENABLED" || doc.get("RoleArn").is_some() {
        let role = required(doc, "RoleArn")?;
        let prefix = format!("arn:{}:iam::{}:role/", ctx.partition(), ctx.account);
        if role.len() > 256
            || !role.strip_prefix(&prefix).is_some_and(|s| {
                !s.is_empty()
                    && s.bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"_+=,.@/-".contains(&b))
            })
        {
            return Err(invalid("Replication requires a valid RoleArn"));
        }
    }
    if replication == "ENABLED" {
        let overlaps:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM eventbridge_endpoints e,json_each(e.document,'$.EventBuses') b,json_each(?3,'$.EventBuses') incoming WHERE e.account=?1 AND e.id!=?2 AND json_extract(e.document,'$.ReplicationConfig.State')='ENABLED' AND json_extract(b.value,'$.EventBusArn')=json_extract(incoming.value,'$.EventBusArn'))",params![ctx.account,doc["EndpointId"].as_str(),doc.to_string()],|r|r.get(0))?;
        if overlaps {
            return Err(Error::unsupported(
                "Multiple replication-enabled endpoints sharing a bus are not supported locally",
            ));
        }
    }
    for (destination, n, _) in buses(ctx, doc)? {
        default_bus(db, &destination)?;
        bus(db, &destination, &n)?;
    }
    Ok(())
}
fn rules(db: &Connection, ctx: &Context, doc: &Value, remove: bool) -> Result<(), Error> {
    let id = required(doc, "EndpointId")?;
    let n = format!("GlobalEndpoint-{}", id.replace('.', "-"));
    let destinations = buses(ctx, doc)?;
    for (index, (destination, bus_name, _)) in destinations.iter().enumerate() {
        let existing:Option<String>=db.query_row("SELECT document FROM eventbridge_rules WHERE account=?1 AND region=?2 AND bus=?3 AND name=?4",params![ctx.account,destination.region,bus_name,n],|r|r.get(0)).optional()?;
        let owned = existing.as_ref().is_some_and(|raw| {
            serde_json::from_str::<Value>(raw)
                .is_ok_and(|r| r["ManagedBy"] == "events.amazonaws.com")
        });
        if owned {
            db.execute("DELETE FROM eventbridge_targets WHERE account=?1 AND region=?2 AND bus=?3 AND rule=?4",params![ctx.account,destination.region,bus_name,n])?;
            db.execute("DELETE FROM eventbridge_rules WHERE account=?1 AND region=?2 AND bus=?3 AND name=?4",params![ctx.account,destination.region,bus_name,n])?;
        }
        if remove || doc["ReplicationConfig"]["State"] != "ENABLED" {
            continue;
        }
        if existing.is_some() && !owned {
            return Err(Error::new(
                "ResourceAlreadyExistsException",
                "A user rule occupies the endpoint replication rule name",
            ));
        }
        let pattern = json!({"source":[{"anything-but":{"prefix":"aws."}}]}).to_string();
        let resource = if bus_name == "default" {
            format!("rule/{n}")
        } else {
            format!("rule/{bus_name}/{n}")
        };
        let rule = json!({"Name":n,"Arn":arn(destination,&resource),"EventBusName":bus_name,"State":"ENABLED","ManagedBy":"events.amazonaws.com","EventPattern":pattern});
        let target = json!({"Id":"replication","Arn":destinations[1-index].2,"RoleArn":doc["RoleArn"],"_EndpointArn":doc["Arn"]});
        db.execute("INSERT INTO eventbridge_rules(account,region,bus,name,document,tags) VALUES(?1,?2,?3,?4,?5,'{}')",params![ctx.account,destination.region,bus_name,n,rule.to_string()])?;
        db.execute("INSERT INTO eventbridge_targets(account,region,bus,rule,id,document) VALUES(?1,?2,?3,?4,'replication',?5)",params![ctx.account,destination.region,bus_name,n,target.to_string()])?;
    }
    Ok(())
}
pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let mut scope = ctx.clone();
    if matches!(action, "DescribeEndpoint" | "ListEndpoints") {
        if let Some(home) = input.get("HomeRegion") {
            let home = home.as_str().ok_or_else(|| invalid("Invalid HomeRegion"))?;
            region(home)?;
            scope.region = home.into();
        }
    }
    let ctx = &scope;
    if action == "ListEndpoints" {
        let prefix = input
            .get("NamePrefix")
            .map(|v| v.as_str().ok_or_else(|| invalid("Invalid NamePrefix")))
            .transpose()?
            .unwrap_or("");
        if input.get("NamePrefix").is_some() {
            name(prefix, 64)?;
        }
        let mut stmt=db.prepare("SELECT name,document FROM eventbridge_endpoints WHERE account=?1 AND region=?2 ORDER BY name")?;
        let mut values = Vec::new();
        for row in stmt.query_map(params![ctx.account, ctx.region], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        })? {
            let (n, raw) = row?;
            if n.starts_with(prefix) {
                values.push(serde_json::from_str(&raw)?);
            }
        }
        let mut pagination = input.clone();
        if let Some(max) = input.get("MaxResults") {
            pagination["Limit"] = max.clone();
        }
        return page(ctx, action, &pagination, values, "Endpoints");
    }
    let n = required(input, "Name")?;
    name(n, 64)?;
    if action == "DescribeEndpoint" {
        return load(db, ctx, n);
    }
    if action == "DeleteEndpoint" {
        let doc = load(db, ctx, n)?;
        rules(db, ctx, &doc, true)?;
        db.execute(
            "DELETE FROM eventbridge_endpoints WHERE account=?1 AND region=?2 AND name=?3",
            params![ctx.account, ctx.region, n],
        )?;
        return Ok(json!({}));
    }
    let mut doc = if action == "CreateEndpoint" {
        if db.query_row("SELECT EXISTS(SELECT 1 FROM eventbridge_endpoints WHERE account=?1 AND region=?2 AND name=?3)",params![ctx.account,ctx.region,n],|r|r.get::<_,bool>(0))? {return Err(Error::new("ResourceAlreadyExistsException","Endpoint already exists"));}
        let id = format!("{}.local", uuid::Uuid::new_v4().simple());
        json!({"Name":n,"Arn":arn(ctx,&format!("endpoint/{n}")),"EndpointId":id,"EndpointUrl":format!("https://{id}.endpoints.event.amazonaws.com"),"State":"ACTIVE","CreationTime":now(),"ReplicationConfig":{"State":"ENABLED"}})
    } else {
        load(db, ctx, n)?
    };
    let previous = doc.clone();
    for field in [
        "Description",
        "RoutingConfig",
        "EventBuses",
        "ReplicationConfig",
        "RoleArn",
    ] {
        if let Some(value) = input.get(field) {
            doc[field] = value.clone();
        }
    }
    // An empty ReplicationConfig uses the documented default.
    if doc["ReplicationConfig"]
        .as_object()
        .is_some_and(|o| o.is_empty())
    {
        doc["ReplicationConfig"] = json!({"State":"ENABLED"});
    }
    validate(db, ctx, &doc)?;
    if action == "UpdateEndpoint" {
        rules(db, ctx, &previous, true)?;
    }
    rules(db, ctx, &doc, false)?;
    doc["LastModifiedTime"] = json!(now());
    db.execute("INSERT INTO eventbridge_endpoints(account,region,name,id,document) VALUES(?1,?2,?3,?4,?5) ON CONFLICT(account,region,name) DO UPDATE SET document=excluded.document",params![ctx.account,ctx.region,n,doc["EndpointId"].as_str(),doc.to_string()])?;
    let fields = if action == "CreateEndpoint" {
        vec![
            "Name",
            "Arn",
            "RoutingConfig",
            "ReplicationConfig",
            "EventBuses",
            "RoleArn",
            "State",
        ]
    } else {
        vec![
            "Name",
            "Arn",
            "RoutingConfig",
            "ReplicationConfig",
            "EventBuses",
            "RoleArn",
            "State",
            "EndpointId",
            "EndpointUrl",
        ]
    };
    Ok(Value::Object(
        fields
            .into_iter()
            .filter_map(|k| doc.get(k).map(|v| (k.into(), v.clone())))
            .collect(),
    ))
}
pub(super) fn publish(
    db: &Connection,
    ctx: &Context,
    input: &Value,
    chain_depth: u32,
    from_pipes: bool,
) -> Result<Value, Error> {
    let id = required(input, "EndpointId")?;
    if id.len() > 50
        || !id.split_once('.').is_some_and(|(a, b)| {
            !a.is_empty()
                && !b.is_empty()
                && a.bytes()
                    .chain(b.bytes())
                    .all(|c| c.is_ascii_alphanumeric() || c == b'-')
        })
    {
        return Err(invalid("Invalid EndpointId"));
    }
    let found: Option<(String, String)> = db
        .query_row(
            "SELECT region,document FROM eventbridge_endpoints WHERE account=?1 AND id=?2",
            params![ctx.account, id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let (home, raw) = found.ok_or_else(missing)?;
    let mut destination = Context {
        region: home,
        ..ctx.clone()
    };
    let doc: Value = serde_json::from_str(&raw)?;
    let configured = buses(&destination, &doc)?;
    if !primary_healthy(db, &destination, &doc)? {
        destination.region = required(
            &doc["RoutingConfig"]["FailoverConfig"]["Secondary"],
            "Route",
        )?
        .into();
    }
    let mut forwarded = input.clone();
    forwarded.as_object_mut().unwrap().remove("EndpointId");
    if let Some(entries) = forwarded["Entries"].as_array_mut() {
        for entry in entries {
            if !entry.is_object() {
                return Err(invalid("Entries must contain event objects"));
            }
            let supplied = entry
                .get("EventBusName")
                .map(|v| v.as_str().ok_or_else(|| invalid("Invalid EventBusName")))
                .transpose()?
                .unwrap_or("default");
            if supplied != configured[0].1 && !configured.iter().any(|(_, _, arn)| arn == supplied)
            {
                return Err(invalid(
                    "EventBusName must match a bus associated with EndpointId",
                ));
            }
            entry["EventBusName"] = json!(configured[0].1);
        }
    }
    put_events_inner(db, &destination, &forwarded, chain_depth, from_pipes, false)
}

pub(super) fn referenced(db: &Connection, ctx: &Context, bus: &str) -> Result<bool, Error> {
    Ok(db.query_row("SELECT EXISTS(SELECT 1 FROM eventbridge_endpoints e,json_each(e.document,'$.EventBuses') b WHERE e.account=?1 AND json_extract(b.value,'$.EventBusArn')=?2)",params![ctx.account,arn(ctx,&format!("event-bus/{bus}"))],|r|r.get(0))?)
}

fn primary_healthy(db: &Connection, ctx: &Context, doc: &Value) -> Result<bool, Error> {
    #[cfg(feature = "route53")]
    {
        let arn = required(
            &doc["RoutingConfig"]["FailoverConfig"]["Primary"],
            "HealthCheck",
        )?;
        let id = arn
            .rsplit_once('/')
            .ok_or_else(|| invalid("Invalid HealthCheck ARN"))?
            .1;
        crate::route53::healthy(db, ctx, id)
    }
    #[cfg(not(feature = "route53"))]
    {
        let _ = (db, ctx, doc);
        Err(Error::unsupported(
            "Endpoint routing requires the native Route 53 health-check service",
        ))
    }
}

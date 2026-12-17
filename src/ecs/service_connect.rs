//! Service Connect control-plane registration. A native managed proxy is not implemented.
use super::*;

#[cfg(feature = "servicediscovery")]
fn namespace(db: &Connection, ctx: &Context, value: &str, create: bool) -> Result<Value, Error> {
    let id = if value.starts_with("arn:") {
        let prefix = format!(
            "arn:{}:servicediscovery:{}:{}:namespace/",
            ctx.partition(),
            ctx.region,
            ctx.account
        );
        value
            .strip_prefix(&prefix)
            .filter(|v| !v.is_empty() && !v.contains('/'))
            .ok_or_else(|| {
                Error::new(
                    "NamespaceNotFoundException",
                    "Namespace is not in this account and region",
                )
            })?
            .to_owned()
    } else {
        if value.is_empty() || value.len() > 1024 || value.contains(['>', '<', '"', '/']) {
            return Err(invalid("Invalid namespace name"));
        }
        let existing: Option<String> = db
            .query_row(
                "SELECT id FROM discovery_namespaces WHERE account=?1 AND region=?2 AND name=?3",
                params![ctx.account, ctx.region, value],
                |r| r.get(0),
            )
            .optional()?;
        if let Some(id) = existing {
            id
        } else if create {
            crate::servicediscovery::dispatch(
                db,
                ctx,
                "CreateHttpNamespace",
                &json!({"Name":value,"CreatorRequestId":uuid::Uuid::new_v4().to_string()}),
            )?;
            db.query_row(
                "SELECT id FROM discovery_namespaces WHERE account=?1 AND region=?2 AND name=?3",
                params![ctx.account, ctx.region, value],
                |r| r.get(0),
            )?
        } else {
            return Err(Error::new(
                "NamespaceNotFoundException",
                "Cloud Map namespace does not exist",
            ));
        }
    };
    crate::servicediscovery::namespace(db, ctx, &id).map_err(|e| {
        if e.code == "NamespaceNotFound" {
            Error::new("NamespaceNotFoundException", e.message)
        } else {
            e
        }
    })
}
#[cfg(not(feature = "servicediscovery"))]
fn namespace(_: &Connection, _: &Context, _: &str, _: bool) -> Result<Value, Error> {
    Err(Error::unsupported(
        "Service Connect requires native Cloud Map",
    ))
}

pub(super) fn defaults(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let value = input["namespace"]
        .as_str()
        .ok_or_else(|| invalid("serviceConnectDefaults.namespace is required"))?;
    if value.is_empty() {
        return Ok(json!({"namespace":""}));
    }
    Ok(json!({"namespace":namespace(db,ctx,value,true)?["Arn"]}))
}
fn saved(db: &Connection, service: &str) -> Result<Option<(Value, Value, String)>, Error> {
    let row: Option<(String, String, String)> = db
        .query_row(
            "SELECT configuration,resources,namespace FROM ecs_service_connect WHERE service=?1",
            [service],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?;
    row.map(|(config, resources, namespace)| {
        Ok((
            serde_json::from_str(&config)?,
            serde_json::from_str(&resources)?,
            namespace,
        ))
    })
    .transpose()
}
#[cfg(feature = "servicediscovery")]
fn remove_resource(db: &Connection, ctx: &Context, resource: &Value) -> Result<(), Error> {
    match crate::servicediscovery::dispatch(
        db,
        ctx,
        "DeleteService",
        &json!({"Id":resource["discoveryArn"]}),
    ) {
        Ok(_) => Ok(()),
        Err(e) if e.code == "ServiceNotFound" => Ok(()),
        Err(e) => Err(e),
    }
}
#[cfg(not(feature = "servicediscovery"))]
fn remove_resource(_: &Connection, _: &Context, _: &Value) -> Result<(), Error> {
    Err(Error::unsupported(
        "Removing Service Connect resources requires native Cloud Map",
    ))
}
pub(super) fn remove(db: &Connection, ctx: &Context, service: &str) -> Result<(), Error> {
    if let Some((_, resources, _)) = saved(db, service)? {
        for resource in resources.as_array().unwrap() {
            remove_resource(db, ctx, resource)?;
        }
        db.execute(
            "DELETE FROM ecs_service_connect WHERE service=?1",
            [service],
        )?;
    }
    Ok(())
}
pub(super) fn deployment(db: &Connection, doc: &mut Value, disabled: bool) -> Result<(), Error> {
    let registration = saved(db, required(doc, "serviceArn")?)?;
    if let Some(primary) = doc["deployments"]
        .as_array_mut()
        .and_then(|v| v.iter_mut().find(|d| d["status"] == "PRIMARY"))
    {
        if let Some((configuration, resources, _)) = registration {
            primary["serviceConnectConfiguration"] = configuration;
            primary["serviceConnectResources"] = resources;
        } else if disabled || primary.get("serviceConnectConfiguration").is_some() {
            primary["serviceConnectConfiguration"] = json!({"enabled":false});
            primary["serviceConnectResources"] = json!([]);
        }
    }
    Ok(())
}
fn name(value: &str, max: usize, dots: bool) -> bool {
    !value.is_empty()
        && value.len() <= max
        && !value.starts_with('-')
        && value.bytes().all(|b| {
            b.is_ascii_lowercase() || b.is_ascii_digit() || b"_-".contains(&b) || dots && b == b'.'
        })
}
pub(super) fn configure(
    db: &Connection,
    ctx: &Context,
    doc: &Value,
    input: &Value,
    definition: &Value,
) -> Result<(), Error> {
    let service = required(doc, "serviceArn")?;
    let previous = saved(db, service)?;
    let Some(supplied) = input.get("serviceConnectConfiguration") else {
        if previous.is_some() && doc["desiredCount"] != 0 {
            return Err(Error::unsupported(
                "Service Connect proxy data plane; use desiredCount=0 for control-plane registration",
            ));
        }
        // A new task definition must still supply all of the registered named ports.
        if let Some((configuration, _, _)) = previous {
            let mut input = input.clone();
            input["serviceConnectConfiguration"] = configuration;
            return configure(db, ctx, doc, &input, definition);
        }
        return Ok(());
    };
    let enabled = supplied["enabled"]
        .as_bool()
        .ok_or_else(|| invalid("serviceConnectConfiguration.enabled must be boolean"))?;
    if !enabled {
        return remove(db, ctx, service);
    }
    if doc["desiredCount"] != 0 {
        return Err(Error::unsupported(
            "Service Connect proxy data plane; use desiredCount=0 for control-plane registration",
        ));
    }
    if !matches!(
        definition["networkMode"].as_str(),
        Some("bridge" | "awsvpc")
    ) {
        return Err(invalid(
            "Service Connect requires bridge or awsvpc networking",
        ));
    }
    for field in [
        "logConfiguration",
        "accessLogConfiguration",
        "containerConfigurations",
    ] {
        if supplied.get(field).is_some() {
            return Err(Error::unsupported(&format!("Service Connect {field}")));
        }
    }
    let mut configuration = supplied.clone();
    let cluster = cluster(db, ctx, required(doc, "clusterArn")?)?;
    let selected = supplied
        .get("namespace")
        .or_else(|| cluster["serviceConnectDefaults"].get("namespace"))
        .and_then(Value::as_str)
        .filter(|v| !v.is_empty())
        .ok_or_else(|| invalid("Service Connect requires a namespace or cluster default"))?;
    let namespace = namespace(db, ctx, selected, supplied.get("namespace").is_none())?;
    let namespace_arn = required(&namespace, "Arn")?;
    configuration["namespace"] = json!(namespace_arn);
    let mut definitions = supplied.get("services").cloned().unwrap_or(json!([]));
    let definitions = definitions
        .as_array_mut()
        .ok_or_else(|| invalid("Service Connect services must be an array"))?;
    let ports = definition["containerDefinitions"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|c| c["portMappings"].as_array().into_iter().flatten())
        .collect::<Vec<_>>();
    let mut names = BTreeSet::new();
    let mut aliases = BTreeSet::new();
    let mut port_names = BTreeSet::new();
    for entry in definitions.iter_mut() {
        for field in ["timeout", "tls"] {
            if entry.get(field).is_some() {
                return Err(Error::unsupported(&format!("Service Connect {field}")));
            }
        }
        let port_name = required(entry, "portName")?.to_owned();
        if !port_names.insert(port_name.clone()) {
            return Err(invalid("Duplicate Service Connect portName"));
        }
        let matches = ports
            .iter()
            .filter(|p| p["name"] == port_name)
            .collect::<Vec<_>>();
        if matches.len() != 1 || matches[0]["protocol"] != "tcp" {
            return Err(invalid(
                "Service Connect portName must select exactly one TCP port mapping",
            ));
        }
        let discovery = entry["discoveryName"]
            .as_str()
            .unwrap_or(&port_name)
            .to_owned();
        if !name(&discovery, 64, false) || !names.insert(discovery.clone()) {
            return Err(invalid("Invalid or duplicate discoveryName"));
        }
        entry["discoveryName"] = json!(discovery);
        if entry
            .get("ingressPortOverride")
            .is_some_and(|v| v.as_u64().is_none_or(|v| v > 65535))
        {
            return Err(invalid("Invalid ingressPortOverride"));
        }
        let client = entry["clientAliases"]
            .as_array_mut()
            .filter(|v| v.len() == 1)
            .ok_or_else(|| {
                invalid("Exactly one client alias is required per Service Connect service")
            })?;
        if client[0].get("testTrafficRules").is_some() {
            return Err(Error::unsupported("Service Connect test traffic routing"));
        }
        let port = client[0]["port"]
            .as_u64()
            .filter(|p| *p <= 65535)
            .ok_or_else(|| invalid("Invalid client alias port"))?;
        let dns = client[0]["dnsName"]
            .as_str()
            .map(str::to_owned)
            .unwrap_or_else(|| format!("{discovery}.{}", namespace["Name"].as_str().unwrap()));
        if !name(&dns, 127, true) || !aliases.insert((dns.clone(), port)) {
            return Err(invalid("Invalid or duplicate client alias"));
        }
        client[0]["dnsName"] = json!(dns);
    }
    configuration["services"] = json!(definitions);
    let mut stmt=db.prepare("SELECT configuration FROM ecs_service_connect WHERE account=?1 AND region=?2 AND namespace=?3 AND service<>?4")?;
    for row in stmt.query_map(
        params![ctx.account, ctx.region, namespace_arn, service],
        |r| r.get::<_, String>(0),
    )? {
        let other: Value = serde_json::from_str(&row?)?;
        for entry in other["services"].as_array().into_iter().flatten() {
            for alias in entry["clientAliases"].as_array().into_iter().flatten() {
                if aliases.contains(&(
                    required(alias, "dnsName")?.to_owned(),
                    alias["port"].as_u64().unwrap(),
                )) {
                    return Err(invalid(
                        "Client alias name and port are already registered in the namespace",
                    ));
                }
            }
        }
    }
    let old_resources = previous.as_ref().map(|v| v.1.clone()).unwrap_or(json!([]));
    let same_namespace = previous.as_ref().is_some_and(|v| v.2 == namespace_arn);
    for resource in old_resources.as_array().unwrap() {
        if !same_namespace || !names.contains(required(resource, "discoveryName")?) {
            remove_resource(db, ctx, resource)?;
        }
    }
    let mut resources: Vec<Value> = vec![];
    for entry in configuration["services"].as_array().unwrap() {
        let discovery = required(entry, "discoveryName")?;
        if let Some(resource) = old_resources
            .as_array()
            .unwrap()
            .iter()
            .find(|r| same_namespace && r["discoveryName"] == discovery)
        {
            #[cfg(feature = "servicediscovery")]
            match crate::servicediscovery::service(db, ctx, required(resource, "discoveryArn")?) {
                Ok(_) => {
                    resources.push(resource.clone());
                    continue;
                }
                Err(error) if error.code == "ServiceNotFound" => {}
                Err(error) => return Err(error),
            }
        }
        #[cfg(feature = "servicediscovery")]
        {
            let created=crate::servicediscovery::dispatch(db,ctx,"CreateService",&json!({"Name":discovery,"NamespaceId":namespace["Id"],"Type":"HTTP","Description":format!("ECS Service Connect registration for {service}")})).map_err(|e|if e.code=="ServiceAlreadyExists"{invalid("Discovery name already exists in the namespace")}else{e})?;
            resources
                .push(json!({"discoveryName":discovery,"discoveryArn":created["Service"]["Arn"]}));
        }
        #[cfg(not(feature = "servicediscovery"))]
        return Err(Error::unsupported(
            "Service Connect requires native Cloud Map",
        ));
    }
    db.execute("INSERT INTO ecs_service_connect(service,account,region,namespace,configuration,resources) VALUES(?1,?2,?3,?4,?5,?6) ON CONFLICT(service) DO UPDATE SET namespace=excluded.namespace,configuration=excluded.configuration,resources=excluded.resources",params![service,ctx.account,ctx.region,namespace_arn,configuration.to_string(),json!(resources).to_string()])?;
    Ok(())
}
pub(super) fn list(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let namespace = namespace(db, ctx, required(input, "namespace")?, false)?;
    let arn = required(&namespace, "Arn")?;
    let limit = input
        .get("maxResults")
        .map_or(Some(10), Value::as_u64)
        .filter(|n| (1..=100).contains(n))
        .ok_or_else(|| invalid("maxResults must be between 1 and 100"))?;
    let scope = json!([ctx.account, ctx.region, arn]);
    let after = if let Some(token) = input.get("nextToken") {
        let raw = URL_SAFE_NO_PAD
            .decode(
                token
                    .as_str()
                    .filter(|s| s.len() < 8192)
                    .ok_or_else(|| invalid("Invalid nextToken"))?,
            )
            .map_err(|_| invalid("Invalid nextToken"))?;
        let token: Value =
            serde_json::from_slice(&raw).map_err(|_| invalid("Invalid nextToken"))?;
        if token["scope"] != scope {
            return Err(invalid("Invalid nextToken"));
        }
        required(&token, "after")?.to_owned()
    } else {
        String::new()
    };
    let mut stmt=db.prepare("SELECT c.service FROM ecs_service_connect c JOIN ecs_services s ON s.account=c.account AND s.region=c.region AND s.arn=c.service WHERE c.account=?1 AND c.region=?2 AND c.namespace=?3 AND c.service>?4 AND json_extract(s.document,'$.status')='ACTIVE' ORDER BY c.service LIMIT ?5")?;
    let mut rows = stmt
        .query_map(
            params![ctx.account, ctx.region, arn, after, (limit + 1) as i64],
            |r| r.get::<_, String>(0),
        )?
        .collect::<Result<Vec<_>, _>>()?;
    let more = rows.len() > limit as usize;
    if more {
        rows.pop();
    }
    let mut result = json!({"serviceArns":rows});
    if more {
        result["nextToken"] = json!(
            URL_SAFE_NO_PAD.encode(json!({"scope":scope,"after":rows.last().unwrap()}).to_string())
        );
    }
    Ok(result)
}

use super::*;

pub(super) fn configured(value: &Value) -> bool {
    value["serviceRegistries"]
        .as_array()
        .is_some_and(|v| !v.is_empty())
}

pub(super) fn validate(
    db: &Connection,
    ctx: &Context,
    service: &Value,
    definition: &Value,
    zones: &[Value],
    check_vpc: bool,
    network: Option<&Value>,
) -> Result<(), Error> {
    let bindings = service["serviceRegistries"]
        .as_array()
        .filter(|v| v.len() <= 1)
        .ok_or_else(|| invalid("Specify at most one Cloud Map service registry"))?;
    if bindings.is_empty() {
        return Ok(());
    }
    #[cfg(not(feature = "servicediscovery"))]
    {
        let _ = (db, ctx, definition, zones, check_vpc, network);
        Err(Error::unsupported(
            "ECS service discovery requires the Cloud Map module",
        ))
    }
    #[cfg(feature = "servicediscovery")]
    {
        if definition["networkMode"] != "awsvpc" {
            return Err(Error::unsupported(
                "ECS service discovery currently requires awsvpc networking",
            ));
        }
        let binding = &bindings[0];
        if binding.as_object().is_none_or(|v| {
            v.keys().any(|k| {
                !matches!(
                    k.as_str(),
                    "registryArn" | "port" | "containerName" | "containerPort"
                )
            })
        }) {
            return Err(invalid("Invalid service registry"));
        }
        let registry = crate::servicediscovery::service(db, ctx, required(binding, "registryArn")?)
            .map_err(|e| invalid(e.message))?;
        if registry["Arn"] != binding["registryArn"] {
            return Err(invalid("registryArn must be a service ARN"));
        }
        let subnets = network::resources(db, ctx, service, network)?;
        let namespace =
            crate::servicediscovery::namespace(db, ctx, required(&registry, "NamespaceId")?)?;
        // Automatic scaling retains the already accepted registry/network binding.
        // Its caller runs inside a scaling transaction and never changes either.
        if namespace["Type"] == "DNS_PRIVATE" && check_vpc {
            let zone = required(&namespace["Properties"]["DnsProperties"], "HostedZoneId")?;
            let saved = if crate::servicediscovery::remote::is_remote(
                db,
                required(&namespace, "Id")?,
            )? {
                zones.iter().find(|v|v["NamespaceArn"]==namespace["Arn"] && v["HostedZoneId"]==zone).cloned()
                    .ok_or_else(|| Error::new("ConflictException","Private namespace requires current Route 53 associations; retry through service discovery"))?
            } else {
                let raw: String = db.query_row(
                    "SELECT internal FROM route53_zones WHERE id=?1",
                    [zone],
                    |r| r.get(0),
                )?;
                serde_json::from_str(&raw)?
            };
            if !saved["VPCs"].as_array().is_some_and(|v| {
                v.iter()
                    .any(|v| v["VPCId"] == subnets[0]["vpcId"] && v["VPCRegion"] == ctx.region)
            }) {
                return Err(invalid(
                    "The service discovery namespace must be associated with the task VPC",
                ));
            }
        }
        let kinds = registry["DnsConfig"]["DnsRecords"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|v| v["Type"].as_str().unwrap_or_default())
            .collect::<Vec<_>>();
        if kinds.iter().any(|v| !matches!(*v, "A" | "SRV")) {
            return Err(Error::unsupported(
                "ECS service discovery currently supports IPv4 A and SRV records",
            ));
        }
        let explicit = binding.get("port");
        if explicit.is_some_and(|v| v.as_u64().is_none_or(|v| !(1..=65535).contains(&v))) {
            return Err(invalid("Invalid service registry port"));
        }
        let container = binding.get("containerName");
        let port = binding.get("containerPort");
        if container.is_some() != port.is_some() || (explicit.is_some() && container.is_some()) {
            return Err(invalid(
                "Specify a registry port or a container name/port pair",
            ));
        }
        if let (Some(name), Some(port)) = (container, port) {
            let matched = definition["containerDefinitions"]
                .as_array()
                .expect("containers")
                .iter()
                .find(|c| &c["name"] == name)
                .is_some_and(|c| {
                    c["portMappings"]
                        .as_array()
                        .is_some_and(|v| v.iter().any(|p| &p["containerPort"] == port))
                });
            if !matched {
                return Err(invalid(
                    "Service registry must reference a task container port",
                ));
            }
        }
        if kinds.contains(&"SRV") && explicit.is_none() && port.is_none() {
            return Err(invalid("SRV service discovery requires a port"));
        }
        Ok(())
    }
}

/// Remove only persisted registrations owned by this task, even in an ECS-only build.
pub(super) fn remove(db: &Connection, task: &Value) -> Result<(), Error> {
    let exists: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='discovery_ecs_instances')", [], |r|r.get(0))?;
    if !exists {
        return Ok(());
    }
    let mut statement =
        db.prepare("SELECT service,id FROM discovery_ecs_instances WHERE task=?1")?;
    let rows = statement
        .query_map([required(task, "taskArn")?], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    // ECS-only builds can clean registrations from either side of the Route 53
    // storage migration without creating or compiling the DNS service.
    let migrated: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='route53_service_records')", [], |r| r.get(0))?;
    let table = if migrated {
        "route53_service_records"
    } else {
        "discovery_dns_records"
    };
    let remote: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='discovery_remote_namespaces')", [], |r|r.get(0))?;
    let records: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name=?1)",
        [table],
        |r| r.get(0),
    )?;
    for (service, id) in rows {
        if remote {
            let namespace: Option<String> = db.query_row("SELECT r.namespace FROM discovery_remote_namespaces r JOIN discovery_services s ON s.namespace=r.namespace WHERE s.id=?1",[&service],|r|r.get(0)).optional()?;
            if let Some(namespace) = namespace {
                db.execute("INSERT OR IGNORE INTO discovery_remote_cleanup(namespace,service,instance,task) VALUES(?1,?2,?3,?4)",params![namespace,service,id,required(task,"taskArn")?])?;
                continue;
            }
        }
        if records {
            let mut statement = db.prepare(&format!(
                "SELECT zone,name,kind,document FROM {table} WHERE service=?1"
            ))?;
            let groups = statement
                .query_map([&service], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, String>(3)?,
                    ))
                })?
                .collect::<Result<Vec<_>, _>>()?;
            for (zone, name, kind, document) in groups {
                let mut records: Vec<Value> = serde_json::from_str(&document)?;
                records.retain(|v| v["instance"] != id);
                if records.is_empty() {
                    db.execute(
                        &format!("DELETE FROM {table} WHERE zone=?1 AND name=?2 AND kind=?3"),
                        params![zone, name, kind],
                    )?;
                } else {
                    db.execute(
                        &format!(
                            "UPDATE {table} SET document=?4 WHERE zone=?1 AND name=?2 AND kind=?3"
                        ),
                        params![zone, name, kind, json!(records).to_string()],
                    )?;
                }
            }
        }
        db.execute(
            "DELETE FROM discovery_instances WHERE service=?1 AND id=?2",
            params![service, id],
        )?;
        db.execute(
            "UPDATE discovery_services SET revision=revision+1 WHERE id=?1",
            [&service],
        )?;
    }
    Ok(())
}

pub(super) fn sync(db: &Connection, task: &Value, internal: &Value) -> Result<(), Error> {
    if !configured(internal)
        || task["lastStatus"] != "RUNNING"
        || task["desiredStatus"] != "RUNNING"
    {
        return Ok(());
    }
    #[cfg(not(feature = "servicediscovery"))]
    {
        let _ = db;
        Err(Error::unsupported(
            "ECS service discovery requires the Cloud Map module",
        ))
    }
    #[cfg(feature = "servicediscovery")]
    {
        let task_arn = required(task, "taskArn")?;
        let ctx = Context {
            account: task_arn.split(':').nth(4).unwrap_or_default().into(),
            region: task_arn.split(':').nth(3).unwrap_or_default().into(),
            endpoint: String::new(),
            access_key: String::new(),
            identity: None,
        };
        let binding = &internal["serviceRegistries"][0];
        let registry =
            crate::servicediscovery::service(db, &ctx, required(binding, "registryArn")?)?;
        let sid = required(&registry, "Id")?;
        let id = task_arn.rsplit('/').next().expect("task ID");
        let existing: Option<(String,String,Option<String>)> = db.query_row("SELECT i.document,i.health,o.task FROM discovery_instances i LEFT JOIN discovery_ecs_instances o ON i.service=o.service AND i.id=o.id WHERE i.service=?1 AND i.id=?2", params![sid,id], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
        if existing
            .as_ref()
            .is_some_and(|(_, _, owner)| owner.as_deref() != Some(task_arn))
        {
            return Err(Error::new(
                "ResourceInUse",
                "Cloud Map instance is owned by another registration",
            ));
        }
        let mut attrs = json!({"AWS_INSTANCE_IPV4":internal["network"]["privateIp"],"AVAILABILITY_ZONE":task["availabilityZone"],"REGION":ctx.region,"ECS_SERVICE_NAME":required(internal,"serviceArn")?.rsplit('/').next().expect("service name"),"ECS_CLUSTER_NAME":required(task,"clusterArn")?.rsplit('/').next().expect("cluster name"),"ECS_TASK_DEFINITION_FAMILY":internal["definition"]["family"]});
        if let Some(port) = binding.get("port").or_else(|| binding.get("containerPort")) {
            attrs["AWS_INSTANCE_PORT"] = json!(
                port.as_u64()
                    .ok_or_else(|| invalid("Invalid registry port"))?
                    .to_string()
            );
        }
        let monitored = internal["definition"]["containerDefinitions"]
            .as_array()
            .expect("containers")
            .iter()
            .any(health::monitored);
        let health = if registry.get("HealthCheckCustomConfig").is_none() {
            "UNKNOWN"
        } else if !monitored || task["healthStatus"] == "HEALTHY" {
            "HEALTHY"
        } else {
            "UNHEALTHY"
        };
        let remote =
            crate::servicediscovery::remote::is_remote(db, required(&registry, "NamespaceId")?)?;
        let changed = existing
            .as_ref()
            .map(|(doc, _, _)| {
                serde_json::from_str::<Value>(doc).map(|mut v| {
                    if remote {
                        v["Attributes"]
                            .as_object_mut()
                            .expect("instance attributes")
                            .remove("AWS_INIT_HEALTH_STATUS");
                    }
                    v["Attributes"] != attrs
                })
            })
            .transpose()?
            .unwrap_or(true);
        if changed {
            if remote && health != "UNKNOWN" {
                attrs["AWS_INIT_HEALTH_STATUS"] = json!(health);
            }
            crate::servicediscovery::dispatch(
                db,
                &ctx,
                "RegisterInstance",
                &json!({"ServiceId":sid,"InstanceId":id,"Attributes":attrs}),
            )?;
            db.execute("INSERT INTO discovery_ecs_instances(service,id,task) VALUES(?1,?2,?3) ON CONFLICT(service,id) DO UPDATE SET task=excluded.task",params![sid,id,task_arn])?;
        }
        if health != "UNKNOWN"
            && !(remote && changed)
            && (changed
                || existing
                    .as_ref()
                    .is_some_and(|(_, previous, _)| previous != health))
        {
            crate::servicediscovery::dispatch(
                db,
                &ctx,
                "UpdateInstanceCustomHealthStatus",
                &json!({"ServiceId":sid,"InstanceId":id,"Status":health}),
            )?;
        }
        Ok(())
    }
}

#[cfg(feature = "discovery")]
pub(super) async fn check(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
    endpoints: Option<&crate::discovery::Discovery>,
) -> Result<Vec<Value>, Error> {
    if !input.is_object() {
        return Err(invalid("Expected a JSON object"));
    }
    #[cfg(feature = "servicediscovery")]
    {
        let request = {
            let db = store.lock()?;
            if !matches!(action, "CreateService" | "UpdateService") {
                return Ok(vec![]);
            }
            let cluster = cluster(
                &db,
                ctx,
                input
                    .get("cluster")
                    .map_or(Ok("default"), |_| required(input, "cluster"))?,
            )?;
            let selected = required(
                input,
                if action == "CreateService" {
                    "serviceName"
                } else {
                    "service"
                },
            )?;
            let current =
                services::load_optional(&db, ctx, required(&cluster, "clusterArn")?, selected)?;
            if action == "CreateService"
                && current
                    .as_ref()
                    .is_some_and(|(doc, _)| doc["status"] != "INACTIVE")
            {
                // The transaction checks the original idempotent creation request.
                return Ok(vec![]);
            }
            let mut value = current
                .map(|(doc, _)| doc)
                .unwrap_or_else(|| json!({"serviceRegistries":[]}));
            if let Some(bindings) = input.get("serviceRegistries") {
                value["serviceRegistries"] = bindings.clone();
            }
            let bindings = value["serviceRegistries"]
                .as_array()
                .filter(|v| v.len() <= 1)
                .ok_or_else(|| invalid("Specify at most one Cloud Map service registry"))?;
            let Some(binding) = bindings.first() else {
                return Ok(vec![]);
            };
            let registry =
                crate::servicediscovery::service(&db, ctx, required(binding, "registryArn")?)
                    .map_err(|e| invalid(e.message))?;
            let namespace =
                crate::servicediscovery::namespace(&db, ctx, required(&registry, "NamespaceId")?)?;
            if namespace["Type"] != "DNS_PRIVATE"
                || !crate::servicediscovery::remote::is_remote(&db, required(&namespace, "Id")?)?
            {
                return Ok(vec![]);
            }
            json!({"NamespaceArn":required(&namespace,"Arn")?,"HostedZoneId":required(&namespace["Properties"]["DnsProperties"],"HostedZoneId")?})
        };
        let endpoints = endpoints.ok_or_else(|| {
            Error::unsupported("ECS private namespaces require discovered Route 53")
        })?;
        let response = endpoints
            .json(
                ctx,
                "route53",
                "AwsEmulatedRoute53.GetCloudMapZone",
                &request,
            )
            .await?;
        if response["NamespaceArn"] != request["NamespaceArn"]
            || response["HostedZoneId"] != request["HostedZoneId"]
            || !response["VPCs"].is_array()
        {
            return Err(Error::internal(
                "Invalid discovered Cloud Map zone response",
            ));
        }
        Ok(vec![response])
    }
    #[cfg(not(feature = "servicediscovery"))]
    {
        let _ = (store, ctx, action, endpoints);
        Ok(vec![])
    }
}

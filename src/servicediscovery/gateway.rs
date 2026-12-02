//! Resolve a gateway's service ARN without copying the Cloud Map catalog.
use super::*;

pub async fn registry(
    store: &Store,
    ctx: &Context,
    input: &Value,
    endpoints: Option<&crate::discovery::Discovery>,
) -> Result<Value, Error> {
    let arn = required(input, "ServiceArn")?;
    if !arn.starts_with(&super::arn(ctx, "service", "")) {
        return Err(invalid(
            "Service ARN does not belong to this account and region",
        ));
    }
    let request = {
        let db = store.lock()?;
        let service = service(&db, ctx, arn)?;
        let ns = namespace(&db, ctx, required(&service, "NamespaceId")?)?;
        if ns["Type"] == "DNS_PRIVATE" && remote::is_remote(&db, required(&ns, "Id")?)? {
            Some(
                json!({"NamespaceArn":required(&ns,"Arn")?,"HostedZoneId":required(&ns["Properties"]["DnsProperties"],"HostedZoneId")?}),
            )
        } else {
            None
        }
    };
    let checked = if let Some(request) = &request {
        let endpoints = endpoints
            .ok_or_else(|| Error::unsupported("Private namespace requires discovered Route 53"))?;
        let response = endpoints
            .json(
                ctx,
                "route53",
                "AwsEmulatedRoute53.GetCloudMapZone",
                request,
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
        Some(response)
    } else {
        None
    };
    // Re-read identity, health and attributes after network I/O. Namespace changes
    // cannot reuse an earlier association proof; ordinary instance edits stay live.
    let db = store.lock()?;
    let service = service(&db, ctx, arn)?;
    let ns = namespace(&db, ctx, required(&service, "NamespaceId")?)?;
    let vpcs = if ns["Type"] == "DNS_PRIVATE" {
        let zone = required(&ns["Properties"]["DnsProperties"], "HostedZoneId")?;
        if remote::is_remote(&db, required(&ns, "Id")?)? {
            let checked = checked
                .filter(|v| v["NamespaceArn"] == ns["Arn"] && v["HostedZoneId"] == zone)
                .ok_or_else(|| {
                    Error::new(
                        "ResourceInUse",
                        "Namespace changed during discovery; retry the request",
                    )
                })?;
            checked["VPCs"].clone()
        } else {
            let saved: String = db.query_row(
                "SELECT internal FROM route53_zones WHERE id=?1",
                [zone],
                |r| r.get(0),
            )?;
            let saved: Value = serde_json::from_str(&saved)?;
            saved["VPCs"].clone()
        }
    } else {
        Value::Null
    };
    Ok(json!({"Service":service,"Namespace":ns,"VPCs":vpcs}))
}

pub async fn instances(
    store: &Store,
    ctx: &Context,
    input: &Value,
    endpoints: Option<&crate::discovery::Discovery>,
) -> Result<Value, Error> {
    let snapshot = registry(store, ctx, input, endpoints).await?;
    let db = store.lock()?;
    let service = service(&db, ctx, required(input, "ServiceArn")?)?;
    let ns = namespace(&db, ctx, required(&service, "NamespaceId")?)?;
    if ns["Arn"] != snapshot["Namespace"]["Arn"]
        || ns["Properties"]["DnsProperties"]["HostedZoneId"]
            != snapshot["Namespace"]["Properties"]["DnsProperties"]["HostedZoneId"]
    {
        return Err(Error::new(
            "ResourceInUse",
            "Namespace changed during discovery",
        ));
    }
    let vpcs = &snapshot["VPCs"];
    let parameters = input.get("QueryParameters").cloned().unwrap_or(json!({}));
    let mut discovered = super::instances::handle(
        &db,
        ctx,
        "DiscoverInstances",
        &json!({
            "NamespaceName":ns["Properties"]["HttpProperties"]["HttpName"], "ServiceName":service["Name"],
            "QueryParameters":parameters,"HealthStatus":"HEALTHY"
        }),
    )?;
    for instance in discovered["Instances"].as_array_mut().expect("instances") {
        let owner: Option<String> = db
            .query_row(
                "SELECT task FROM discovery_ecs_instances WHERE service=?1 AND id=?2",
                params![required(&service, "Id")?, required(instance, "InstanceId")?],
                |r| r.get(0),
            )
            .optional()?;
        if let Some(owner) = owner {
            instance["EcsTaskArn"] = json!(owner);
        }
    }
    Ok(
        json!({"ServiceArn":service["Arn"],"QueryParameters":parameters,"VPCs":vpcs,"Instances":discovered["Instances"]}),
    )
}

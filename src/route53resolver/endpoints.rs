use super::*;
fn local(store: &Store) -> Result<bool, Error> {
    Ok(store.lock()?.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='ec2_resources')",
        [],
        |r| r.get(0),
    )?)
}
pub(super) fn source(store: &Store, services: Option<&Discovery>) -> Result<String, Error> {
    if local(store)? {
        return Ok("local".into());
    }
    let services = services.ok_or_else(|| {
        Error::new(
            "ServiceDisabled",
            "Resolver endpoints require EC2 discovery",
        )
    })?;
    if services.publication()?["services"]["ec2"]
        .as_str()
        .is_none()
    {
        return Err(Error::new(
            "ServiceDisabled",
            "EC2 is not published in service discovery",
        ));
    }
    Ok("remote".into())
}
pub(super) async fn call(
    _store: &Store,
    ctx: &Context,
    services: Option<&Discovery>,
    source: &str,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if source == "local" {
        #[cfg(feature = "ec2")]
        return crate::ec2_catalog::resolver::handle(_store, ctx, action, input).await;
        #[cfg(not(feature = "ec2"))]
        return Err(Error::new(
            "ServiceDisabled",
            "Restore the EC2 module that owns this endpoint",
        ));
    }
    services
        .ok_or_else(|| Error::new("ServiceDisabled", "EC2 discovery is unavailable"))?
        .json(ctx, "ec2", &format!("AwsEmulatedEc2.{action}"), input)
        .await
}
pub(super) async fn vpc(
    store: &Store,
    ctx: &Context,
    id: &str,
    services: Option<&Discovery>,
) -> Result<Value, Error> {
    call(
        store,
        ctx,
        services,
        &source(store, services)?,
        "ReadResolverVpc",
        &json!({"VpcId":id}),
    )
    .await
}
fn request(ctx: &Context, input: &Value) -> Result<Value, Error> {
    required(input, "Name")?;
    if !["INBOUND", "OUTBOUND", "INBOUND_DELEGATION"].contains(&required(input, "Direction")?) {
        return Err(invalid("Invalid endpoint Direction"));
    }
    if input
        .get("ResolverEndpointType")
        .is_some_and(|v| v != "IPV4")
    {
        return Err(Error::unsupported("IPv6 Resolver endpoints"));
    }
    if input
        .get("Protocols")
        .is_some_and(|v| v != &json!(["Do53"]))
    {
        return Err(Error::unsupported("Resolver endpoint DNS over HTTPS"));
    }
    if input.get("OutpostArn").is_some() || input.get("PreferredInstanceType").is_some() {
        if !ctx.owns_outpost_arn(required(input, "OutpostArn")?)
            || !outpost::supported_instance_type(required(input, "PreferredInstanceType")?)
        {
            return Err(invalid("Invalid OutpostArn or PreferredInstanceType"));
        }
    }
    let mut addresses = input
        .get("IpAddresses")
        .or_else(|| input.get("IpAddressesRequest"))
        .and_then(Value::as_array)
        .filter(|v| v.len() >= 2 && v.len() <= 20)
        .ok_or_else(|| invalid("Supply two to twenty endpoint addresses"))?
        .clone();
    for address in &addresses {
        required(address, "SubnetId")?;
        if address.get("Ipv6").is_some() {
            return Err(Error::unsupported("IPv6 Resolver endpoints"));
        }
        if address.get("Ip").is_some_and(|v| {
            v.as_str()
                .is_none_or(|v| v.parse::<std::net::Ipv4Addr>().is_err())
        }) {
            return Err(invalid("Invalid endpoint IP address"));
        }
    }
    addresses.sort_by_key(Value::to_string);
    let mut groups = input["SecurityGroupIds"]
        .as_array()
        .filter(|v| {
            !v.is_empty()
                && v.len() <= 5
                && v.iter().all(|v| v.as_str().is_some_and(|v| !v.is_empty()))
        })
        .ok_or_else(|| invalid("Supply one to five security group IDs"))?
        .clone();
    groups.sort_by_key(Value::to_string);
    if groups.windows(2).any(|v| v[0] == v[1]) {
        return Err(invalid("Duplicate security group"));
    }
    let mut request = selected(input, &["Name", "Direction", "OutpostArn", "PreferredInstanceType"]);
    request["IpAddresses"] = json!(addresses);
    request["SecurityGroupIds"] = json!(groups);
    request["ResolverEndpointType"] = json!("IPV4");
    request["Protocols"] = json!(["Do53"]);
    Ok(request)
}
async fn finish(
    store: &Store,
    ctx: &Context,
    id: &str,
    services: Option<&Discovery>,
) -> Result<(), Error> {
    let saved:Option<(String,String,bool)>=store.lock()?.query_row("SELECT owner,request,release FROM resolver_network_intents WHERE account=?1 AND region=?2 AND id=?3",params![ctx.account,ctx.region,id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
    let Some((source, raw, release)) = saved else {
        return Ok(());
    };
    let input: Value = serde_json::from_str(&raw)?;
    let response = call(
        store,
        ctx,
        services,
        &source,
        if release {
            "ReleaseResolverNetwork"
        } else if input.get("ChangeId").is_some() {
            "UpdateResolverNetwork"
        } else {
            "AcquireResolverNetwork"
        },
        &input,
    )
    .await;
    let response = match response {
        Ok(response) => response,
        Err(error) => {
            if !release
                && matches!(
                    error.code.as_str(),
                    "InvalidParameterException" | "InvalidRequestException"
                )
            {
                // A definitive owner rejection cannot have allocated interfaces. Keep a
                // release intent to fence delayed acquisitions, including during recovery.
                let mut db = store.lock()?;
                let tx = db.transaction()?;
                if input.get("ChangeId").is_some() {
                    let mut doc = load(&tx, ctx, "resolver-endpoint", id)?;
                    doc["Status"] = json!("OPERATIONAL");
                    save(&tx, ctx, "resolver-endpoint", id, &doc)?;
                    tx.execute("DELETE FROM resolver_network_intents WHERE account=?1 AND region=?2 AND id=?3", params![ctx.account,ctx.region,id])?;
                    tx.commit()?;
                    return Err(error);
                }
                remove(&tx, ctx, "resolver-endpoint", id)?;
                tx.execute("UPDATE resolver_network_intents SET release=1 WHERE account=?1 AND region=?2 AND id=?3", params![ctx.account,ctx.region,id])?;
                tx.commit()?;
            }
            return Err(error);
        }
    };
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let still:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM resolver_network_intents WHERE account=?1 AND region=?2 AND id=?3 AND release=?4)",params![ctx.account,ctx.region,id,release],|r|r.get(0))?;
    if !still {
        return Ok(());
    }
    if release {
        remove(&tx, ctx, "resolver-endpoint", id)?;
    } else {
        let mut doc = load(&tx, ctx, "resolver-endpoint", id)?;
        doc["HostVPCId"] = response["HostVPCId"].clone();
        doc["IpAddressCount"] = json!(response["IpAddresses"].as_array().map_or(0, Vec::len));
        doc["Status"] = json!("OPERATIONAL");
        doc["ModificationTime"] = json!(now());
        save(&tx, ctx, "resolver-endpoint", id, &doc)?;
        tx.execute("UPDATE resolver_resources SET network=?4 WHERE account=?1 AND region=?2 AND kind='resolver-endpoint' AND id=?3",params![ctx.account,ctx.region,id,response.to_string()])?;
    }
    tx.execute(
        "DELETE FROM resolver_network_intents WHERE account=?1 AND region=?2 AND id=?3",
        params![ctx.account, ctx.region, id],
    )?;
    tx.commit()?;
    Ok(())
}
pub(super) async fn handle(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
    services: Option<&Discovery>,
) -> Result<Value, Error> {
    let _operation = if action.starts_with("Get") || action.starts_with("List") {
        None
    } else {
        Some(store.resolver_operations.lock().await)
    };
    match action {
        "CreateResolverEndpoint" => {
            let request = request(ctx, input)?;
            let tags = tags(input.get("Tags"), "InvalidParameterException")?;
            token(input)?;
            let existing = {
                let db = store.lock()?;
                replay(&db, ctx, "resolver-endpoint", input, &request)?
            };
            if let Some(doc) = existing {
                if doc["Status"] == "CREATING" {
                    finish(store, ctx, required(&doc, "Id")?, services).await?;
                    return Ok(
                        json!({"ResolverEndpoint":load(&*store.lock()?,ctx,"resolver-endpoint",required(&doc,"Id")?)?}),
                    );
                }
                return Ok(json!({"ResolverEndpoint":doc}));
            }
            let source = source(store, services)?;
            let id = id(if request["Direction"] == "OUTBOUND" {
                "rslvr-out"
            } else {
                "rslvr-in"
            });
            let owner = arn(ctx, "resolver-endpoint", &id);
            let time = now();
            let mut doc = selected(
                &request,
                &[
                    "Name",
                    "Direction",
                    "SecurityGroupIds",
                    "ResolverEndpointType",
                    "Protocols",
                    "OutpostArn",
                    "PreferredInstanceType",
                ],
            );
            doc["Id"] = json!(id);
            doc["Arn"] = json!(owner);
            doc["IpAddressCount"] = json!(request["IpAddresses"].as_array().unwrap().len());
            doc["Status"] = json!("CREATING");
            doc["CreationTime"] = json!(time);
            doc["ModificationTime"] = json!(time);
            if let Some(token) = token(input)? {
                doc["CreatorRequestId"] = json!(token);
            }
            let acquisition = json!({"Owner":owner,"Network":selected(&request,&["IpAddresses","SecurityGroupIds","OutpostArn"])});
            {
                let mut db = store.lock()?;
                let tx = db.transaction()?;
                if let Some(arn) = request["OutpostArn"].as_str()
                    && !outpost::has_resource(&tx, ctx, "outpost-resolver", arn)?
                {
                    return Err(missing());
                }
                insert(
                    &tx,
                    ctx,
                    "resolver-endpoint",
                    &id,
                    &doc,
                    &tags,
                    input,
                    &request,
                )?;
                tx.execute("UPDATE resolver_resources SET network_owner=?4 WHERE account=?1 AND region=?2 AND kind='resolver-endpoint' AND id=?3",params![ctx.account,ctx.region,id,source])?;
                tx.execute("INSERT INTO resolver_network_intents(account,region,id,owner,request) VALUES(?1,?2,?3,?4,?5)",params![ctx.account,ctx.region,id,source,acquisition.to_string()])?;
                tx.commit()?;
            }
            finish(store, ctx, &id, services).await?;
            Ok(json!({"ResolverEndpoint":load(&*store.lock()?,ctx,"resolver-endpoint",&id)?}))
        }
        "AssociateResolverEndpointIpAddress" | "DisassociateResolverEndpointIpAddress" => {
            let id = required(input, "ResolverEndpointId")?;
            let address = input
                .get("IpAddress")
                .filter(|v| v.is_object())
                .ok_or_else(|| invalid("IpAddress is required"))?;
            if address.get("Ipv6").is_some() {
                return Err(Error::unsupported("IPv6 Resolver endpoints"));
            }
            if address.get("Ip").is_some_and(|v| {
                v.as_str()
                    .is_none_or(|v| v.parse::<std::net::Ipv4Addr>().is_err())
            }) {
                return Err(invalid("Invalid endpoint IP address"));
            }
            {
                let mut db = store.lock()?;
                let tx = db.transaction()?;
                let mut doc = load(&tx, ctx, "resolver-endpoint", id)?;
                if doc["Status"] != "OPERATIONAL" {
                    return Err(Error::new(
                        "InvalidRequestException",
                        "Resolver endpoint is changing",
                    ));
                }
                let (source, raw): (String, String) = tx.query_row("SELECT network_owner,network FROM resolver_resources WHERE account=?1 AND region=?2 AND kind='resolver-endpoint' AND id=?3",params![ctx.account,ctx.region,id],|r|Ok((r.get(0)?,r.get(1)?)))?;
                let network: Value = serde_json::from_str(&raw)?;
                let mut addresses = network["IpAddresses"]
                    .as_array()
                    .cloned()
                    .unwrap_or_default();
                if action == "AssociateResolverEndpointIpAddress" {
                    required(address, "SubnetId")?;
                    if address.get("IpId").is_some() {
                        return Err(invalid("IpId is only used when removing an address"));
                    }
                    if addresses.len() >= 20 {
                        return Err(Error::new(
                            "LimitExceededException",
                            "Endpoint address limit reached",
                        ));
                    }
                    if address.get("Ip").is_some()
                        && addresses.iter().any(|v| {
                            v["Ip"] == address["Ip"] && v["SubnetId"] == address["SubnetId"]
                        })
                    {
                        return Err(Error::new(
                            "ResourceExistsException",
                            "Address is already associated",
                        ));
                    }
                    addresses.push(selected(address, &["SubnetId", "Ip"]));
                } else {
                    if address.get("IpId").is_none() && address.get("Ip").is_none() {
                        return Err(invalid("IpId or Ip is required"));
                    }
                    for field in ["IpId", "SubnetId"] {
                        if address.get(field).is_some() {
                            required(address, field)?;
                        }
                    }
                    let index = addresses
                        .iter()
                        .position(|v| {
                            ["IpId", "Ip", "SubnetId"]
                                .iter()
                                .all(|field| address.get(*field).is_none_or(|a| a == &v[*field]))
                        })
                        .ok_or_else(missing)?;
                    if addresses.len() <= 2 {
                        return Err(Error::new(
                            "InvalidRequestException",
                            "Resolver endpoints require at least two IP addresses",
                        ));
                    }
                    addresses.remove(index);
                }
                let change = json!({"Owner":doc["Arn"],"ChangeId":uuid::Uuid::new_v4().to_string(),"PreviousChangeId":network["ChangeId"],"Network":{"IpAddresses":addresses,"SecurityGroupIds":doc["SecurityGroupIds"]}});
                doc["Status"] = json!("UPDATING");
                save(&tx, ctx, "resolver-endpoint", id, &doc)?;
                tx.execute("INSERT INTO resolver_network_intents(account,region,id,owner,request) VALUES(?1,?2,?3,?4,?5)",params![ctx.account,ctx.region,id,source,change.to_string()])?;
                tx.commit()?;
            }
            finish(store, ctx, id, services).await?;
            Ok(json!({"ResolverEndpoint":load(&*store.lock()?,ctx,"resolver-endpoint",id)?}))
        }
        "DeleteResolverEndpoint" => {
            let id = required(input, "ResolverEndpointId")?;
            let doc = {
                let mut db = store.lock()?;
                let tx = db.transaction()?;
                let mut doc = load(&tx, ctx, "resolver-endpoint", id)?;
                if rows(&tx, ctx, "resolver-rule")?
                    .iter()
                    .any(|r| r["ResolverEndpointId"] == id)
                {
                    return Err(Error::new(
                        "ResourceInUseException",
                        "Resolver rules still use this endpoint",
                    ));
                }
                let source:String=tx.query_row("SELECT network_owner FROM resolver_resources WHERE account=?1 AND region=?2 AND kind='resolver-endpoint' AND id=?3",params![ctx.account,ctx.region,id],|r|r.get(0))?;
                doc["Status"] = json!("DELETING");
                save(&tx, ctx, "resolver-endpoint", id, &doc)?;
                tx.execute("INSERT INTO resolver_network_intents(account,region,id,owner,request,release) VALUES(?1,?2,?3,?4,?5,1) ON CONFLICT(account,region,id) DO UPDATE SET release=1",params![ctx.account,ctx.region,id,source,json!({"Owner":doc["Arn"]}).to_string()])?;
                tx.commit()?;
                doc
            };
            if let Err(error) = finish(store, ctx, id, services).await {
                tracing::debug!(%error,"Resolver endpoint cleanup pending");
            }
            Ok(json!({"ResolverEndpoint":doc}))
        }
        "GetResolverEndpoint" => Ok(
            json!({"ResolverEndpoint":load(&*store.lock()?,ctx,"resolver-endpoint",required(input,"ResolverEndpointId")?)?}),
        ),
        "ListResolverEndpoints" => {
            let db = store.lock()?;
            page(
                &db,
                ctx,
                action,
                input,
                "ResolverEndpoints",
                "Id",
                filtered(rows(&db, ctx, "resolver-endpoint")?, input)?,
            )
        }
        "ListResolverEndpointIpAddresses" => {
            let id = required(input, "ResolverEndpointId")?;
            let db = store.lock()?;
            let doc = load(&db, ctx, "resolver-endpoint", id)?;
            let raw:String=db.query_row("SELECT network FROM resolver_resources WHERE account=?1 AND region=?2 AND kind='resolver-endpoint' AND id=?3",params![ctx.account,ctx.region,id],|r|r.get(0))?;
            let network: Value = serde_json::from_str(&raw)?;
            let mut addresses = network["IpAddresses"]
                .as_array()
                .cloned()
                .unwrap_or_default();
            for address in &mut addresses {
                address
                    .as_object_mut()
                    .unwrap()
                    .remove("NetworkInterfaceId");
                address["CreationTime"] = doc["CreationTime"].clone();
                address["ModificationTime"] = doc["ModificationTime"].clone();
            }
            page(&db, ctx, action, input, "IpAddresses", "IpId", addresses)
        }
        "UpdateResolverEndpoint" => {
            let id = required(input, "ResolverEndpointId")?;
            for field in ["IpAddresses", "Protocols"] {
                if input.get(field).is_some() {
                    return Err(Error::unsupported(field));
                }
            }
            if input
                .get("ResolverEndpointType")
                .is_some_and(|v| v != "IPV4")
            {
                return Err(Error::unsupported("IPv6 Resolver endpoints"));
            }
            let mut db = store.lock()?;
            let tx = db.transaction()?;
            let mut doc = load(&tx, ctx, "resolver-endpoint", id)?;
            if doc["Status"] != "OPERATIONAL" {
                return Err(Error::new(
                    "ResourceInUseException",
                    "Resolver endpoint is changing",
                ));
            }
            if let Some(value) = input.get("Name") {
                required(input, "Name")?;
                doc["Name"] = value.clone();
            }
            doc["ModificationTime"] = json!(now());
            save(&tx, ctx, "resolver-endpoint", id, &doc)?;
            tx.commit()?;
            Ok(json!({"ResolverEndpoint":doc}))
        }
        _ => Err(Error::unsupported(action)),
    }
}
pub async fn recover(store: &Store, services: Option<&Discovery>) -> Result<(), Error> {
    let _operation = store.resolver_operations.lock().await;
    let pending = {
        let db = store.lock()?;
        let mut stmt = db.prepare("SELECT account,region,id FROM resolver_network_intents")?;
        stmt.query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    for (account, region, id) in pending {
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        if let Err(error) = finish(store, &ctx, &id, services).await {
            tracing::debug!(%error,%id,"Resolver network recovery pending");
        }
    }
    Ok(())
}

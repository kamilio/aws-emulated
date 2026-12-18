use super::*;
use aws_mock::ec2_catalog::{instance_attributes, qmp, save_instance_attributes};
use std::{collections::BTreeSet, sync::Arc};

#[derive(PartialEq)]
struct Resource {
    kind: String,
    id: String,
    document: String,
    attributes: String,
}

fn snapshot(db: &Connection, ctx: &Context) -> Result<Vec<Resource>, Error> {
    let mut stmt = db.prepare("SELECT kind,id,document,attributes FROM ec2_resources WHERE account=?1 AND region=?2 AND kind IN ('instance','network-interface','elastic-ip','subnet') ORDER BY kind,id")?;
    Ok(stmt
        .query_map(params![ctx.account, ctx.region], |row| {
            Ok(Resource {
                kind: row.get(0)?,
                id: row.get(1)?,
                document: row.get(2)?,
                attributes: row.get(3)?,
            })
        })?
        .collect::<Result<_, _>>()?)
}

pub(crate) async fn handle(
    app: &Arc<App>,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let _operation = app.store.ec2_operations.lock().await;
    // Plan the database changes transactionally, then release its mutex before
    // talking to QEMU. A crash restores either the old or committed bindings.
    let (changes, result) = {
        let mut db = app.store.lock()?;
        let tx = db.transaction()?;
        let before = snapshot(&tx, ctx)?;
        let result = match action {
            "AssociateAddress" => associate(&tx, ctx, input)?,
            "DisassociateAddress" => disassociate(&tx, ctx, input)?,
            _ => super::super::private_addresses(&tx, ctx, action, input)?,
        };
        let after = snapshot(&tx, ctx)?;
        let changes = before
            .into_iter()
            .zip(after)
            .filter(|(a, b)| a != b)
            .collect::<Vec<_>>();
        tx.rollback()?;
        (changes, result)
    };
    let mut revoked = Vec::new();
    for (before, after) in &changes {
        if before.kind != "network-interface" {
            continue;
        }
        let before_doc: Value = serde_json::from_str(&before.document)?;
        let after_doc: Value = serde_json::from_str(&after.document)?;
        for address in before_doc["privateIpAddressesSet"]
            .as_array()
            .into_iter()
            .flatten()
        {
            if !after_doc["privateIpAddressesSet"]
                .as_array()
                .into_iter()
                .flatten()
                .any(|current| current["privateIpAddress"] == address["privateIpAddress"])
            {
                revoked.push((
                    before.id.clone(),
                    text(address, "privateIpAddress")
                        .parse::<std::net::Ipv4Addr>()
                        .map_err(|_| Error::internal("Invalid stored interface address"))?,
                ));
            }
        }
    }
    let mut remove = Vec::new();
    let mut add = Vec::new();
    for (before, after) in &changes {
        if before.kind != "instance" {
            continue;
        }
        let instance: Value = serde_json::from_str(&before.document)?;
        if instance["instanceState"]["name"] != "running" {
            continue;
        }
        let old: Value = serde_json::from_str(&before.attributes)?;
        let new: Value = serde_json::from_str(&after.attributes)?;
        let forwards = |attrs: &Value| -> BTreeSet<String> {
            attrs["ports"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_u64)
                .map(|p| format!("tcp:{}:{p}-:{p}", text(attrs, "localAddress")))
                .chain(
                    attrs["secondaryForwards"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter_map(Value::as_str)
                        .map(str::to_owned),
                )
                .collect()
        };
        let old_forwards = forwards(&old);
        let new = forwards(&new);
        if old_forwards == new {
            continue;
        }
        let port = old["qmpPort"]
            .as_u64()
            .ok_or_else(|| Error::internal("Missing VM control port"))? as u16;
        let old = old_forwards;
        remove.extend(old.difference(&new).cloned().map(|rule| (port, rule)));
        add.extend(new.difference(&old).cloned().map(|rule| (port, rule)));
    }
    let mut undo = Vec::new();
    for (adding, rules) in [(false, &remove), (true, &add)] {
        for (port, rule) in rules {
            // QEMU may apply the command and disconnect before acknowledging it.
            // Include this command in recovery even when its response is lost.
            undo.push((*port, rule.clone(), !adding));
            if let Err(error) = forward(*port, rule, adding).await {
                rollback(&undo).await?;
                return Err(error);
            }
        }
    }
    let persist = (|| -> Result<(), Error> {
        let mut db = app.store.lock()?;
        let tx = db.transaction()?;
        for (before, after) in &changes {
            let mut expected = before.attributes.clone();
            let mut attributes = after.attributes.clone();
            if before.kind == "instance" {
                // IMDS can issue tokens while QEMU is being updated. Preserve
                // those credentials and compare only the runtime fields we own.
                expected = tx.query_row("SELECT attributes FROM ec2_resources WHERE account=?1 AND region=?2 AND kind='instance' AND id=?3", params![ctx.account, ctx.region, before.id], |row| row.get(0))?;
                let old: Value = serde_json::from_str(&before.attributes)?;
                let new: Value = serde_json::from_str(&after.attributes)?;
                let mut current: Value = serde_json::from_str(&expected)?;
                for field in [
                    "localAddress",
                    "ports",
                    "autoPublicIp",
                    "qmpPort",
                    "secondaryForwards",
                ] {
                    if current[field] != old[field] {
                        return Err(Error::new(
                            "IncorrectState",
                            "Instance forwarding changed during the operation; retry the request",
                        ));
                    }
                    current[field] = new[field].clone();
                }
                attributes = current.to_string();
            }
            let count = tx.execute("UPDATE ec2_resources SET document=?1,attributes=?2 WHERE account=?3 AND region=?4 AND kind=?5 AND id=?6 AND document=?7 AND attributes=?8",
                params![after.document, attributes, ctx.account, ctx.region, before.kind, before.id, before.document, expected])?;
            if count != 1 {
                return Err(Error::new(
                    "IncorrectState",
                    "Address binding changed during the operation; retry the request",
                ));
            }
        }
        tx.commit()?;
        // Keep the database mutex until the old address's tracked permissions
        // are gone. Failed commits must preserve those permissions for rollback.
        for (interface, address) in &revoked {
            app.instances
                .network
                .invalidate_address(ctx, interface, (*address).into());
        }
        Ok(())
    })();
    if let Err(error) = persist {
        rollback(&undo).await?;
        return Err(error);
    }
    Ok(result)
}

async fn forward(port: u16, rule: &str, add: bool) -> Result<(), Error> {
    let listener = rule.split_once('-').expect("forward destination").0;
    let command = if add {
        format!("hostfwd_add net0 {rule}")
    } else {
        format!("hostfwd_remove net0 {listener}")
    };
    let result = qmp(
        port,
        json!({"execute":"human-monitor-command","arguments":{"command-line":command}}),
    )
    .await?;
    let expected = if add {
        String::new()
    } else {
        format!("host forwarding rule for {listener} removed")
    };
    if result.as_str().is_none_or(|v| {
        v.trim() != expected
            && (add || v.trim() != format!("host forwarding rule for {listener} not found"))
    }) {
        return Err(Error::internal(format!(
            "Cannot change Elastic IP forwarding: {result}"
        )));
    }
    Ok(())
}

async fn rollback(undo: &[(u16, String, bool)]) -> Result<(), Error> {
    let mut failed = None;
    for (port, rule, add) in undo.iter().rev() {
        if *add {
            // The failed removal may not have taken effect. Normalize to absent
            // before restoring the old listener; the final add verifies recovery.
            let _ = forward(*port, rule, false).await;
        }
        if let Err(error) = forward(*port, rule, *add).await {
            failed = Some(error);
        }
    }
    match failed {
        Some(error) => Err(Error::internal(format!(
            "Cannot restore Elastic IP forwarding; restart the emulator to restore saved bindings: {}",
            error.message
        ))),
        None => Ok(()),
    }
}

fn clear(address: &mut Value) {
    for key in [
        "associationId",
        "networkInterfaceId",
        "networkInterfaceOwnerId",
        "privateIpAddress",
        "instanceId",
    ] {
        address.as_object_mut().expect("address").remove(key);
    }
}

pub(crate) fn release_interface(
    db: &Connection,
    ctx: &Context,
    interface: &Value,
) -> Result<(), Error> {
    for address in list(db, ctx, "elastic-ip")?
        .iter_mut()
        .filter(|address| address["networkInterfaceId"] == interface["networkInterfaceId"])
    {
        clear(address);
        save(
            db,
            ctx,
            "elastic-ip",
            text(address, "allocationId"),
            address,
        )?;
    }
    Ok(())
}

fn instance(
    db: &Connection,
    ctx: &Context,
    interface: &Value,
) -> Result<Option<(Value, Value)>, Error> {
    if interface["requesterManaged"] == true {
        return Err(Error::new(
            "OperationNotPermitted",
            "The network interface is managed by its requesting service",
        ));
    }
    let Some(id) = interface["attachment"]["instanceId"].as_str() else {
        return Ok(None);
    };
    let instance = load(db, ctx, "instance", id)?;
    if !matches!(
        text(&instance["instanceState"], "name"),
        "running" | "stopped"
    ) {
        return Err(Error::new(
            "IncorrectInstanceState",
            "Instance must be running or stopped to change its Elastic IP address",
        ));
    }
    Ok(Some((instance, instance_attributes(db, ctx, id)?)))
}

fn update_instance(
    db: &Connection,
    ctx: &Context,
    interface: &mut Value,
    public: Option<&str>,
) -> Result<(), Error> {
    if let Some((mut instance, mut attrs)) = instance(db, ctx, interface)? {
        let id = required(&instance, "instanceId")?.to_owned();
        // Preserve the launch choice for old databases before replacing the auto IP.
        if attrs.get("autoPublicIp").is_none() {
            attrs["autoPublicIp"] = json!(instance["ipAddress"].is_string());
        }
        let address = match public {
            Some(address) => address.to_owned(),
            None => instances::allocate_local_address(db, rand::random())?,
        };
        attrs["localAddress"] = json!(address);
        if public.is_some() {
            let mut ports = instances::public_ports(db, ctx, interface)?;
            ports.extend(
                attrs["ports"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_u64),
            );
            attrs["ports"] = json!(ports);
        }
        let secondary_public = interface["privateIpAddressesSet"]
            .as_array()
            .into_iter()
            .flatten()
            .any(|ip| ip["primary"] != true && ip["association"]["allocationId"].is_string());
        if public.is_some() || (attrs["autoPublicIp"] == true && !secondary_public) {
            instance["ipAddress"] = json!(address);
            if public.is_none() {
                interface["association"] = json!({"publicIp":address,"ipOwnerId":ctx.account});
            }
        } else {
            instance
                .as_object_mut()
                .expect("instance")
                .remove("ipAddress");
        }
        aws_mock::ec2_catalog::refresh_dns(db, ctx, "network-interface", interface)?;
        instance["networkInterfaceSet"] = json!([interface]);
        aws_mock::ec2_catalog::ipv6::refresh_primary_ipv6(&mut instance);
        aws_mock::ec2_catalog::refresh_dns(db, ctx, "instance", &mut instance)?;
        save(db, ctx, "instance", &id, &instance)?;
        save_instance_attributes(db, ctx, &id, &attrs)?;
    }
    Ok(())
}

fn detach(db: &Connection, ctx: &Context, address: &mut Value) -> Result<(), Error> {
    let Some(id) = address["networkInterfaceId"].as_str().map(str::to_owned) else {
        return Ok(());
    };
    let mut interface = load(db, ctx, "network-interface", &id)?;
    instance(db, ctx, &interface)?;
    let primary = address["privateIpAddress"] == interface["privateIpAddress"];
    if primary {
        interface
            .as_object_mut()
            .expect("interface")
            .remove("association");
    }
    for ip in interface["privateIpAddressesSet"]
        .as_array_mut()
        .into_iter()
        .flatten()
    {
        if ip["privateIpAddress"] == address["privateIpAddress"] {
            ip.as_object_mut()
                .expect("private IP")
                .remove("association");
        }
    }
    let restore_auto = !interface["association"].is_object()
        && !interface["privateIpAddressesSet"]
            .as_array()
            .into_iter()
            .flatten()
            .any(|ip| ip["association"].is_object())
        && instance(db, ctx, &interface)?.is_some_and(|(_, attrs)| attrs["autoPublicIp"] == true);
    if primary || restore_auto {
        update_instance(db, ctx, &mut interface, None)?;
    }
    sync_interface(db, ctx, &interface)?;
    save(db, ctx, "network-interface", &id, &interface)?;
    clear(address);
    save(
        db,
        ctx,
        "elastic-ip",
        text(address, "allocationId"),
        address,
    )
}

fn associate(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let mut address = if let Some(id) = input["AllocationId"].as_str() {
        load(db, ctx, "elastic-ip", id)?
    } else if let Some(ip) = input["PublicIp"].as_str() {
        list(db, ctx, "elastic-ip")?
            .into_iter()
            .find(|a| a["publicIp"] == ip)
            .ok_or_else(|| {
                Error::new(
                    "InvalidAddress.NotFound",
                    "Elastic IP address does not exist",
                )
            })?
    } else {
        return Err(Error::new("MissingParameter", "AllocationId is required"));
    };
    if input["PublicIp"]
        .as_str()
        .is_some_and(|ip| address["publicIp"] != ip)
    {
        return Err(invalid("PublicIp does not match AllocationId"));
    }
    let public = required(&address, "publicIp")?.to_owned();
    if !public
        .parse::<std::net::Ipv4Addr>()
        .is_ok_and(|ip| ip.is_loopback())
    {
        return Err(Error::unsupported(
            "Associating legacy documentation-range Elastic IPs; allocate a new local Elastic IP",
        ));
    }
    let interface_id = match (
        input["InstanceId"].as_str(),
        input["NetworkInterfaceId"].as_str(),
    ) {
        (Some(id), None) => {
            let instance = load(db, ctx, "instance", id)?;
            if !matches!(
                text(&instance["instanceState"], "name"),
                "running" | "stopped"
            ) {
                return Err(Error::new(
                    "IncorrectInstanceState",
                    "Instance must be running or stopped to change its Elastic IP address",
                ));
            }
            required(&instance["networkInterfaceSet"][0], "networkInterfaceId")?.to_owned()
        }
        (None, Some(id)) => id.to_owned(),
        (Some(_), Some(_)) => {
            return Err(Error::new(
                "InvalidParameterCombination",
                "Specify InstanceId or NetworkInterfaceId, not both",
            ));
        }
        (None, None) => {
            return Err(Error::new(
                "MissingParameter",
                "InstanceId or NetworkInterfaceId is required",
            ));
        }
    };
    let interface = load(db, ctx, "network-interface", &interface_id)?;
    instance(db, ctx, &interface)?;
    if let Some(ip) = input["PrivateIpAddress"].as_str()
        && !interface["privateIpAddressesSet"]
            .as_array()
            .into_iter()
            .flatten()
            .any(|a| a["privateIpAddress"] == ip)
    {
        return Err(invalid(
            "Private IP address is not assigned to the network interface",
        ));
    }
    let private = input["PrivateIpAddress"]
        .as_str()
        .unwrap_or(text(&interface, "privateIpAddress"))
        .to_owned();
    if address["networkBorderGroup"] != ctx.region {
        return Err(invalid(
            "Address network border group does not match the interface",
        ));
    }
    if !list(db, ctx, "internet-gateway")?.iter().any(|g| {
        g["attachmentSet"]
            .as_array()
            .into_iter()
            .flatten()
            .any(|a| a["vpcId"] == interface["vpcId"])
    }) {
        return Err(Error::new(
            "Gateway.NotAttached",
            "The VPC has no attached internet gateway",
        ));
    }
    let allow = input["AllowReassociation"]
        .as_str()
        .map(boolean)
        .transpose()?
        .unwrap_or(true);
    if address["networkInterfaceId"] == interface_id && address["privateIpAddress"] == private {
        return Ok(json!({"associationId":address["associationId"]}));
    }
    if address.get("associationId").is_some() && !allow {
        return Err(Error::new(
            "Resource.AlreadyAssociated",
            "Elastic IP address is already associated",
        ));
    }
    detach(db, ctx, &mut address)?;
    if let Some(other) = interface["privateIpAddressesSet"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|ip| ip["privateIpAddress"] == private)
        .and_then(|ip| ip["association"]["allocationId"].as_str())
    {
        let mut other = load(db, ctx, "elastic-ip", other)?;
        detach(db, ctx, &mut other)?;
    }
    let mut interface = load(db, ctx, "network-interface", &interface_id)?;
    let association = new_id("eipassoc");
    address["associationId"] = json!(association);
    address["networkInterfaceId"] = json!(interface_id);
    address["networkInterfaceOwnerId"] = json!(ctx.account);
    address["privateIpAddress"] = json!(private);
    if let Some(id) = interface["attachment"]["instanceId"].as_str() {
        address["instanceId"] = json!(id);
    }
    let binding = json!({"allocationId":address["allocationId"],"associationId":association,"publicIp":public,"ipOwnerId":ctx.account});
    if interface["privateIpAddress"] == private {
        interface["association"] = binding.clone();
    }
    for ip in interface["privateIpAddressesSet"]
        .as_array_mut()
        .into_iter()
        .flatten()
    {
        if ip["privateIpAddress"] == private {
            ip["association"] = binding.clone();
        }
    }
    if interface["privateIpAddress"] == private {
        update_instance(db, ctx, &mut interface, Some(&public))?;
    }
    sync_interface(db, ctx, &interface)?;
    aws_mock::ec2_catalog::refresh_dns(db, ctx, "network-interface", &mut interface)?;
    save(db, ctx, "network-interface", &interface_id, &interface)?;
    save(
        db,
        ctx,
        "elastic-ip",
        text(&address, "allocationId"),
        &address,
    )?;
    Ok(json!({"associationId":association}))
}

fn disassociate(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let id = required(input, "AssociationId")?;
    if let Some(mut address) = list(db, ctx, "elastic-ip")?
        .into_iter()
        .find(|a| a["associationId"] == id)
    {
        detach(db, ctx, &mut address)?;
    }
    Ok(json!({"return":true}))
}

// Stored with the instance so restart restores the same public port selection.
pub(crate) fn secondary_forwards(
    db: &Connection,
    ctx: &Context,
    interface: &Value,
) -> Result<Vec<String>, Error> {
    let bindings: Vec<_> = interface["privateIpAddressesSet"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|ip| ip["primary"] != true && ip["association"]["allocationId"].is_string())
        .collect();
    if bindings.is_empty() {
        return Ok(Vec::new());
    }
    let ports = instances::public_ports(db, ctx, interface)?;
    Ok(bindings
        .iter()
        .flat_map(|ip| {
            ports.iter().map(move |port| {
                format!(
                    "tcp:{}:{port}-{}:{port}",
                    text(&ip["association"], "publicIp"),
                    text(ip, "privateIpAddress")
                )
            })
        })
        .collect())
}

pub(crate) fn sync_interface(
    db: &Connection,
    ctx: &Context,
    interface: &Value,
) -> Result<(), Error> {
    if let Some((mut instance, mut attrs)) = instance(db, ctx, interface)? {
        attrs["secondaryForwards"] = json!(secondary_forwards(db, ctx, interface)?);
        instance["networkInterfaceSet"] = json!([interface]);
        aws_mock::ec2_catalog::ipv6::refresh_primary_ipv6(&mut instance);
        aws_mock::ec2_catalog::refresh_dns(db, ctx, "instance", &mut instance)?;
        let id = text(&instance, "instanceId");
        save(db, ctx, "instance", id, &instance)?;
        save_instance_attributes(db, ctx, id, &attrs)?;
    }
    Ok(())
}

pub(crate) fn bind_instance(
    db: &Connection,
    ctx: &Context,
    interface: &Value,
) -> Result<(), Error> {
    for ip in interface["privateIpAddressesSet"]
        .as_array()
        .into_iter()
        .flatten()
    {
        let Some(allocation) = ip["association"]["allocationId"].as_str() else {
            continue;
        };
        let mut address = load(db, ctx, "elastic-ip", allocation)?;
        address["networkInterfaceId"] = interface["networkInterfaceId"].clone();
        if let Some(id) = interface["attachment"]["instanceId"].as_str() {
            address["instanceId"] = json!(id);
        } else {
            address
                .as_object_mut()
                .expect("address")
                .remove("instanceId");
        }
        save(db, ctx, "elastic-ip", allocation, &address)?;
    }
    Ok(())
}

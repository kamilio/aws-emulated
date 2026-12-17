use super::*;

const KIND: &str = "host";

pub(super) fn handles(action: &str) -> bool {
    matches!(
        action,
        "AllocateHosts" | "DescribeHosts" | "ModifyHosts" | "ReleaseHosts"
    )
}

fn options(input: &Value, row: &mut Value) -> Result<(), Error> {
    for (key, field, allowed) in [
        ("AutoPlacement", "autoPlacement", ["on", "off"]),
        ("HostRecovery", "hostRecovery", ["on", "off"]),
        ("HostMaintenance", "hostMaintenance", ["on", "off"]),
    ] {
        if let Some(value) = input[key].as_str() {
            if !allowed.contains(&value) {
                return Err(invalid(&format!("Invalid {key}")));
            }
            row[field] = json!(value);
        }
    }
    Ok(())
}

pub(super) fn control(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    match action {
        "AllocateHosts" => {
            for key in input
                .as_object()
                .into_iter()
                .flatten()
                .map(|(k, _)| k.as_str())
            {
                if key == "OutpostArn"
                    || key.starts_with("AssetId.")
                    || key.starts_with("CpuOptions.")
                {
                    return Err(Error::unsupported(
                        "Outpost, asset and CPU host allocation options",
                    ));
                }
            }
            let quantity = required(input, "Quantity")?
                .parse::<usize>()
                .ok()
                .filter(|n| (1..=100).contains(n))
                .ok_or_else(|| invalid("Quantity must be between 1 and 100"))?;
            let zone = if let Some(id) = input["AvailabilityZoneId"].as_str() {
                (b'a'..=b'f')
                    .map(|c| format!("{}{}", ctx.region, c as char))
                    .find(|z| zone_id(z) == id)
                    .ok_or_else(|| invalid("Unknown AvailabilityZoneId"))?
            } else {
                required(input, "AvailabilityZone")?.to_owned()
            };
            if !(b'a'..=b'f').any(|c| zone == format!("{}{}", ctx.region, c as char))
                || input["AvailabilityZone"]
                    .as_str()
                    .is_some_and(|z| z != zone)
            {
                return Err(invalid("Invalid AvailabilityZone"));
            }
            let instance_type = input["InstanceType"].as_str();
            let family = input["InstanceFamily"].as_str();
            if instance_type.is_some() == family.is_some() {
                return Err(invalid(
                    "Specify exactly one of InstanceType and InstanceFamily",
                ));
            }
            let value = instance_type.or(family).unwrap();
            if value.is_empty()
                || !value
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || c == b'.' || c == b'-')
                || instance_type.is_some() && !value.contains('.')
                || family.is_some() && value.contains('.')
            {
                return Err(invalid("Invalid instance type or family"));
            }
            for spec in indexed(input, "TagSpecification") {
                if text(&spec, "ResourceType") != KIND {
                    return Err(invalid("Tags must target host"));
                }
            }
            let mut row = json!({"autoPlacement":"off","hostRecovery":"off","hostMaintenance":"off","availabilityZone":zone,"availabilityZoneId":zone_id(&zone),"ownerId":ctx.account,"state":"available","allocationTime":chrono::Utc::now().to_rfc3339(),"instances":[],"tagSet":tags(input,KIND)?,"allowsMultipleInstanceTypes":if family.is_some(){"on"}else{"off"},"hostProperties":{}});
            row["hostProperties"][if family.is_some() {
                "instanceFamily"
            } else {
                "instanceType"
            }] = json!(value);
            options(input, &mut row)?;
            let token = input["ClientToken"].as_str();
            if token.is_some_and(|t| t.is_empty() || t.len() > 64) {
                return Err(invalid("Invalid ClientToken"));
            }
            if let Some(token) = token {
                let prior: Option<String> = db.query_row("SELECT attributes FROM ec2_resources WHERE account=?1 AND region=?2 AND kind='host' AND json_extract(attributes,'$.clientToken')=?3 LIMIT 1",params![ctx.account,ctx.region,token],|r|r.get(0)).optional()?;
                if let Some(prior) = prior {
                    let prior: Value = serde_json::from_str(&prior)?;
                    if prior["request"] != *input {
                        return Err(Error::new(
                            "IdempotentParameterMismatch",
                            "ClientToken already used with different parameters",
                        ));
                    }
                    return Ok(prior["response"].clone());
                }
                row["clientToken"] = json!(token);
            }
            let ids: Vec<_> = (0..quantity).map(|_| new_id("h")).collect();
            let response = json!({"hostIdSet":ids});
            for id in &ids {
                row["hostId"] = json!(id);
                save(db, ctx, KIND, id, &row)?;
                db.execute("UPDATE ec2_resources SET attributes=?5 WHERE account=?1 AND region=?2 AND kind=?3 AND id=?4",params![ctx.account,ctx.region,KIND,id,json!({"clientToken":token,"request":input,"response":response}).to_string()])?;
            }
            Ok(response)
        }
        "DescribeHosts" => describe(db, ctx, input),
        "ModifyHosts" | "ReleaseHosts" => {
            let ids = values(input, "HostId");
            if ids.is_empty() || ids.len() > 100 {
                return Err(invalid("Specify between 1 and 100 HostIds"));
            }
            let mut changes = json!({});
            if action == "ModifyHosts" {
                options(input, &mut changes)?;
                if input.get("InstanceType").is_some() || input.get("InstanceFamily").is_some() {
                    return Err(Error::unsupported("Changing host instance type or family"));
                }
                if changes.as_object().unwrap().is_empty() {
                    return Err(invalid("Specify a host attribute to modify"));
                }
            }
            let mut successful = vec![];
            let mut unsuccessful = vec![];
            for id in ids {
                if successful.contains(&id) {
                    continue;
                }
                let result = (|| -> Result<(), Error> {
                    let mut row = load(db, ctx, KIND, &id)?;
                    if row["state"] != "available" {
                        return Err(Error::new("IncorrectState", "Host must be available"));
                    }
                    if action == "ReleaseHosts" {
                        if list(db, ctx, "instance")?.iter().any(|i| {
                            i["placement"]["hostId"] == id
                                && i["instanceState"]["name"] != "terminated"
                        }) {
                            return Err(Error::new("HostInUse", "Host has instances"));
                        }
                        row["state"] = json!("released");
                        row["releaseTime"] = json!(chrono::Utc::now().to_rfc3339());
                        for mut window in list(db, ctx, "instance-event-window")? {
                            if let Some(targets) =
                                window["associationTarget"]["dedicatedHostIdSet"].as_array_mut()
                            {
                                targets.retain(|target| target != &json!(id));
                            }
                            save(
                                db,
                                ctx,
                                "instance-event-window",
                                text(&window, "instanceEventWindowId"),
                                &window,
                            )?;
                        }
                    } else {
                        for (key, value) in changes.as_object().unwrap() {
                            row[key] = value.clone();
                        }
                    }
                    save(db, ctx, KIND, &id, &row)
                })();
                match result {
                    Ok(()) => successful.push(id),
                    Err(error) => unsuccessful.push(json!({"resourceId":id,"error":{"code":error.code,"message":error.message}})),
                }
            }
            Ok(json!({"successful":successful,"unsuccessful":unsuccessful}))
        }
        _ => Err(Error::unsupported(action)),
    }
}

fn describe(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let ids = values(input, "HostId");
    let mut rows = if ids.is_empty() {
        list(db, ctx, KIND)?
    } else {
        ids.iter()
            .map(|id| load(db, ctx, KIND, id))
            .collect::<Result<Vec<_>, _>>()?
    };
    for filter in indexed(input, "Filter") {
        let name = required(&filter, "Name")?;
        let field = match name {
            "host-id" => "hostId",
            "auto-placement" => "autoPlacement",
            "availability-zone" => "availabilityZone",
            "availability-zone-id" => "availabilityZoneId",
            "state" => "state",
            "host-recovery" => "hostRecovery",
            "host-maintenance" => "hostMaintenance",
            "owner-id" => "ownerId",
            "instance-type" => "instanceType",
            "instance-family" => "instanceFamily",
            "tag-key" => "tag-key",
            name if name.starts_with("tag:") => name,
            _ => return Err(invalid("Unknown host filter")),
        };
        let patterns = values(&filter, "Value")
            .iter()
            .map(|p| glob::Pattern::new(p).map_err(|_| invalid("Invalid filter pattern")))
            .collect::<Result<Vec<_>, _>>()?;
        rows.retain(|row| {
            let candidates: Vec<&str> = if field.starts_with("tag") {
                row["tagSet"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|tag| {
                        if field == "tag-key" {
                            Some(text(tag, "key"))
                        } else if field.strip_prefix("tag:") == Some(text(tag, "key")) {
                            Some(text(tag, "value"))
                        } else {
                            None
                        }
                    })
                    .collect()
            } else if matches!(field, "instanceType" | "instanceFamily") {
                vec![text(&row["hostProperties"], field)]
            } else {
                vec![text(row, field)]
            };
            candidates
                .iter()
                .any(|v| patterns.iter().any(|p| p.matches(v)))
        });
    }
    if input["MaxResults"].as_str().is_some_and(|n| {
        !n.parse::<usize>()
            .ok()
            .is_some_and(|n| (5..=500).contains(&n))
    }) {
        return Err(invalid("MaxResults must be between 5 and 500"));
    }
    endpoints::page(rows, input, "hostSet")
}

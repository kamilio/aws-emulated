use super::*;
use rand::seq::SliceRandom;

pub(super) fn usage(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    if input.get("NextToken").is_some()
        || input.get("MaxResults").is_some_and(|v| {
            !v.as_str()
                .and_then(|s| s.parse::<u64>().ok())
                .is_some_and(|n| (1..=1000).contains(&n))
        })
    {
        return Err(invalid("Invalid usage pagination"));
    }
    let mut r = load(db, ctx, KIND, required(input, "CapacityReservationId")?)?;
    let used = if r["state"] == "active" {
        r["totalInstanceCount"].as_u64().unwrap() - r["availableInstanceCount"].as_u64().unwrap()
    } else {
        0
    };
    r.as_object_mut().unwrap().retain(|key, _| {
        matches!(
            key.as_str(),
            "capacityReservationId"
                | "instanceType"
                | "totalInstanceCount"
                | "availableInstanceCount"
                | "state"
        )
    });
    r["instanceUsageSet"] = if used > 0 {
        json!([{"accountId":ctx.account,"usedInstanceCount":used}])
    } else {
        json!([])
    };
    r["interruptible"] = json!(false);
    Ok(r)
}

fn active(db: &Connection, ctx: &Context, id: &str) -> Result<Value, Error> {
    let r = load(db, ctx, KIND, id)?;
    fleets::independent(&r)?;
    if r["state"] != "active"
        || date(&r["commitmentInfo"], "commitmentEndDate")?.is_some_and(|end| end > Utc::now())
    {
        return Err(Error::new(
            "IncorrectState",
            "Capacity transfers require active reservations outside commitment periods",
        ));
    }
    Ok(r)
}

pub(super) fn apply(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let token = input["ClientToken"].as_str();
    if let Some(token) = token {
        if token.is_empty() || token.len() > 64 || !token.is_ascii() {
            return Err(invalid("Invalid ClientToken"));
        }
        let receipt:Option<(String,String)>=db.query_row("SELECT request,response FROM ec2_capacity_transfers WHERE account=?1 AND region=?2 AND action=?3 AND token=?4",params![ctx.account,ctx.region,action,token],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
        if let Some((request, response)) = receipt {
            if serde_json::from_str::<Value>(&request)? != *input {
                return Err(Error::new(
                    "IdempotentParameterMismatch",
                    "ClientToken already used with different parameters",
                ));
            }
            return Ok(serde_json::from_str(&response)?);
        }
    }
    let split = action == "CreateCapacityReservationBySplitting";
    let id = required(input, "SourceCapacityReservationId")?;
    let mut source = active(db, ctx, id)?;
    let amount = count(input)?;
    let total = source["totalInstanceCount"].as_u64().unwrap();
    if amount > total || split && amount == total {
        return Err(invalid("Insufficient capacity or split would empty source"));
    }
    let mut destination = if split {
        let mut r = source.clone();
        let new = new_id("cr");
        let now = Utc::now().to_rfc3339();
        r["capacityReservationId"] = json!(new);
        r["capacityReservationArn"] = json!(format!(
            "arn:{}:ec2:{}:{}:capacity-reservation/{new}",
            ctx.partition(),
            ctx.region,
            ctx.account
        ));
        r["tagSet"] = tags(input, KIND)?;
        r["createDate"] = json!(now);
        r["startDate"] = json!(now);
        r["totalInstanceCount"] = json!(0);
        r["availableInstanceCount"] = json!(0);
        r.as_object_mut().unwrap().remove("commitmentInfo");
        r.as_object_mut().unwrap().remove("deliveryPreference");
        r
    } else {
        let other = required(input, "DestinationCapacityReservationId")?;
        if other == id {
            return Err(invalid("Destination must differ from source"));
        }
        let r = active(db, ctx, other)?;
        for field in [
            "instanceType",
            "instancePlatform",
            "availabilityZone",
            "tenancy",
            "placementGroupArn",
            "outpostArn",
            "endDateType",
        ] {
            if source[field] != r[field] {
                return Err(invalid(&format!("Capacity reservations differ in {field}")));
            }
        }
        if date(&source, "endDate")? != date(&r, "endDate")? {
            return Err(invalid("Reservation end times differ"));
        }
        r
    };
    let new_total = destination["totalInstanceCount"].as_u64().unwrap() + amount;
    if new_total > i32::MAX as u64 {
        return Err(invalid("Destination capacity exceeds limit"));
    }
    let available = source["availableInstanceCount"].as_u64().unwrap();
    let free = amount.min(available);
    let used = (amount - free) as usize;
    let dest_id = required(&destination, "capacityReservationId")?.to_owned();
    if used > 0 {
        if source["instanceMatchCriteria"] != "open"
            || destination["instanceMatchCriteria"] != "open"
        {
            return Err(invalid("Only open reservations can transfer used capacity"));
        }
        let mut instances = list(db, ctx, "instance")?;
        instances.retain(|i| {
            let spec = &i["capacityReservationSpecification"];
            i["capacityReservationId"] == id
                && i["instanceState"]["name"] == "running"
                && !spec["capacityReservationTarget"].is_object()
                && spec["capacityReservationPreference"]
                    .as_str()
                    .unwrap_or("open")
                    == "open"
        });
        if instances.len() < used {
            return Err(invalid("Insufficient eligible running instances"));
        }
        for instance in instances.partial_shuffle(&mut rand::thread_rng(), used).0 {
            instance["capacityReservationId"] = json!(dest_id);
            save(
                db,
                ctx,
                "instance",
                required(instance, "instanceId")?,
                instance,
            )?;
        }
    }
    source["totalInstanceCount"] = json!(total - amount);
    source["availableInstanceCount"] = json!(available - free);
    if amount == total {
        source["state"] = json!("cancelled");
    }
    destination["totalInstanceCount"] = json!(new_total);
    destination["availableInstanceCount"] =
        json!(destination["availableInstanceCount"].as_u64().unwrap() + free);
    save(db, ctx, KIND, id, &source)?;
    save(db, ctx, KIND, &dest_id, &destination)?;
    let response = json!({"sourceCapacityReservation":source,"destinationCapacityReservation":destination,"instanceCount":amount});
    if let Some(token) = token {
        db.execute(
            "INSERT INTO ec2_capacity_transfers VALUES(?1,?2,?3,?4,?5,?6)",
            params![
                ctx.account,
                ctx.region,
                action,
                token,
                input.to_string(),
                response.to_string()
            ],
        )?;
    }
    Ok(response)
}

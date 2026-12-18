use super::*;

pub(super) const FLEET: &str = "capacity-reservation-fleet";

fn target(input: &Value) -> Result<u64, Error> {
    required(input, "TotalTargetCapacity")?
        .parse::<u64>()
        .ok()
        .filter(|n| *n > 0 && *n <= i32::MAX as u64)
        .ok_or_else(|| invalid("TotalTargetCapacity must be a positive integer"))
}

fn units(target: u64, weight: f64) -> Result<u64, Error> {
    // A decimal weight can put an exact quotient just above an integer in binary.
    let quotient = target as f64 / weight;
    let count = if (quotient - quotient.round()).abs() <= f64::EPSILON * quotient {
        quotient.round()
    } else {
        quotient.ceil()
    };
    if !weight.is_finite()
        || !(0.001..=99.999).contains(&weight)
        || !count.is_finite()
        || count < 1.0
        || count > i32::MAX as f64
    {
        return Err(invalid("Invalid fleet weight or instance count"));
    }
    Ok(count as u64)
}

pub(super) fn create_fleet(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let input = normalize(input);
    if input.as_object().unwrap().keys().any(|k| {
        matches!(
            k.as_str(),
            "InstanceRequirements" | "AvailabilityZone" | "AvailabilityZoneId"
        ) || k.starts_with("InstanceRequirements.")
    }) {
        return Err(Error::unsupported(
            "Internal capacity reservation fleet parameters",
        ));
    }
    let (token, request, fleet_tags) = creation_request(&input, FLEET)?;
    if let Some(token) = token {
        let previous: Option<String> = db.query_row("SELECT attributes FROM ec2_resources WHERE account=?1 AND region=?2 AND kind=?3 AND json_extract(attributes,'$.clientToken')=?4",params![ctx.account,ctx.region,FLEET,token],|r|r.get(0)).optional()?;
        if let Some(previous) = previous {
            let attrs: Value = serde_json::from_str(&previous)?;
            if attrs["request"] != request {
                return Err(Error::new(
                    "IdempotentParameterMismatch",
                    "Client token was used with different fleet parameters",
                ));
            }
            return Ok(attrs["response"].clone());
        }
    }
    let target = target(&input)?;
    let allocation = choice(
        &input,
        "AllocationStrategy",
        "prioritized",
        &["prioritized"],
    )?;
    let tenancy = choice(&input, "Tenancy", "default", &["default", "dedicated"])?;
    let matching = choice(&input, "InstanceMatchCriteria", "open", &["open"])?;
    let end = date(&input, "EndDate")?;
    if end.is_some_and(|d| d <= Utc::now()) {
        return Err(invalid("EndDate must be in the future"));
    }
    let specs = indexed(&input, "InstanceTypeSpecification");
    if specs.is_empty() {
        return Err(Error::new(
            "MissingParameter",
            "InstanceTypeSpecification is required",
        ));
    }
    let mut alternatives = Vec::new();
    let mut chosen = None;
    let mut fleet_zone: Option<String> = None;
    for spec in specs {
        for key in spec.as_object().unwrap().keys() {
            if ![
                "InstanceType",
                "InstancePlatform",
                "Weight",
                "AvailabilityZone",
                "AvailabilityZoneId",
                "EbsOptimized",
                "Priority",
            ]
            .contains(&key.as_str())
            {
                return Err(Error::unsupported(
                    "Capacity reservation fleet specification field",
                ));
            }
        }
        let instance_type = required(&spec, "InstanceType")?;
        if aws_mock::ec2_catalog::types::get(instance_type).is_none() {
            return Err(invalid("Unknown fleet instance type"));
        }
        let platform = platform(&spec)?;
        let weight = spec["Weight"]
            .as_str()
            .unwrap_or("1")
            .parse::<f64>()
            .map_err(|_| invalid("Invalid Weight"))?;
        let count = units(target, weight)?;
        let priority = spec["Priority"]
            .as_str()
            .unwrap_or("0")
            .parse::<u32>()
            .ok()
            .filter(|n| *n <= i32::MAX as u32)
            .ok_or_else(|| invalid("Invalid Priority"))?;
        let ebs = spec["EbsOptimized"]
            .as_str()
            .map(boolean)
            .transpose()?
            .unwrap_or(false);
        let zone = availability_zone(ctx, &spec)?;
        if fleet_zone.as_ref().is_some_and(|z| z != &zone) {
            return Err(invalid(
                "Fleet specifications must use the same availability zone",
            ));
        }
        fleet_zone = Some(zone.clone());
        if chosen.as_ref().is_none_or(|(_, p, _)| priority < *p) {
            chosen = Some((alternatives.len(), priority, count));
        }
        alternatives.push(json!({"instanceType":instance_type,"instancePlatform":platform,"availabilityZone":zone,"availabilityZoneId":zone_id(&zone),"weight":weight,"priority":priority,"ebsOptimized":ebs,"totalInstanceCount":0,"fulfilledCapacity":0.0}));
    }
    let (chosen, _, count) = chosen.unwrap();
    let first = &alternatives[chosen];
    let mut child_request = json!({"InstanceType":first["instanceType"],"InstancePlatform":first["instancePlatform"],
        "AvailabilityZone":first["availabilityZone"],"InstanceCount":count.to_string(),"Tenancy":tenancy,
        "InstanceMatchCriteria":matching,"EbsOptimized":first["ebsOptimized"].to_string()});
    if let Some(end) = end {
        child_request["EndDateType"] = json!("limited");
        child_request["EndDate"] = json!(end.to_rfc3339());
    }
    let id = new_id("crf");
    let mut child = super::create(db, ctx, &child_request)?["capacityReservation"].take();
    child["capacityReservationFleetId"] = json!(id);
    child["tagSet"] = fleet_tags.clone();
    save(
        db,
        ctx,
        KIND,
        required(&child, "capacityReservationId")?,
        &child,
    )?;
    let weight = alternatives[chosen]["weight"].as_f64().unwrap();
    let fulfilled = child["totalInstanceCount"].as_u64().unwrap() as f64 * weight;
    for key in ["capacityReservationId", "totalInstanceCount", "createDate"] {
        alternatives[chosen][key] = child[key].clone();
    }
    alternatives[chosen]["fulfilledCapacity"] = json!(fulfilled);
    let mut fleet = json!({"capacityReservationFleetId":id,"capacityReservationFleetArn":format!("arn:{}:ec2:{}:{}:capacity-reservation-fleet/{id}",ctx.partition(),ctx.region,ctx.account),"state":"active","totalTargetCapacity":target,"totalFulfilledCapacity":fulfilled,"tenancy":tenancy,"instanceMatchCriteria":matching,"allocationStrategy":allocation,"createTime":child["createDate"],"instanceTypeSpecificationSet":alternatives,"tagSet":fleet_tags});
    if let Some(end) = end {
        fleet["endDate"] = json!(end.to_rfc3339());
    }
    let mut response = fleet.clone();
    response
        .as_object_mut()
        .unwrap()
        .remove("capacityReservationFleetArn");
    response
        .as_object_mut()
        .unwrap()
        .remove("instanceTypeSpecificationSet");
    response["fleetCapacityReservationSet"] = json!([alternatives[chosen]]);
    save(db, ctx, FLEET, &id, &fleet)?;
    db.execute("UPDATE ec2_resources SET attributes=?5 WHERE account=?1 AND region=?2 AND kind=?3 AND id=?4",params![ctx.account,ctx.region,FLEET,id,json!({"clientToken":token,"request":request,"response":response}).to_string()])?;
    Ok(response)
}

pub(super) fn independent(r: &Value) -> Result<(), Error> {
    if r["capacityReservationFleetId"].is_string() {
        return Err(Error::new(
            "IncorrectState",
            "Manage this reservation through its Capacity Reservation Fleet",
        ));
    }
    Ok(())
}

fn active(db: &Connection, ctx: &Context, id: &str) -> Result<Value, Error> {
    let fleet = load(db, ctx, FLEET, id)?;
    if fleet["state"] != "active" {
        return Err(Error::new(
            "IncorrectState",
            "The Capacity Reservation Fleet is not active",
        ));
    }
    Ok(fleet)
}

pub(super) fn modify(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let id = required(input, "CapacityReservationFleetId")?;
    let mut fleet = active(db, ctx, id)?;
    let end = date(input, "EndDate")?;
    let remove = input["RemoveEndDate"]
        .as_str()
        .map(boolean)
        .transpose()?
        .unwrap_or(false);
    if end.is_some() && input.get("RemoveEndDate").is_some() {
        return Err(Error::new(
            "InvalidParameterCombination",
            "Specify EndDate or RemoveEndDate",
        ));
    }
    if end.is_some_and(|d| d <= Utc::now()) {
        return Err(invalid("EndDate must be in the future"));
    }
    let resize = input.get("TotalTargetCapacity").is_some();
    if !resize && end.is_none() && !remove {
        return Err(invalid("Specify a new capacity or end date"));
    }
    // Local supply is unlimited, so only the highest-priority specification owns a reservation.
    let spec = fleet["instanceTypeSpecificationSet"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|s| s["capacityReservationId"].is_string())
        .ok_or_else(|| Error::internal("Missing fleet reservation"))?;
    let child_id = required(spec, "capacityReservationId")?.to_owned();
    let mut child = load(db, ctx, KIND, &child_id)?;
    if resize {
        let target = target(input)?;
        let weight = spec["weight"].as_f64().unwrap();
        let count = units(target, weight)?;
        let used = child["totalInstanceCount"].as_u64().unwrap()
            - child["availableInstanceCount"].as_u64().unwrap();
        if count < used {
            return Err(invalid("Fleet target is below consumed capacity"));
        }
        child["totalInstanceCount"] = json!(count);
        child["availableInstanceCount"] = json!(count - used);
        match_existing(db, ctx, &mut child, &mut list(db, ctx, "instance")?)?;
        spec["totalInstanceCount"] = json!(count);
        spec["fulfilledCapacity"] = json!(count as f64 * weight);
        fleet["totalFulfilledCapacity"] = json!(count as f64 * weight);
        fleet["totalTargetCapacity"] = json!(target);
    }
    if let Some(end) = end {
        child["endDateType"] = json!("limited");
        child["endDate"] = json!(end.to_rfc3339());
        fleet["endDate"] = child["endDate"].clone();
    } else if remove {
        child["endDateType"] = json!("unlimited");
        child.as_object_mut().unwrap().remove("endDate");
        fleet.as_object_mut().unwrap().remove("endDate");
    }
    save(db, ctx, KIND, &child_id, &child)?;
    save(db, ctx, FLEET, id, &fleet)?;
    Ok(json!({"return":true}))
}

pub(super) fn cancel(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let ids = values(input, "CapacityReservationFleetId");
    if ids.is_empty() {
        return Err(Error::new("MissingParameter", "Specify fleet IDs"));
    }
    let mut success = Vec::new();
    let mut failed = Vec::new();
    for id in ids {
        let mut fleet = match active(db, ctx, &id) {
            Ok(f) => f,
            Err(e)
                if matches!(
                    e.code.as_str(),
                    "IncorrectState" | "InvalidCapacityReservationFleetId.NotFound"
                ) =>
            {
                failed.push(json!({"capacityReservationFleetId":id,"cancelCapacityReservationFleetError":{"code":e.code,"message":e.message}}));
                continue;
            }
            Err(e) => return Err(e),
        };
        for spec in fleet["instanceTypeSpecificationSet"].as_array().unwrap() {
            if let Some(key) = spec["capacityReservationId"].as_str() {
                let mut child = load(db, ctx, KIND, key)?;
                child["state"] = json!("cancelled");
                child["availableInstanceCount"] = json!(0);
                save(db, ctx, KIND, key, &child)?;
            }
        }
        fleet["state"] = json!("cancelled");
        save(db, ctx, FLEET, &id, &fleet)?;
        success.push(json!({"capacityReservationFleetId":id,"previousFleetState":"active","currentFleetState":"cancelled"}));
    }
    refresh(db, ctx)?;
    Ok(json!({"successfulFleetCancellationSet":success,"failedFleetCancellationSet":failed}))
}

//! Capacity ownership is persisted with instance admission in the EC2 transaction.
use super::*;
mod fleets;
mod transfers;
use chrono::{DateTime, Utc};

const KIND: &str = "capacity-reservation";
const PREFIX: &str = "CapacityReservationSpecification.";

pub(super) fn handles(action: &str) -> bool {
    matches!(
        action,
        "CreateCapacityReservation"
            | "CreateCapacityReservationFleet"
            | "DescribeCapacityReservationFleets"
            | "ModifyCapacityReservationFleet"
            | "CancelCapacityReservationFleets"
            | "CreateCapacityReservationBySplitting"
            | "MoveCapacityReservationInstances"
            | "GetCapacityReservationUsage"
            | "DescribeCapacityReservations"
            | "ModifyCapacityReservation"
            | "CancelCapacityReservation"
    )
}
fn date(input: &Value, field: &str) -> Result<Option<DateTime<Utc>>, Error> {
    input
        .get(field)
        .map(|v| {
            v.as_str()
                .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
                .map(|d| d.with_timezone(&Utc))
                .ok_or_else(|| invalid(&format!("Invalid {field}")))
        })
        .transpose()
}
fn count(input: &Value) -> Result<u64, Error> {
    required(input, "InstanceCount")?
        .parse::<u64>()
        .ok()
        .filter(|n| *n > 0 && *n <= i32::MAX as u64)
        .ok_or_else(|| invalid("InstanceCount must be a positive integer"))
}
fn choice<'a>(
    input: &'a Value,
    field: &str,
    default: &'a str,
    allowed: &[&str],
) -> Result<&'a str, Error> {
    let value = input[field].as_str().unwrap_or(default);
    if !allowed.contains(&value) {
        return Err(invalid(&format!("Invalid {field}")));
    }
    Ok(value)
}

pub(super) fn specification(input: &Value) -> Result<Value, Error> {
    let preference = input[format!("{PREFIX}CapacityReservationPreference")].as_str();
    let target = input[format!("{PREFIX}CapacityReservationTarget.CapacityReservationId")].as_str();
    let group = input
        [format!("{PREFIX}CapacityReservationTarget.CapacityReservationResourceGroupArn")]
    .as_str();
    for key in input.as_object().into_iter().flatten().map(|(k, _)| k) {
        if key.starts_with(PREFIX)
            && ![
                format!("{PREFIX}CapacityReservationPreference"),
                format!("{PREFIX}CapacityReservationTarget.CapacityReservationId"),
                format!("{PREFIX}CapacityReservationTarget.CapacityReservationResourceGroupArn"),
            ]
            .contains(key)
        {
            return Err(Error::unsupported("Capacity reservation target field"));
        }
    }
    if preference.is_some_and(|p| !["open", "none", "capacity-reservations-only"].contains(&p)) {
        return Err(invalid("Invalid CapacityReservationPreference"));
    }
    if target.is_some() && group.is_some()
        || (target.is_some() || group.is_some()) && preference == Some("none")
    {
        return Err(Error::new(
            "InvalidParameterCombination",
            "Specify one reservation target; targets cannot be combined with none preference",
        ));
    }
    let mut result = json!({});
    if let Some(id) = target {
        if !id
            .strip_prefix("cr-")
            .is_some_and(|s| matches!(s.len(), 8 | 17) && s.bytes().all(|c| c.is_ascii_hexdigit()))
        {
            return Err(invalid("Invalid CapacityReservationId"));
        }
        result["capacityReservationTarget"] = json!({"capacityReservationId":id});
    }
    if let Some(group) = group {
        let parts: Vec<_> = group.splitn(6, ':').collect();
        if parts.len() != 6
            || parts[0] != "arn"
            || parts[2] != "resource-groups"
            || !parts[5]
                .strip_prefix("group/")
                .is_some_and(|n| !n.is_empty())
        {
            return Err(invalid("Invalid capacity reservation group ARN"));
        }
        result["capacityReservationTarget"] = json!({"capacityReservationResourceGroupArn":group});
    }
    if target.is_none() && group.is_none() || preference.is_some() {
        result["capacityReservationPreference"] = json!(preference.unwrap_or("open"));
    }
    Ok(result)
}
pub(super) async fn modify_instance(
    app: &App,
    ctx: &Context,
    input: &Value,
) -> Result<Value, Error> {
    use aws_mock::ec2_catalog::{instance_attributes, save_instance_attributes};
    let id = required(input, "InstanceId")?;
    if !input
        .as_object()
        .unwrap()
        .keys()
        .any(|k| k.starts_with(PREFIX))
    {
        return Err(Error::new(
            "MissingParameter",
            "CapacityReservationSpecification is required",
        ));
    }
    let spec = specification(input)?;
    // Resolve remote membership before taking the instance operation and database locks.
    let group = group_members(app, ctx, &spec, None, true).await?;
    let _operation = app.store.ec2_operations.lock().await;
    let mut db = app.store.lock()?;
    let tx = db.transaction()?;
    refresh(&tx, ctx)?;
    let mut instance = load(&tx, ctx, "instance", id)?;
    let mut attrs = instance_attributes(&tx, ctx, id)?;
    if attrs["runtime"] == "eks" {
        return Err(Error::unsupported(
            "Capacity reservation settings for EKS workers",
        ));
    }
    let target = spec["capacityReservationTarget"]["capacityReservationId"].as_str();
    let running = instance["instanceState"]["name"] == "running";
    if running {
        let old = &instance["capacityReservationSpecification"];
        let inactive = if let Some(previous) =
            old["capacityReservationTarget"]["capacityReservationId"].as_str()
        {
            match load(&tx, ctx, KIND, previous) {
                Ok(r) => r["state"] != "active",
                Err(e) if e.code == "InvalidCapacityReservationId.NotFound" => true,
                Err(e) => return Err(e),
            }
        } else {
            false
        };
        if (old["capacityReservationPreference"] != "none" && !inactive)
            || group.is_some()
            || (target.is_none() && spec["capacityReservationPreference"] != "open")
        {
            return Err(Error::new(
                "IncorrectInstanceState",
                "A running instance can only switch from none or an inactive target to open or a specific reservation",
            ));
        }
    } else if instance["instanceState"]["name"] != "stopped" {
        return Err(Error::new(
            "IncorrectInstanceState",
            "Instance must be stopped or running",
        ));
    }
    if let Some(target) = target {
        let reservation = load(&tx, ctx, KIND, target)?;
        if !matches(&instance, &reservation) {
            return Err(invalid(
                "Instance requires a matching active capacity reservation",
            ));
        }
    }
    if let Some((owner, _)) = &group {
        attrs["capacityGroupOwner"] = json!(owner);
    } else {
        attrs.as_object_mut().unwrap().remove("capacityGroupOwner");
    }
    instance["capacityReservationSpecification"] = spec;
    if running {
        acquire_current(&tx, ctx, &mut instance, None)?;
    }
    save(&tx, ctx, "instance", id, &instance)?;
    save_instance_attributes(&tx, ctx, id, &attrs)?;
    tx.commit()?;
    Ok(json!({"return":true}))
}

fn holding(instance: &Value) -> bool {
    matches!(
        instance["instanceState"]["name"].as_str(),
        Some("pending" | "running")
    )
}
fn matches(instance: &Value, reservation: &Value) -> bool {
    reservation["state"] == "active"
        && instance["instanceType"] == reservation["instanceType"]
        && instance["placement"]["availabilityZone"] == reservation["availabilityZone"]
        && instance["placement"]["tenancy"] == reservation["tenancy"]
        && reservation["instancePlatform"]
            == if instance["platform"] == "windows" {
                "Windows"
            } else {
                "Linux/UNIX"
            }
}

// Recompute availability from authoritative instance ownership. Stop, cancellation,
// expiry and crash recovery cannot leave a stale separately maintained counter.
pub(super) fn refresh(db: &Connection, ctx: &Context) -> Result<(), Error> {
    let now = Utc::now();
    let mut reservations = list(db, ctx, KIND)?;
    if reservations.is_empty() {
        return Ok(());
    }
    let mut instances = list(db, ctx, "instance")?;
    let mut owners = std::collections::HashMap::<String, Vec<usize>>::new();
    for (index, instance) in instances.iter().enumerate() {
        if let Some(id) = instance["capacityReservationId"].as_str() {
            owners.entry(id.to_owned()).or_default().push(index);
        }
    }
    for reservation in &mut reservations {
        let original = reservation.clone();
        let activated = reservation["state"] == "scheduled"
            && date(reservation, "startDate")?.is_some_and(|d| d <= now);
        if activated {
            reservation["state"] = json!("active");
        }
        if reservation["state"] == "active"
            && date(reservation, "endDate")?.is_some_and(|d| d <= now)
        {
            reservation["state"] = json!("expired");
            if let Some(id) = reservation["capacityReservationFleetId"].as_str() {
                let mut fleet = load(db, ctx, fleets::FLEET, id)?;
                fleet["state"] = json!("expired");
                save(db, ctx, fleets::FLEET, id, &fleet)?;
            }
        }
        let mut used = 0;
        let id = required(reservation, "capacityReservationId")?;
        for index in owners.remove(id).unwrap_or_default() {
            let instance = &mut instances[index];
            if holding(instance) && reservation["state"] == "active" {
                used += 1;
            } else {
                instance
                    .as_object_mut()
                    .expect("instance")
                    .remove("capacityReservationId");
                save(
                    db,
                    ctx,
                    "instance",
                    required(instance, "instanceId")?,
                    instance,
                )?;
            }
        }
        let total = reservation["totalInstanceCount"].as_u64().unwrap_or(0);
        reservation["availableInstanceCount"] = json!(if reservation["state"] == "active" {
            total.saturating_sub(used)
        } else {
            0
        });
        if activated {
            match_existing(db, ctx, reservation, &mut instances)?;
        }
        if *reservation != original {
            save(
                db,
                ctx,
                KIND,
                required(reservation, "capacityReservationId")?,
                reservation,
            )?;
        }
    }
    Ok(())
}
fn match_existing(
    db: &Connection,
    ctx: &Context,
    reservation: &mut Value,
    instances: &mut [Value],
) -> Result<(), Error> {
    if reservation["instanceMatchCriteria"] != "open" || reservation["state"] != "active" {
        return Ok(());
    }
    for instance in instances {
        if reservation["availableInstanceCount"] == 0 {
            break;
        }
        let spec = &instance["capacityReservationSpecification"];
        if instance["instanceState"]["name"] != "running"
            || instance["capacityReservationId"].is_string()
            || spec["capacityReservationTarget"].is_object()
            || spec["capacityReservationPreference"]
                .as_str()
                .unwrap_or("open")
                != "open"
            || !matches(instance, reservation)
        {
            continue;
        }
        if aws_mock::ec2_catalog::instance_attributes(db, ctx, required(instance, "instanceId")?)?["runtime"]
            == "eks"
        {
            continue;
        }
        instance["capacityReservationId"] = reservation["capacityReservationId"].clone();
        reservation["availableInstanceCount"] =
            json!(reservation["availableInstanceCount"].as_u64().unwrap() - 1);
        save(
            db,
            ctx,
            "instance",
            required(instance, "instanceId")?,
            instance,
        )?;
    }
    Ok(())
}

// The caller saves the instance and commits its admission in this same transaction.
pub(super) fn acquire(
    db: &Connection,
    ctx: &Context,
    instance: &mut Value,
    group: Option<&(String, Vec<String>)>,
) -> Result<(), Error> {
    refresh(db, ctx)?;
    acquire_current(db, ctx, instance, group)
}

fn acquire_current(
    db: &Connection,
    ctx: &Context,
    instance: &mut Value,
    group: Option<&(String, Vec<String>)>,
) -> Result<(), Error> {
    instance
        .as_object_mut()
        .expect("instance")
        .remove("capacityReservationId");
    let spec = &instance["capacityReservationSpecification"];
    let preference = spec["capacityReservationPreference"]
        .as_str()
        .unwrap_or("open");
    if preference == "none" {
        return Ok(());
    }
    let target = spec["capacityReservationTarget"]["capacityReservationId"].as_str();
    #[cfg(feature = "resourcegroups")]
    let local_members;
    let members = if let Some(arn) =
        spec["capacityReservationTarget"]["capacityReservationResourceGroupArn"].as_str()
    {
        let (owner, members) = group
            .ok_or_else(|| Error::internal("Capacity group was not resolved before admission"))?;
        if owner == "local" {
            #[cfg(feature = "resourcegroups")]
            {
                local_members = match aws_mock::resourcegroups::members(db, ctx, arn) {
                    Err(e) if e.code == "NotFoundException" => Vec::new(),
                    r => r.map_err(group_error)?,
                };
                Some(&local_members)
            }
            #[cfg(not(feature = "resourcegroups"))]
            {
                let _ = (arn, db);
                return Err(Error::new(
                    "ServiceDisabled",
                    "Restore the original Resource Groups module",
                ));
            }
        } else {
            Some(members)
        }
    } else {
        None
    };
    let candidates = if let Some(id) = target {
        vec![load(db, ctx, KIND, id)?]
    } else {
        list(db, ctx, KIND)?
    };
    if let Some(reservation) = candidates.iter().find(|r| {
        (members.map_or_else(
            || target.is_some() || r["instanceMatchCriteria"] == "open",
            |members| {
                members
                    .iter()
                    .any(|arn| r["capacityReservationArn"] == *arn)
            },
        )) && matches(instance, r)
            && r["availableInstanceCount"].as_u64().unwrap_or(0) > 0
    }) {
        instance["capacityReservationId"] = reservation["capacityReservationId"].clone();
        return Ok(());
    }
    if target.is_some() || preference == "capacity-reservations-only" {
        return Err(Error::new(
            if target.is_some() && candidates.iter().any(|r| matches(instance, r)) {
                "ReservationCapacityExceeded"
            } else {
                "InsufficientInstanceCapacity"
            },
            "No matching capacity reservation has available capacity",
        ));
    }
    Ok(())
}

fn group_error(error: Error) -> Error {
    if matches!(
        error.code.as_str(),
        "NotFoundException" | "BadRequestException"
    ) {
        invalid("The capacity reservation group ARN is invalid")
    } else {
        error
    }
}

// Persist only which service owns the group. Membership stays authoritative at that owner.
pub(super) async fn group_members(
    app: &App,
    ctx: &Context,
    spec: &Value,
    owner: Option<&str>,
    launching: bool,
) -> Result<Option<(String, Vec<String>)>, Error> {
    let Some(arn) =
        spec["capacityReservationTarget"]["capacityReservationResourceGroupArn"].as_str()
    else {
        return Ok(None);
    };
    if !arn.starts_with(&format!(
        "arn:{}:resource-groups:{}:{}:group/",
        ctx.partition(),
        ctx.region,
        ctx.account
    )) {
        return Err(invalid(
            "The capacity group must belong to the calling account and region",
        ));
    }
    let owner = owner.unwrap_or(if cfg!(feature = "resourcegroups") {
        "local"
    } else {
        "remote"
    });
    let result = async {
        if owner == "local" {
            #[cfg(feature = "resourcegroups")]
            return aws_mock::resourcegroups::members(&*app.store.lock()?, ctx, arn);
            #[cfg(not(feature = "resourcegroups"))]
            return Err(Error::new(
                "ServiceDisabled",
                "Restore the original Resource Groups module",
            ));
        }
        let discovery = app.services.as_ref().ok_or_else(|| {
            Error::new(
                "ServiceDisabled",
                "Resource Groups service discovery is required",
            )
        })?;
        let response = discovery
            .json(
                ctx,
                "resource-groups",
                "Local.CapacityPoolMembers",
                &json!({"Group":arn}),
            )
            .await?;
        let members: Vec<String> = serde_json::from_value(response["members"].clone())
            .map_err(|_| Error::internal("Invalid capacity group members"))?;
        let prefix = format!(
            "arn:{}:ec2:{}:{}:capacity-reservation/",
            ctx.partition(),
            ctx.region,
            ctx.account
        );
        if members.iter().any(|member| !member.starts_with(&prefix)) {
            return Err(Error::internal(
                "Capacity group contains a foreign reservation",
            ));
        }
        Ok(members)
    }
    .await;
    let members = match result {
        Err(e) if !launching && e.code == "NotFoundException" => Vec::new(),
        r => r.map_err(group_error)?,
    };
    Ok(Some((owner.to_owned(), members)))
}

// On-demand instances targeting a pool can acquire reservations added after launch.
pub(super) async fn reconcile_groups(app: &App, ctx: &Context) -> Result<(), Error> {
    let _operation = app.store.ec2_operations.lock().await;
    let candidates = {
        let mut db = app.store.lock()?;
        let tx = db.transaction()?;
        refresh(&tx, ctx)?;
        let mut candidates = Vec::new();
        for instance in list(&tx, ctx, "instance")? {
            if instance["instanceState"]["name"]=="running" && instance["capacityReservationId"].is_null()
                && instance["capacityReservationSpecification"]["capacityReservationTarget"]["capacityReservationResourceGroupArn"].is_string() {
                let attrs=aws_mock::ec2_catalog::instance_attributes(&tx,ctx,required(&instance,"instanceId")?)?;
                if attrs["runtime"]!="eks" {candidates.push((instance,attrs));}
            }
        }
        tx.commit()?;
        candidates
    };
    let mut groups = BTreeMap::new();
    for (instance, attrs) in &candidates {
        let spec = &instance["capacityReservationSpecification"];
        let key = (
            text(
                &spec["capacityReservationTarget"],
                "capacityReservationResourceGroupArn",
            )
            .to_owned(),
            attrs["capacityGroupOwner"].as_str().map(str::to_owned),
        );
        if !groups.contains_key(&key) {
            groups.insert(
                key,
                group_members(app, ctx, spec, attrs["capacityGroupOwner"].as_str(), false).await?,
            );
        }
    }
    let mut db = app.store.lock()?;
    let tx = db.transaction()?;
    for (snapshot, attrs) in candidates {
        let mut instance = load(&tx, ctx, "instance", required(&snapshot, "instanceId")?)?;
        if instance["instanceState"]["name"] != "running"
            || !instance["capacityReservationId"].is_null()
            || instance["capacityReservationSpecification"]
                != snapshot["capacityReservationSpecification"]
        {
            continue;
        }
        let spec = instance["capacityReservationSpecification"].clone();
        let key = (
            text(
                &spec["capacityReservationTarget"],
                "capacityReservationResourceGroupArn",
            )
            .to_owned(),
            attrs["capacityGroupOwner"].as_str().map(str::to_owned),
        );
        instance["capacityReservationSpecification"]["capacityReservationPreference"] =
            json!("open");
        acquire(
            &tx,
            ctx,
            &mut instance,
            groups.get(&key).and_then(Option::as_ref),
        )?;
        instance["capacityReservationSpecification"] = spec;
        save(
            &tx,
            ctx,
            "instance",
            required(&instance, "instanceId")?,
            &instance,
        )?;
    }
    refresh(&tx, ctx)?;
    tx.commit()?;
    Ok(())
}

pub(super) fn control(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    refresh(db, ctx)?;
    match action {
        "CreateCapacityReservationFleet" => fleets::create_fleet(db, ctx, input),
        "ModifyCapacityReservationFleet" => fleets::modify(db, ctx, input),
        "CancelCapacityReservationFleets" => fleets::cancel(db, ctx, input),
        "DescribeCapacityReservationFleets" => {
            let rows = selected(db, ctx, fleets::FLEET, "CapacityReservationFleetId", input)?;
            page(ctx, rows, input, action)
        }
        "CreateCapacityReservation" => create(db, ctx, &normalize(input)),
        "CreateCapacityReservationBySplitting" | "MoveCapacityReservationInstances" => {
            transfers::apply(db, ctx, action, &normalize(input))
        }
        "GetCapacityReservationUsage" => transfers::usage(db, ctx, input),
        "DescribeCapacityReservations" => {
            let rows = selected(db, ctx, KIND, "CapacityReservationId", input)?;
            page(ctx, rows, input, action)
        }
        "ModifyCapacityReservation" => {
            let id = required(input, "CapacityReservationId")?;
            let mut reservation = load(db, ctx, KIND, id)?;
            fleets::independent(&reservation)?;
            if reservation["state"] != "active" {
                return Err(Error::new(
                    "IncorrectState",
                    "Only active reservations can be modified",
                ));
            }
            let committed = date(&reservation["commitmentInfo"], "commitmentEndDate")?
                .filter(|d| *d > Utc::now());
            if input.get("InstanceCount").is_some() {
                let count = count(input)?;
                let consumed = reservation["totalInstanceCount"].as_u64().unwrap()
                    - reservation["availableInstanceCount"].as_u64().unwrap();
                if count < consumed
                    || committed.is_some()
                        && count
                            < reservation["commitmentInfo"]["committedInstanceCount"]
                                .as_u64()
                                .unwrap_or(0)
                {
                    return Err(invalid(
                        "InstanceCount cannot be less than consumed or committed capacity",
                    ));
                }
                reservation["totalInstanceCount"] = json!(count);
                reservation["availableInstanceCount"] = json!(count - consumed);
            }
            let end_type = choice(
                input,
                "EndDateType",
                text(&reservation, "endDateType"),
                &["limited", "unlimited"],
            )?
            .to_owned();
            let end = date(input, "EndDate")?.or(date(&reservation, "endDate")?);
            if end_type == "limited" {
                let end = end.ok_or_else(|| invalid("Limited reservations require EndDate"))?;
                if end <= Utc::now() || committed.is_some_and(|d| end < d) {
                    return Err(invalid(
                        "EndDate precedes current time or the commitment end",
                    ));
                }
                reservation["endDate"] = json!(end.to_rfc3339());
            } else {
                reservation
                    .as_object_mut()
                    .expect("reservation")
                    .remove("endDate");
            }
            reservation["endDateType"] = json!(end_type);
            reservation["instanceMatchCriteria"] = json!(choice(
                input,
                "InstanceMatchCriteria",
                text(&reservation, "instanceMatchCriteria"),
                &["open", "targeted"]
            )?);
            save(db, ctx, KIND, id, &reservation)?;
            Ok(json!({"return":true}))
        }
        "CancelCapacityReservation" => {
            let id = required(input, "CapacityReservationId")?;
            let mut reservation = load(db, ctx, KIND, id)?;
            fleets::independent(&reservation)?;
            reservation["state"] = json!("cancelled");
            reservation["availableInstanceCount"] = json!(0);
            save(db, ctx, KIND, id, &reservation)?;
            refresh(db, ctx)?;
            Ok(json!({"return":true}))
        }
        _ => Err(Error::unsupported(action)),
    }
}
fn normalize(input: &Value) -> Value {
    // AWS SDKs use both EC2 Query spellings for creation tags.
    let mut normalized = input.clone();
    for (key, value) in input.as_object().into_iter().flatten() {
        if let Some(suffix) = key.strip_prefix("TagSpecifications.") {
            normalized.as_object_mut().expect("request").remove(key);
            normalized[format!("TagSpecification.{suffix}")] = value.clone();
        }
    }
    normalized
}
fn platform(input: &Value) -> Result<&str, Error> {
    let platform = required(input, "InstancePlatform")?;
    if ![
        "Linux/UNIX",
        "Red Hat Enterprise Linux",
        "SUSE Linux",
        "Windows",
        "Windows with SQL Server",
        "Windows with SQL Server Enterprise",
        "Windows with SQL Server Standard",
        "Windows with SQL Server Web",
        "Linux with SQL Server Standard",
        "Linux with SQL Server Web",
        "Linux with SQL Server Enterprise",
        "RHEL with SQL Server Standard",
        "RHEL with SQL Server Enterprise",
        "RHEL with SQL Server Web",
        "RHEL with HA",
        "RHEL with HA and SQL Server Standard",
        "RHEL with HA and SQL Server Enterprise",
        "Ubuntu Pro",
    ]
    .contains(&platform)
    {
        return Err(invalid("Invalid InstancePlatform"));
    }
    Ok(platform)
}
fn availability_zone(ctx: &Context, input: &Value) -> Result<String, Error> {
    let zone = (b'a'..=b'f')
        .map(|c| format!("{}{}", ctx.region, c as char))
        .find(|z| {
            (input["AvailabilityZone"].is_null() || input["AvailabilityZone"] == *z)
                && (input["AvailabilityZoneId"].is_null()
                    || input["AvailabilityZoneId"] == zone_id(z))
        })
        .ok_or_else(|| invalid("Availability zone does not belong to the region"))?;
    if input["AvailabilityZone"].is_null() && input["AvailabilityZoneId"].is_null() {
        return Err(Error::new(
            "MissingParameter",
            "Specify AvailabilityZone or AvailabilityZoneId",
        ));
    }
    Ok(zone)
}
fn creation_request<'a>(
    input: &'a Value,
    kind: &str,
) -> Result<(Option<&'a str>, Value, Value), Error> {
    let token = input["ClientToken"].as_str();
    if token.is_some_and(|s| s.is_empty() || s.len() > 64 || !s.is_ascii()) {
        return Err(invalid("ClientToken must contain 1 to 64 ASCII characters"));
    }
    let mut request = input.clone();
    let object = request
        .as_object_mut()
        .ok_or_else(|| invalid("Expected request parameters"))?;
    object.remove("ClientToken");
    object.remove("DryRun");
    let mut request_tags = tags(input, kind)?;
    request_tags
        .as_array_mut()
        .expect("tags")
        .sort_by(|a, b| text(a, "key").cmp(text(b, "key")));
    object.retain(|k, _| !k.starts_with("TagSpecification."));
    object.insert("Tags".into(), request_tags.clone());
    Ok((token, request, request_tags))
}
fn create(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let instance_type = required(input, "InstanceType")?;
    let platform = platform(input)?;
    let count = count(input)?;
    let tenancy = choice(input, "Tenancy", "default", &["default", "dedicated"])?;
    let matching = choice(
        input,
        "InstanceMatchCriteria",
        "open",
        &["open", "targeted"],
    )?;
    let end_type = choice(input, "EndDateType", "unlimited", &["limited", "unlimited"])?;
    let end = date(input, "EndDate")?;
    let start = date(input, "StartDate")?;
    if (end_type == "limited") != end.is_some() {
        return Err(invalid("EndDate is required only for limited reservations"));
    }
    let zone = availability_zone(ctx, input)?;
    let (token, request, request_tags) = creation_request(input, KIND)?;
    if let Some(token) = token {
        let previous: Option<(String, String)> = db.query_row("SELECT document,attributes FROM ec2_resources WHERE account=?1 AND region=?2 AND kind=?3 AND json_extract(attributes,'$.clientToken')=?4", params![ctx.account,ctx.region,KIND,token], |r| Ok((r.get(0)?,r.get(1)?))).optional()?;
        if let Some((document, attrs)) = previous {
            if serde_json::from_str::<Value>(&attrs)?["request"] != request {
                return Err(Error::new(
                    "IdempotentParameterMismatch",
                    "Client token was used with different reservation parameters",
                ));
            }
            return Ok(json!({"capacityReservation":serde_json::from_str::<Value>(&document)?}));
        }
    }
    let now = Utc::now();
    if end.is_some_and(|d| d <= now) {
        return Err(invalid("EndDate must be in the future"));
    }
    let duration = input["CommitmentDuration"]
        .as_str()
        .map(|s| {
            s.parse::<i64>()
                .ok()
                .filter(|n| (1..=200000000).contains(n))
                .ok_or_else(|| invalid("Invalid CommitmentDuration"))
        })
        .transpose()?;
    let commitment = if let Some(start) = start {
        if start < now + chrono::Duration::days(5) || start > now + chrono::Duration::days(120) {
            return Err(invalid("StartDate must be 5 to 120 days in the future"));
        }
        let duration = duration
            .ok_or_else(|| Error::new("MissingParameter", "CommitmentDuration is required"))?;
        if input["DeliveryPreference"] != "incremental" || matching != "targeted" {
            return Err(invalid(
                "Future reservations require incremental delivery and targeted matching",
            ));
        }
        let cpus = aws_mock::ec2_catalog::types::get(instance_type)
            .map(|t| t.cpus as u64)
            .ok_or_else(|| invalid("Unknown instance type for future capacity"))?;
        if count * cpus < 32 {
            return Err(invalid("Future reservations require at least 32 vCPUs"));
        }
        let until = start + chrono::Duration::seconds(duration);
        if end.is_some_and(|end| end < until) {
            return Err(invalid("EndDate precedes the capacity commitment"));
        }
        Some(
            json!({"commitmentDuration":duration,"commitmentEndDate":until.to_rfc3339(),"committedInstanceCount":count}),
        )
    } else {
        if duration.is_some() || input.get("DeliveryPreference").is_some() {
            return Err(Error::new(
                "InvalidParameterCombination",
                "CommitmentDuration and DeliveryPreference require StartDate",
            ));
        }
        None
    };
    let id = new_id("cr");
    let mut reservation = json!({"capacityReservationId":id,"capacityReservationArn":format!("arn:{}:ec2:{}:{}:capacity-reservation/{id}",ctx.partition(),ctx.region,ctx.account),"ownerId":ctx.account,"availabilityZone":zone,"availabilityZoneId":zone_id(&zone),"instanceType":instance_type,"instancePlatform":platform,"tenancy":tenancy,"totalInstanceCount":count,"availableInstanceCount":if start.is_none(){count}else{0},"state":if start.is_none(){"active"}else{"scheduled"},"startDate":start.unwrap_or(now).to_rfc3339(),"createDate":now.to_rfc3339(),"endDateType":end_type,"instanceMatchCriteria":matching,"ebsOptimized":input["EbsOptimized"].as_str().map(boolean).transpose()?.unwrap_or(false),"ephemeralStorage":input["EphemeralStorage"].as_str().map(boolean).transpose()?.unwrap_or(false),"tagSet":request_tags});
    if let Some(end) = end {
        reservation["endDate"] = json!(end.to_rfc3339());
    }
    if let Some(commitment) = commitment {
        reservation["commitmentInfo"] = commitment;
        reservation["deliveryPreference"] = json!("incremental");
    }
    for (field, key) in [
        ("OutpostArn", "outpostArn"),
        ("PlacementGroupArn", "placementGroupArn"),
    ] {
        if let Some(value) = input.get(field) {
            reservation[key] = value.clone();
        }
    }
    match_existing(db, ctx, &mut reservation, &mut list(db, ctx, "instance")?)?;
    save(db, ctx, KIND, &id, &reservation)?;
    db.execute("UPDATE ec2_resources SET attributes=?5 WHERE account=?1 AND region=?2 AND kind=?3 AND id=?4", params![ctx.account,ctx.region,KIND,id,json!({"clientToken":token,"request":request}).to_string()])?;
    Ok(json!({"capacityReservation":reservation}))
}

fn page_limit(input: &Value) -> Result<usize, Error> {
    input["MaxResults"]
        .as_str()
        .unwrap_or("1000")
        .parse::<usize>()
        .ok()
        .filter(|n| (1..=1000).contains(n))
        .ok_or_else(|| invalid("MaxResults must be between 1 and 1000"))
}

pub(super) async fn groups(app: &App, ctx: &Context, input: &Value) -> Result<Value, Error> {
    use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
    let id = required(input, "CapacityReservationId")?;
    let reservation = load(&*app.store.lock()?, ctx, KIND, id)?;
    let arn = required(&reservation, "capacityReservationArn")?;
    let mut request = json!({"ReservationArn":arn,"Limit":page_limit(input)?});
    if let Some(token) = input["NextToken"].as_str() {
        let bad = || {
            Error::new(
                "InvalidNextToken",
                "Invalid capacity group continuation token",
            )
        };
        let bytes = URL_SAFE_NO_PAD.decode(token).map_err(|_| bad())?;
        let (scope, after): (String, String) = serde_json::from_slice(&bytes).map_err(|_| bad())?;
        if scope != arn || after.is_empty() {
            return Err(bad());
        }
        request["After"] = json!(after);
    }
    #[cfg(feature = "resourcegroups")]
    let mut page =
        aws_mock::resourcegroups::reservation_groups(&*app.store.lock()?, ctx, &request)?;
    #[cfg(not(feature = "resourcegroups"))]
    let mut page = app
        .services
        .as_ref()
        .ok_or_else(|| {
            Error::new(
                "ServiceDisabled",
                "Resource Groups service discovery is required",
            )
        })?
        .json(ctx, "resource-groups", "Local.ReservationGroups", &request)
        .await?;
    if !page["Groups"].is_array() {
        return Err(Error::internal("Invalid reservation groups response"));
    }
    let mut result = json!({});
    result["capacityReservationGroupSet"] = page["Groups"].take();
    if let Some(after) = page["After"].as_str() {
        result["nextToken"] = json!(URL_SAFE_NO_PAD.encode(json!([arn, after]).to_string()));
    }
    Ok(result)
}

fn page(ctx: &Context, rows: Vec<Value>, input: &Value, action: &str) -> Result<Value, Error> {
    use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
    let fleet = action == "DescribeCapacityReservationFleets";
    let limit = if fleet && input.get("MaxResults").is_none() {
        100
    } else {
        page_limit(input)?
    };
    if fleet && limit > 100 {
        return Err(invalid("MaxResults must be between 1 and 100"));
    }
    let mut query = input.clone();
    query.as_object_mut().expect("request").remove("NextToken");
    query.as_object_mut().expect("request").remove("MaxResults");
    let scope = json!({"account":ctx.account,"region":ctx.region,"action":action,"query":query});
    let offset = if let Some(token) = input["NextToken"].as_str() {
        let bad = || Error::new("InvalidNextToken", "Invalid reservation continuation token");
        let bytes = URL_SAFE_NO_PAD.decode(token).map_err(|_| bad())?;
        let cursor: Value = serde_json::from_slice(&bytes).map_err(|_| bad())?;
        if cursor["scope"] != scope {
            return Err(bad());
        }
        let offset = cursor["offset"]
            .as_u64()
            .and_then(|n| usize::try_from(n).ok())
            .filter(|n| *n > 0)
            .ok_or_else(bad)?;
        if offset > rows.len() {
            return Err(bad());
        }
        offset
    } else {
        0
    };
    let end = (offset + limit).min(rows.len());
    let key = if fleet {
        "capacityReservationFleetSet"
    } else {
        "capacityReservationSet"
    };
    let mut result = json!({(key):rows[offset..end]});
    if end < rows.len() {
        result["nextToken"] =
            json!(URL_SAFE_NO_PAD.encode(json!({"scope":scope,"offset":end}).to_string()));
    }
    Ok(result)
}

#[cfg(test)]
mod tests;

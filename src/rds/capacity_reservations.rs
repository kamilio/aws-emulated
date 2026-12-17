//! Local reservation accounting over real RDS allocations, not AWS hardware availability.
use super::*;
const KIND: &str = "dbcr";

fn state_error(message: &str) -> Error {
    Error::new("InvalidDBCapacityReservationState", message)
}
fn date(input: &Value, key: &str) -> Result<Option<chrono::DateTime<chrono::Utc>>, Error> {
    input.get(key).map(backups::time).transpose()
}
fn capacity(input: &Value) -> Result<u64, Error> {
    required(input, "CapacityPerAvailabilityZone")?
        .parse::<u64>()
        .ok()
        .filter(|n| *n > 0 && *n <= i32::MAX as u64)
        .ok_or_else(|| invalid("CapacityPerAvailabilityZone must be a positive integer"))
}
fn lookup(db: &Connection, ctx: &Context, id: &str) -> Result<Value, Error> {
    list(db, ctx, KIND)?
        .into_iter()
        .find(|d| {
            d["DBCapacityReservationIdentifier"] == id || d["DBCapacityReservationName"] == id
        })
        .ok_or_else(|| {
            let mut e = Error::new(
                "DBCapacityReservationNotFound",
                "DB capacity reservation does not exist",
            );
            e.status = StatusCode::NOT_FOUND;
            e
        })
}
fn save_reservation(db: &Connection, ctx: &Context, doc: &Value) -> Result<(), Error> {
    save(
        db,
        ctx,
        KIND,
        required(doc, "DBCapacityReservationIdentifier")?,
        doc,
    )
}
fn detach(db: &Connection, ctx: &Context, id: &str) -> Result<(), Error> {
    db.execute("UPDATE rds_resources SET document=json_remove(document,'$.DBCapacityReservationIdentifier') WHERE account=?1 AND region=?2 AND kind='db' AND json_extract(document,'$.DBCapacityReservationIdentifier')=?3", params![ctx.account,ctx.region,id])?;
    Ok(())
}
pub(super) fn refresh(db: &Connection, ctx: &Context) -> Result<(), Error> {
    let now = chrono::Utc::now();
    for mut doc in list(db, ctx, KIND)? {
        if matches!(text(&doc, "State"), Some("active" | "scheduled")) {
            if date(&doc, "EndDate")?.is_some_and(|time| time <= now) {
                doc["State"] = json!("expired");
                detach(db, ctx, required(&doc, "DBCapacityReservationIdentifier")?)?;
                save_reservation(db, ctx, &doc)?;
            } else if doc["State"] == "scheduled"
                && date(&doc, "StartDate")?.is_some_and(|time| time <= now)
            {
                doc["State"] = json!("active");
                save_reservation(db, ctx, &doc)?;
            }
        }
    }
    Ok(())
}
fn view(db: &Connection, ctx: &Context, mut doc: Value) -> Result<Value, Error> {
    let id = required(&doc, "DBCapacityReservationIdentifier")?;
    let mut used = BTreeMap::<String, u64>::new();
    for instance in list(db, ctx, "db")? {
        if instance["DBCapacityReservationIdentifier"] == id {
            *used
                .entry(required(&instance, "AvailabilityZone")?.into())
                .or_default() += 1;
        }
    }
    let reserved = doc["ReservedCapacityPerAvailabilityZone"].as_u64().unwrap();
    let active = doc["State"] == "active";
    for az in doc["AvailableCapacityPerAvailabilityZoneList"]
        .as_array_mut()
        .unwrap()
    {
        let used = used
            .get(required(az, "AvailabilityZone")?)
            .copied()
            .unwrap_or(0);
        az["AvailableCapacity"] = json!(if active {
            reserved.saturating_sub(used)
        } else {
            0
        });
    }
    Ok(doc)
}
fn quota(
    db: &Connection,
    ctx: &Context,
    exclude: &str,
    capacity: u64,
    zones: usize,
) -> Result<(), Error> {
    let reservations = list(db, ctx, KIND)?;
    let mut units = capacity * zones as u64;
    for doc in &reservations {
        if doc["DBCapacityReservationIdentifier"] != exclude
            && matches!(text(doc, "State"), Some("active" | "scheduled"))
        {
            units += doc["ReservedCapacityPerAvailabilityZone"].as_u64().unwrap()
                * doc["AvailableCapacityPerAvailabilityZoneList"]
                    .as_array()
                    .unwrap()
                    .len() as u64;
        }
    }
    units += list(db, ctx, "db")?
        .iter()
        .filter(|d| d.get("DBCapacityReservationIdentifier").is_none())
        .count() as u64;
    if units > if ctx.region == "ap-south-1" { 20 } else { 40 } {
        return Err(Error::new(
            "InstanceQuotaExceeded",
            "Reservations and unreserved instances exceed the regional DB instance quota",
        ));
    }
    Ok(())
}
pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    refresh(db, ctx)?;
    if action == "DescribeDBCapacityReservations" {
        let mut docs = if let Some(id) = text(input, "DBCapacityReservationIdentifier") {
            vec![lookup(db, ctx, id)?]
        } else {
            list(db, ctx, KIND)?
        };
        for filter in members(input, "Filters")?.into_values() {
            let key = required(&filter, "Name")?;
            let values = members(&filter, "Values")?
                .into_values()
                .map(|v| Ok(required(&v, "Value")?.to_owned()))
                .collect::<Result<Vec<_>, Error>>()?;
            if values.is_empty() {
                return Err(invalid("Filter Values cannot be empty"));
            }
            let field = match key {
                "db-capacity-reservation-name" => "DBCapacityReservationName",
                "state" => {
                    if values.iter().any(|s| {
                        ![
                            "active",
                            "cancelled",
                            "pending",
                            "failed",
                            "assessing",
                            "scheduled",
                            "delayed",
                            "unsupported",
                        ]
                        .contains(&s.as_str())
                    }) {
                        return Err(invalid("Invalid state filter"));
                    }
                    "State"
                }
                "engine" => "Engine",
                "db-instance-class" => "DBInstanceClass",
                "availability-zone" => "AvailableCapacityPerAvailabilityZoneList",
                _ => return Err(invalid("Unsupported reservation filter")),
            };
            docs.retain(|doc| {
                if key == "availability-zone" {
                    doc[field]
                        .as_array()
                        .unwrap()
                        .iter()
                        .any(|az| values.iter().any(|v| az["AvailabilityZone"] == *v))
                } else {
                    values.iter().any(|v| doc[field] == *v)
                }
            });
        }
        let docs = docs
            .into_iter()
            .map(|d| view(db, ctx, d))
            .collect::<Result<Vec<_>, Error>>()?;
        return page(ctx, action, input, "DBCapacityReservations", docs);
    }
    if action == "CreateDBCapacityReservation" {
        let name = required(input, "DBCapacityReservationName")?;
        if name.len() > 63
            || !name.bytes().next().is_some_and(|b| b.is_ascii_lowercase())
            || !name
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
            || name.ends_with('-')
            || name.contains("--")
            || name.split('-').count() > 16
            || name.starts_with("dbcr-")
        {
            return Err(invalid("Invalid DBCapacityReservationName"));
        }
        if list(db, ctx, KIND)?
            .iter()
            .any(|d| d["DBCapacityReservationName"] == name)
        {
            return Err(Error::new(
                "DBCapacityReservationAlreadyExists",
                "Reservation name already exists",
            ));
        }
        let engine = required(input, "Engine")?;
        let class = required(input, "DBInstanceClass")?;
        if !matches!(engine, "postgres" | "mysql")
            || !instances::orderable::classes(engine).contains(&class)
        {
            return Err(Error::new(
                "DBCapacityReservationUnsupported",
                "Only native PostgreSQL/MySQL orderable instance classes are supported",
            ));
        }
        if input.get("LicenseModel").is_some() {
            return Err(invalid(
                "LicenseModel must not be specified for postgres or mysql",
            ));
        }
        let zones = members(input, "AvailabilityZones")?
            .into_values()
            .map(|v| Ok(required(&v, "Value")?.to_owned()))
            .collect::<Result<Vec<_>, Error>>()?;
        if zones.is_empty()
            || zones.len() != zones.iter().collect::<BTreeSet<_>>().len()
            || zones.iter().any(|z| {
                !['a', 'b', 'c']
                    .iter()
                    .any(|suffix| *z == format!("{}{suffix}", ctx.region))
            })
        {
            return Err(invalid(
                "Specify distinct supported Availability Zones in this region",
            ));
        }
        let count = capacity(input)?;
        quota(db, ctx, "", count, zones.len())?;
        let now = chrono::Utc::now();
        let start = date(input, "StartDate")?;
        let end = date(input, "EndDate")?;
        if end.is_some_and(|end| end <= now) {
            return Err(invalid("EndDate must be in the future"));
        }
        let mut commitment = None;
        if let Some(start) = start {
            let duration = required(input, "CommitmentDuration")?
                .parse::<i64>()
                .ok()
                .filter(|n| *n >= 1209600 && *n < 315576000)
                .ok_or_else(|| invalid("Invalid CommitmentDuration"))?;
            if start < now + chrono::Duration::days(5) || start > now + chrono::Duration::days(120)
            {
                return Err(invalid("StartDate must be 5 to 120 days in the future"));
            }
            // The local orderable t3/t4g classes have two vCPUs; older m/r classes are ineligible.
            if !class.starts_with("db.t") {
                return Err(Error::new(
                    "DBCapacityReservationUnsupported",
                    "Future reservations require an eligible orderable class",
                ));
            }
            if count < 16 {
                return Err(invalid(
                    "Future reservations require at least 32 vCPUs per Availability Zone",
                ));
            }
            let until = start + chrono::Duration::seconds(duration);
            if end.is_some_and(|end| end < until) {
                return Err(invalid("EndDate precedes the capacity commitment"));
            }
            commitment = Some(
                json!({"CommittedCapacityPerAvailabilityZone":count,"CommitmentEndDate":until.to_rfc3339()}),
            );
        } else if input.get("CommitmentDuration").is_some() {
            return Err(invalid("StartDate is required with CommitmentDuration"));
        }
        let id = format!("dbcr-{}", uuid::Uuid::new_v4().simple());
        let mut doc = json!({"DBCapacityReservationName":name,"DBCapacityReservationIdentifier":id,"DBCapacityReservationArn":arn(ctx,KIND,&id),"DBInstanceClass":class,"Engine":engine,"ReservedCapacityPerAvailabilityZone":count,"AvailableCapacityPerAvailabilityZoneList":zones.iter().map(|z|json!({"AvailabilityZone":z,"AvailableCapacity":if start.is_some(){0}else{count}})).collect::<Vec<_>>(),"CreateDate":now.to_rfc3339(),"StartDate":start.unwrap_or(now).to_rfc3339(),"State":if start.is_some(){"scheduled"}else{"active"},"TagList":tags(input)?.into_iter().map(|(k,v)|json!({"Key":k,"Value":v})).collect::<Vec<_>>()});
        if let Some(end) = end {
            doc["EndDate"] = json!(end.to_rfc3339());
        }
        if let Some(c) = commitment {
            doc["CommitmentInfo"] = c;
        }
        save_reservation(db, ctx, &doc)?;
        return Ok(json!({"DBCapacityReservation":doc}));
    }
    let mut doc = view(
        db,
        ctx,
        lookup(db, ctx, required(input, "DBCapacityReservationIdentifier")?)?,
    )?;
    if doc["State"] != "active" {
        return Err(state_error("Reservation must be active"));
    }
    let committed = date(&doc["CommitmentInfo"], "CommitmentEndDate")?
        .filter(|time| *time > chrono::Utc::now());
    match action {
        "CancelDBCapacityReservation" => {
            if committed.is_some() {
                return Err(state_error("Cannot cancel during a capacity commitment"));
            }
            doc["State"] = json!("cancelled");
            detach(db, ctx, required(&doc, "DBCapacityReservationIdentifier")?)?;
        }
        "ModifyDBCapacityReservation" => {
            if !["CapacityPerAvailabilityZone", "EndDateType", "EndDate"]
                .iter()
                .any(|k| input.get(k).is_some())
            {
                return Err(invalid("Specify a capacity or end date change"));
            }
            if input.get("CapacityPerAvailabilityZone").is_some() {
                let count = capacity(input)?;
                let reserved = doc["ReservedCapacityPerAvailabilityZone"].as_u64().unwrap();
                if doc["AvailableCapacityPerAvailabilityZoneList"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|az| reserved - az["AvailableCapacity"].as_u64().unwrap() > count)
                    || committed.is_some()
                        && doc["CommitmentInfo"]["CommittedCapacityPerAvailabilityZone"]
                            .as_u64()
                            .unwrap()
                            > count
                {
                    return Err(invalid(
                        "Capacity cannot fall below used or committed capacity",
                    ));
                }
                if count > reserved {
                    quota(
                        db,
                        ctx,
                        required(&doc, "DBCapacityReservationIdentifier")?,
                        count,
                        doc["AvailableCapacityPerAvailabilityZoneList"]
                            .as_array()
                            .unwrap()
                            .len(),
                    )?;
                }
                doc["ReservedCapacityPerAvailabilityZone"] = json!(count);
            }
            match (text(input, "EndDateType"), date(input, "EndDate")?) {
                (None, None) => {}
                (Some("unlimited"), None) => {
                    doc.as_object_mut().unwrap().remove("EndDate");
                }
                (Some("limited"), Some(end))
                    if end > chrono::Utc::now() && committed.is_none_or(|c| end >= c) =>
                {
                    doc["EndDate"] = json!(end.to_rfc3339());
                }
                _ => return Err(invalid("Invalid EndDateType and EndDate combination")),
            }
        }
        _ => return Err(Error::unsupported(action)),
    }
    save_reservation(db, ctx, &doc)?;
    Ok(json!({"DBCapacityReservation":view(db,ctx,doc)?}))
}

pub(super) fn attach(
    db: &Connection,
    ctx: &Context,
    input: &Value,
    instance: &mut Value,
) -> Result<(), Error> {
    let Some(id) = text(input, "DBCapacityReservationIdentifier") else {
        return Ok(());
    };
    refresh(db, ctx)?;
    let doc = view(db, ctx, lookup(db, ctx, id)?)?;
    if doc["State"] != "active" {
        return Err(state_error("Reservation must be active and unexpired"));
    }
    if instance["MultiAZ"] == true {
        return Err(Error::unsupported(
            "Reserved capacity for Multi-AZ instances",
        ));
    }
    if doc["Engine"] != instance["Engine"] || doc["DBInstanceClass"] != instance["DBInstanceClass"]
    {
        return Err(invalid("Reservation engine and instance class must match"));
    }
    let zones = doc["AvailableCapacityPerAvailabilityZoneList"]
        .as_array()
        .unwrap();
    let zone = zones
        .iter()
        .find(|az| {
            az["AvailableCapacity"].as_u64().unwrap() > 0
                && text(input, "AvailabilityZone").is_none_or(|z| az["AvailabilityZone"] == z)
                && instance.get("DBSubnetGroup").is_none_or(|g| {
                    g["Subnets"].as_array().is_some_and(|subnets| {
                        subnets
                            .iter()
                            .any(|s| s["SubnetAvailabilityZone"]["Name"] == az["AvailabilityZone"])
                    })
                })
        })
        .ok_or_else(|| {
            Error::new(
                "InsufficientDBInstanceCapacity",
                "No reserved capacity in a usable Availability Zone",
            )
        })?;
    instance["AvailabilityZone"] = zone["AvailabilityZone"].clone();
    instance["DBCapacityReservationIdentifier"] = doc["DBCapacityReservationIdentifier"].clone();
    Ok(())
}

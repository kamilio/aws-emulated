//! Reservations are provisioned immediately across the current load balancer zones.
use super::*;

pub(super) fn validate(lb: &Value, units: i64) -> Result<(), Error> {
    let count = lb["AvailabilityZones"].as_array().map_or(0, Vec::len);
    let minimum = if lb["Type"] == "network" {
        2750 * count as i64
    } else {
        100
    };
    if units != 0 && units < minimum {
        return Err(Error::new(
            "InvalidConfigurationRequest",
            format!("Reserve at least {minimum} capacity units for these zones"),
        ));
    }
    Ok(())
}

pub(super) fn reservation(
    db: &Connection,
    ctx: &Context,
    input: &Value,
    modify: bool,
) -> Result<Value, Error> {
    let arn = required(input, "LoadBalancerArn")?;
    let (lb, mut private) = load(db, ctx, "loadbalancer", arn)?;
    let now = chrono::Utc::now();
    let day = now.timestamp().div_euclid(86400);
    let old = &private["capacity"];
    let mut units = old["units"].as_i64().unwrap_or(0);
    let mut remaining = if old["day"] == day {
        old["remaining"].as_i64().unwrap_or(2)
    } else {
        2
    };
    if modify {
        let reset = boolean(input, "ResetCapacityReservation", false)?;
        let requested = input.get("MinimumLoadBalancerCapacity");
        if reset == requested.is_some() {
            return Err(Error::new(
                "InvalidConfigurationRequest",
                "Specify either MinimumLoadBalancerCapacity or ResetCapacityReservation",
            ));
        }
        let next = match requested {
            Some(value) => integer(value, "CapacityUnits", 0, 1, i32::MAX as i64)?,
            None => 0,
        };
        validate(&lb, next)?;
        if next > 0 && lb["Type"] == "network" {
            if !matches!(
                ctx.region.as_str(),
                "us-east-1"
                    | "us-east-2"
                    | "us-west-2"
                    | "ap-east-1"
                    | "ap-southeast-1"
                    | "ap-southeast-2"
                    | "ap-northeast-1"
                    | "eu-central-1"
                    | "eu-west-1"
                    | "eu-north-1"
            ) {
                return Err(Error::new(
                    "OperationNotPermitted",
                    "Network capacity reservation is not available in this Region",
                ));
            }
            if resources(db, ctx, "listener")?
                .iter()
                .any(|(l, _)| l["LoadBalancerArn"] == arn && l["Protocol"] == "TLS")
            {
                return Err(Error::new(
                    "InvalidConfigurationRequest",
                    "Network capacity reservations cannot be combined with TLS listeners",
                ));
            }
        }
        if next < units && !reset {
            if remaining == 0 {
                return Err(Error::new(
                    "CapacityDecreaseRequestLimitExceeded",
                    "Two reservation decreases are allowed per day",
                ));
            }
            remaining -= 1;
        }
        if next != units {
            units = next;
            private["capacity"] =
                json!({"units":units,"modified":now.to_rfc3339(),"remaining":remaining,"day":day});
            save(db, ctx, "loadbalancer", &lb, &private)?;
        }
    }
    let mut result = json!({"DecreaseRequestsRemaining":remaining,"CapacityReservationState":[]});
    if let Some(date) = private["capacity"].get("modified") {
        result["LastModifiedTime"] = date.clone();
    }
    if units > 0 {
        result["MinimumLoadBalancerCapacity"] = json!({"CapacityUnits":units});
        let zones = list(&lb, "AvailabilityZones");
        let per_zone = units as f64 / zones.len() as f64;
        result["CapacityReservationState"] = Value::Array(
            zones
                .iter()
                .map(|zone| {
                    json!({
                        "AvailabilityZone":zone["ZoneName"],"EffectiveCapacityUnits":per_zone,
                        "State":{"Code":"provisioned"}
                    })
                })
                .collect(),
        );
    }
    Ok(result)
}

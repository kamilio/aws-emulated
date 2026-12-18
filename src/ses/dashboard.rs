//! Synthetic subscription state; no external deliverability data is collected.
use super::*;
use chrono::Datelike;

fn disabled() -> Value {
    json!({"DashboardEnabled":false,"AccountStatus":"DISABLED","ActiveSubscribedDomains":[],"PendingExpirationSubscribedDomains":[],"_DomainExpiryDates":{}})
}
fn month_end() -> f64 {
    let today = chrono::Utc::now().date_naive();
    let next = if today.month() == 12 {
        chrono::NaiveDate::from_ymd_opt(today.year() + 1, 1, 1)
    } else {
        chrono::NaiveDate::from_ymd_opt(today.year(), today.month() + 1, 1)
    }
    .unwrap();
    next.and_hms_opt(0, 0, 0).unwrap().and_utc().timestamp() as f64
}
fn bad(message: &str) -> Error {
    Error::new("BadRequestException", message)
}

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let mut state = match load(db, ctx, "deliverability-dashboard", "account") {
        Ok(value) => value,
        Err(error) if error.code == "NotFoundException" => disabled(),
        Err(error) => return Err(error),
    };
    let timestamp = now();
    if state["SubscriptionExpiryDate"]
        .as_f64()
        .is_some_and(|expiry| expiry <= timestamp)
    {
        state = disabled();
    }
    let expiries = state["_DomainExpiryDates"].clone();
    state["PendingExpirationSubscribedDomains"]
        .as_array_mut()
        .unwrap()
        .retain(|row| {
            !expiries[row["Domain"].as_str().unwrap()]
                .as_f64()
                .is_some_and(|expiry| expiry <= timestamp)
        });
    if action == "PutDeliverabilityDashboardOption" {
        let enabled = input["DashboardEnabled"]
            .as_bool()
            .ok_or_else(|| bad("DashboardEnabled must be a boolean"))?;
        let mut requested = None;
        if let Some(domains) = input.get("SubscribedDomains") {
            let domains = domains
                .as_array()
                .ok_or_else(|| bad("SubscribedDomains must be an array"))?;
            if !enabled && !domains.is_empty() {
                return Err(bad("SubscribedDomains requires DashboardEnabled"));
            }
            let mut rows = Vec::new();
            for row in domains {
                let domain = row["Domain"]
                    .as_str()
                    .filter(|v| super::domain(v))
                    .ok_or_else(|| bad("Domain must be a verified domain"))?;
                if rows.iter().any(|r: &Value| r["Domain"] == domain) {
                    return Err(Error::new(
                        "AlreadyExistsException",
                        "Domain is listed more than once",
                    ));
                }
                let identity = load(db, ctx, "identity", domain)?;
                if identity["IdentityType"] != "DOMAIN"
                    || identity["VerifiedForSendingStatus"] != true
                {
                    return Err(bad("Domain must be verified for sending"));
                }
                if row
                    .get("SubscriptionStartDate")
                    .is_some_and(|v| v.as_f64().is_none())
                {
                    return Err(bad("SubscriptionStartDate must be a timestamp"));
                }
                if let Some(options) = row.get("InboxPlacementTrackingOption") {
                    if !options.is_object()
                        || options.get("Global").is_some_and(|v| !v.is_boolean())
                        || options.get("TrackedIsps").is_some_and(|v| {
                            v.as_array().is_none_or(|a| {
                                a.iter().any(|s| s.as_str().is_none_or(|s| s.is_empty()))
                            })
                        })
                    {
                        return Err(bad("Invalid InboxPlacementTrackingOption"));
                    }
                }
                let previous = state["ActiveSubscribedDomains"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .chain(
                        state["PendingExpirationSubscribedDomains"]
                            .as_array()
                            .unwrap(),
                    )
                    .find(|r| r["Domain"] == domain);
                let mut value = json!({"Domain":domain,"SubscriptionStartDate":previous.map(|v| v["SubscriptionStartDate"].clone()).unwrap_or(json!(timestamp))});
                if let Some(options) = row
                    .get("InboxPlacementTrackingOption")
                    .or_else(|| previous.and_then(|v| v.get("InboxPlacementTrackingOption")))
                {
                    value["InboxPlacementTrackingOption"] = options.clone();
                }
                rows.push(value);
            }
            requested = Some(rows);
        }
        if enabled {
            let was_pending = state["AccountStatus"] == "PENDING_EXPIRATION";
            state["DashboardEnabled"] = json!(true);
            state["AccountStatus"] = json!("ACTIVE");
            state
                .as_object_mut()
                .unwrap()
                .remove("SubscriptionExpiryDate");
            if requested.is_none() && was_pending {
                requested = Some(
                    state["PendingExpirationSubscribedDomains"]
                        .as_array()
                        .unwrap()
                        .clone(),
                );
            }
            if let Some(rows) = requested {
                let mut pending = state["PendingExpirationSubscribedDomains"]
                    .as_array()
                    .unwrap()
                    .clone();
                for old in state["ActiveSubscribedDomains"].as_array().unwrap() {
                    if !rows.iter().any(|r| r["Domain"] == old["Domain"]) {
                        pending.push(old.clone());
                    }
                }
                pending.retain(|old| !rows.iter().any(|r| r["Domain"] == old["Domain"]));
                for old in &pending {
                    let domain = old["Domain"].as_str().unwrap();
                    if state["_DomainExpiryDates"][domain].is_null() {
                        state["_DomainExpiryDates"][domain] = json!(month_end());
                    }
                }
                for row in &rows {
                    state["_DomainExpiryDates"]
                        .as_object_mut()
                        .unwrap()
                        .remove(row["Domain"].as_str().unwrap());
                }
                state["ActiveSubscribedDomains"] = json!(rows);
                state["PendingExpirationSubscribedDomains"] = json!(pending);
            }
        } else if state["DashboardEnabled"] == true {
            let expiry = state["SubscriptionExpiryDate"]
                .as_f64()
                .unwrap_or_else(month_end);
            state["AccountStatus"] = json!("PENDING_EXPIRATION");
            state["SubscriptionExpiryDate"] = json!(expiry);
            let active = state["ActiveSubscribedDomains"].as_array().unwrap().clone();
            state["PendingExpirationSubscribedDomains"]
                .as_array_mut()
                .unwrap()
                .extend(active);
            state["ActiveSubscribedDomains"] = json!([]);
            for row in state["PendingExpirationSubscribedDomains"]
                .as_array()
                .unwrap()
                .clone()
            {
                state["_DomainExpiryDates"][row["Domain"].as_str().unwrap()] = json!(expiry);
            }
        }
        state["_DomainExpiryDates"]
            .as_object_mut()
            .unwrap()
            .retain(|_, expiry| expiry.as_f64().is_some_and(|end| end > timestamp));
        save(db, ctx, "deliverability-dashboard", "account", &state)?;
        Ok(json!({}))
    } else {
        state.as_object_mut().unwrap().remove("_DomainExpiryDates");
        Ok(state)
    }
}

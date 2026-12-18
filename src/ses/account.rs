//! Local account preferences exposed by SESv2.
use super::*;

pub(super) fn vdm(value: &Value, account: bool) -> Result<(), Error> {
    if !value.is_object() {
        return Err(invalid("VDM attributes must be an object"));
    }
    if account {
        feature(&value["VdmEnabled"])?;
    }
    let sections = if account {
        [
            ("DashboardAttributes", "EngagementMetrics"),
            ("GuardianAttributes", "OptimizedSharedDelivery"),
        ]
    } else {
        [
            ("DashboardOptions", "EngagementMetrics"),
            ("GuardianOptions", "OptimizedSharedDelivery"),
        ]
    };
    for (section, field) in sections {
        if let Some(options) = value.get(section) {
            if !options.is_object() {
                return Err(invalid(format!("{section} must be an object")));
            }
            if let Some(status) = options.get(field) {
                feature(status)?;
            }
        }
    }
    Ok(())
}

fn feature(value: &Value) -> Result<(), Error> {
    if !value
        .as_str()
        .is_some_and(|v| ["ENABLED", "DISABLED"].contains(&v))
    {
        return Err(invalid("Feature status must be ENABLED or DISABLED"));
    }
    Ok(())
}

pub(super) fn settings(db: &Connection, ctx: &Context) -> Result<Value, Error> {
    let mut settings = match load(db, ctx, "account", "settings") {
        Ok(v) => v,
        Err(e) if e.code == "NotFoundException" => json!({}),
        Err(e) => return Err(e),
    };
    for key in [
        "SendingEnabled",
        "DedicatedIpAutoWarmupEnabled",
        "ProductionAccessEnabled",
    ] {
        settings
            .as_object_mut()
            .unwrap()
            .entry(key)
            .or_insert(json!(true));
    }
    Ok(settings)
}

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let mut account = settings(db, ctx)?;
    match action {
        "UpdateAccountSendingEnabled" | "PutAccountSendingAttributes" => {
            let key = if action.starts_with("Update") {
                "Enabled"
            } else {
                "SendingEnabled"
            };
            account["SendingEnabled"] = json!(
                input[key]
                    .as_bool()
                    .ok_or_else(|| invalid("Expected boolean"))?
            );
        }
        "PutAccountDetails" => {
            if !["MARKETING", "TRANSACTIONAL"].contains(&required(input, "MailType")?) {
                return Err(invalid("Invalid MailType"));
            }
            if required(input, "WebsiteURL")?.chars().count() > 1000 {
                return Err(invalid("WebsiteURL must contain 1 to 1000 characters"));
            }
            if let Some(v) = input.get("ContactLanguage") {
                if !v.as_str().is_some_and(|v| ["EN", "JA"].contains(&v)) {
                    return Err(invalid("ContactLanguage must be EN or JA"));
                }
            }
            if let Some(v) = input.get("UseCaseDescription") {
                if !v.as_str().is_some_and(|v| v.chars().count() <= 5000) {
                    return Err(invalid(
                        "UseCaseDescription must contain at most 5000 characters",
                    ));
                }
            }
            if let Some(v) = input.get("AdditionalContactEmailAddresses") {
                let addresses = v
                    .as_array()
                    .filter(|v| (1..=4).contains(&v.len()))
                    .ok_or_else(|| invalid("Expected 1 to 4 additional contact email addresses"))?;
                for address in addresses {
                    let address = address
                        .as_str()
                        .filter(|v| (6..=254).contains(&v.len()))
                        .ok_or_else(|| invalid("Invalid additional contact email address"))?;
                    if mailbox(address)? != address {
                        return Err(invalid(
                            "Additional contact must be an email address without a display name",
                        ));
                    }
                }
            }
            if let Some(v) = input.get("ProductionAccessEnabled") {
                if !v.is_boolean() {
                    return Err(invalid("ProductionAccessEnabled must be a boolean"));
                }
                account["ProductionAccessEnabled"] = v.clone();
            }
            if account.get("Details").is_none() {
                account["Details"] = json!({});
            }
            for field in [
                "MailType",
                "WebsiteURL",
                "ContactLanguage",
                "UseCaseDescription",
                "AdditionalContactEmailAddresses",
            ] {
                if let Some(v) = input.get(field) {
                    account["Details"][field] = v.clone();
                }
            }
        }
        "PutAccountPricingAttributes" => {
            let plan = required(input, "Plan")?;
            if !["NONE", "ESSENTIALS", "PRO", "ENTERPRISE"].contains(&plan) {
                return Err(invalid("Invalid pricing Plan"));
            }
            account["PricingAttributes"] = json!({"CurrentPlan": plan});
        }
        "PutAccountVdmAttributes" => {
            vdm(&input["VdmAttributes"], true)?;
            account["VdmAttributes"] = input["VdmAttributes"].clone();
        }
        "PutAccountDedicatedIpWarmupAttributes" => {
            if let Some(v) = input.get("AutoWarmupEnabled") {
                if !v.is_boolean() {
                    return Err(invalid("AutoWarmupEnabled must be a boolean"));
                }
                account["DedicatedIpAutoWarmupEnabled"] = v.clone();
            }
        }
        _ => return Err(Error::unsupported(action)),
    }
    save(db, ctx, "account", "settings", &account)?;
    Ok(json!({}))
}

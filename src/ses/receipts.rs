use super::*;

fn receipt_name(value: &str, rule: bool) -> Result<(), Error> {
    if value.is_empty()
        || value.len() > 64
        || !value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_-".contains(&b) || (rule && b == b'.'))
        || !value.as_bytes()[0].is_ascii_alphanumeric()
        || !value.as_bytes()[value.len() - 1].is_ascii_alphanumeric()
    {
        return Err(invalid("Invalid receipt rule or rule set name"));
    }
    Ok(())
}

fn rule_set(db: &Connection, ctx: &Context, n: &str) -> Result<Value, Error> {
    load(db, ctx, "receipt-rule-set", n).map_err(|e| {
        if e.code == "NotFoundException" {
            Error::new("RuleSetDoesNotExist", "Receipt rule set does not exist")
        } else {
            e
        }
    })
}

fn active(db: &Connection, ctx: &Context) -> Result<Option<String>, Error> {
    match load(db, ctx, "receipt-settings", "active") {
        Ok(v) => Ok(v["RuleSetName"].as_str().map(str::to_owned)),
        Err(e) if e.code == "NotFoundException" => Ok(None),
        Err(e) => Err(e),
    }
}

fn position(rules: &[Value], n: &str) -> Result<usize, Error> {
    rules
        .iter()
        .position(|r| r["Name"] == n)
        .ok_or_else(|| Error::new("RuleDoesNotExist", "Receipt rule does not exist"))
}

fn after(rules: &[Value], input: &Value) -> Result<usize, Error> {
    match input.get("After").filter(|v| !v.is_null()) {
        Some(v) => Ok(position(rules, v.as_str().ok_or_else(|| invalid("Invalid After"))?)? + 1),
        None => Ok(0),
    }
}

fn rule(input: &Value) -> Result<Value, Error> {
    let mut rule = input
        .get("Rule")
        .filter(|v| v.is_object())
        .cloned()
        .ok_or_else(|| invalid("Rule is required"))?;
    receipt_name(required(&rule, "Name")?, true)?;
    for key in ["Enabled", "ScanEnabled"] {
        if let Some(v) = rule.get(key) {
            if !v.is_boolean() {
                return Err(invalid(format!("Invalid {key}")));
            }
        } else {
            rule[key] = json!(false);
        }
    }
    if let Some(v) = rule.get("TlsPolicy") {
        if !matches!(v.as_str(), Some("Require" | "Optional")) {
            return Err(invalid("Invalid TlsPolicy"));
        }
    } else {
        rule["TlsPolicy"] = json!("Optional");
    }
    if rule.get("Recipients").is_none() {
        rule["Recipients"] = json!([]);
    }
    let recipients = strings(&rule, "Recipients")?;
    if recipients.len() > 100 {
        return Err(Error::new("LimitExceeded", "Too many recipients"));
    }
    for recipient in recipients {
        if let Some(host) = recipient.strip_prefix('.') {
            if !domain(host) {
                return Err(invalid("Invalid recipient domain"));
            }
        } else {
            identity_name(recipient)?;
        }
    }
    if rule.get("Actions").is_none() {
        rule["Actions"] = json!([]);
    }
    let actions = rule["Actions"]
        .as_array()
        .ok_or_else(|| invalid("Invalid Actions"))?;
    if actions.len() > 10 {
        return Err(Error::new("LimitExceeded", "Too many actions"));
    }
    for action in actions {
        let fields = action
            .as_object()
            .filter(|v| v.len() == 1)
            .ok_or_else(|| invalid("Each receipt action must specify one action"))?;
        let (kind, value) = fields.iter().next().unwrap();
        let required_fields: &[&str] = match kind.as_str() {
            "S3Action" => &["BucketName"],
            "BounceAction" => &["SmtpReplyCode", "Message", "Sender"],
            "WorkmailAction" => &["OrganizationArn"],
            "LambdaAction" => &["FunctionArn"],
            "StopAction" => &["Scope"],
            "AddHeaderAction" => &["HeaderName", "HeaderValue"],
            "SNSAction" => &["TopicArn"],
            "ConnectAction" => &["InstanceARN", "IAMRoleARN"],
            _ => return Err(invalid("Unknown receipt action")),
        };
        let fields = value
            .as_object()
            .ok_or_else(|| invalid("Invalid receipt action"))?;
        if fields.values().any(|v| !v.is_string()) {
            return Err(invalid("Invalid receipt action field"));
        }
        for key in required_fields {
            required(value, key)?;
        }
        for (key, choices) in [
            ("Scope", &["RuleSet"][..]),
            ("InvocationType", &["Event", "RequestResponse"][..]),
            ("Encoding", &["UTF-8", "Base64"][..]),
        ] {
            if value
                .get(key)
                .is_some_and(|v| !choices.contains(&v.as_str().unwrap_or_default()))
            {
                return Err(invalid(format!("Invalid {key}")));
            }
        }
    }
    Ok(rule)
}

fn check_quota(db: &Connection, ctx: &Context, kind: &str, limit: i64) -> Result<(), Error> {
    let count: i64 = db.query_row(
        "SELECT count(*) FROM ses_resources WHERE account=?1 AND region=?2 AND kind=?3",
        params![ctx.account, ctx.region, kind],
        |row| row.get(0),
    )?;
    if count >= limit {
        return Err(Error::new(
            "LimitExceeded",
            "SES receipt configuration limit reached",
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
    match action {
        "CreateReceiptFilter" => {
            let filter = &input["Filter"];
            let id = required(filter, "Name")?;
            receipt_name(id, false)?;
            let ip = &filter["IpFilter"];
            if !matches!(required(ip, "Policy")?, "Block" | "Allow") {
                return Err(invalid("Invalid receipt filter policy"));
            }
            let cidr = required(ip, "Cidr")?;
            let (address, prefix) = cidr.split_once('/').unwrap_or((cidr, "32"));
            if address.parse::<std::net::Ipv4Addr>().is_err()
                || !prefix.parse::<u8>().is_ok_and(|bits| bits <= 32)
            {
                return Err(invalid("Expected an IPv4 address or CIDR range"));
            }
            check_quota(db, ctx, "receipt-filter", 100)?;
            create(db, ctx, "receipt-filter", id, filter)?;
            return Ok(json!({}));
        }
        "DeleteReceiptFilter" => {
            let id = required(input, "FilterName")?;
            receipt_name(id, false)?;
            delete(db, ctx, "receipt-filter", id)?;
            return Ok(json!({}));
        }
        "ListReceiptFilters" => {
            let rows = list(db, ctx, "receipt-filter", &json!({}))?;
            let filters: Vec<_> = rows["Items"]
                .as_array()
                .unwrap()
                .iter()
                .map(|row| &row["Document"])
                .collect();
            return Ok(json!({"Filters":filters}));
        }
        "ListReceiptRuleSets" => {
            let mut page = list(db, ctx, "receipt-rule-set", input)?;
            let items = page.as_object_mut().unwrap().remove("Items").unwrap();
            page["RuleSets"] = json!(
                items
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|r| r["Document"]["Metadata"].clone())
                    .collect::<Vec<_>>()
            );
            return Ok(page);
        }
        "DescribeActiveReceiptRuleSet" => {
            return match active(db, ctx)? {
                Some(n) => rule_set(db, ctx, &n),
                None => Ok(json!({})),
            };
        }
        "SetActiveReceiptRuleSet" if input.get("RuleSetName").is_none_or(Value::is_null) => {
            delete(db, ctx, "receipt-settings", "active")?;
            return Ok(json!({}));
        }
        _ => {}
    }
    let n = required(input, "RuleSetName")?;
    receipt_name(n, false)?;
    match action {
        "CreateReceiptRuleSet" | "CloneReceiptRuleSet" => {
            check_quota(db, ctx, "receipt-rule-set", 40)?;
            let rules = if action == "CloneReceiptRuleSet" {
                rule_set(db, ctx, required(input, "OriginalRuleSetName")?)?["Rules"].clone()
            } else {
                json!([])
            };
            create(
                db,
                ctx,
                "receipt-rule-set",
                n,
                &json!({"Metadata":{"Name":n,"CreatedTimestamp":chrono::Utc::now().to_rfc3339()},"Rules":rules}),
            )?;
            return Ok(json!({}));
        }
        "DeleteReceiptRuleSet" => {
            if active(db, ctx)?.as_deref() == Some(n) {
                return Err(Error::new(
                    "CannotDelete",
                    "Cannot delete the active receipt rule set",
                ));
            }
            delete(db, ctx, "receipt-rule-set", n)?;
            return Ok(json!({}));
        }
        _ => {}
    }
    let mut set = rule_set(db, ctx, n)?;
    match action {
        "DescribeReceiptRuleSet" => return Ok(set),
        "SetActiveReceiptRuleSet" => {
            save(
                db,
                ctx,
                "receipt-settings",
                "active",
                &json!({"RuleSetName":n}),
            )?;
            return Ok(json!({}));
        }
        _ => {}
    }
    let rules = set["Rules"].as_array_mut().unwrap();
    match action {
        "CreateReceiptRule" => {
            let value = rule(input)?;
            if rules.iter().any(|r| r["Name"] == value["Name"]) {
                return Err(Error::new(
                    "AlreadyExistsException",
                    "Receipt rule already exists",
                ));
            }
            if rules.len() >= 200 {
                return Err(Error::new("LimitExceeded", "Too many receipt rules"));
            }
            rules.insert(after(rules, input)?, value);
        }
        "UpdateReceiptRule" => {
            let value = rule(input)?;
            let index = position(rules, required(&value, "Name")?)?;
            rules[index] = value;
        }
        "DescribeReceiptRule" => {
            return Ok(json!({"Rule":rules[position(rules, required(input, "RuleName")?)?]}));
        }
        "DeleteReceiptRule" => {
            let name = required(input, "RuleName")?;
            rules.retain(|r| r["Name"] != name);
        }
        "SetReceiptRulePosition" => {
            let index = position(rules, required(input, "RuleName")?)?;
            if input["After"] == input["RuleName"] {
                return Err(invalid("A rule cannot follow itself"));
            }
            let value = rules.remove(index);
            rules.insert(after(rules, input)?, value);
        }
        "ReorderReceiptRuleSet" => {
            let names = strings(input, "RuleNames")?;
            let mut by_name: std::collections::HashMap<_, _> = rules
                .drain(..)
                .map(|rule| (rule["Name"].as_str().unwrap().to_owned(), rule))
                .collect();
            let mut ordered = Vec::with_capacity(names.len());
            for name in names {
                let rule = by_name
                    .get_mut(name)
                    .ok_or_else(|| Error::new("RuleDoesNotExist", "Receipt rule does not exist"))?;
                if rule.is_null() {
                    return Err(invalid("Duplicate receipt rule name"));
                }
                ordered.push(rule.take());
            }
            if ordered.len() != by_name.len() {
                return Err(invalid("RuleNames must contain every receipt rule"));
            }
            *rules = ordered;
        }
        _ => return Err(Error::unsupported(action)),
    }
    save(db, ctx, "receipt-rule-set", n, &set)?;
    Ok(json!({}))
}

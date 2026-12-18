//! Account-wide policy configuration and Floci-compatible selection quotas.
use super::*;
use regex::Regex;

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    handle_bound(db, ctx, action, input, None)
}

pub(super) fn handle_bound(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
    prepared: Option<&subscriptions::accounts::Prepared>,
) -> Result<Value, Error> {
    let name = text(input, "policyName")?;
    if action != "DescribeAccountPolicies"
        && name.is_none_or(|v| blank(v) || v.starts_with("aws/") || v.encode_utf16().count() > 256)
    {
        return Err(invalid("policyName is invalid."));
    }
    let kind = text(input, "policyType")?.unwrap_or("");
    if !matches!(
        kind,
        "DATA_PROTECTION_POLICY"
            | "SUBSCRIPTION_FILTER_POLICY"
            | "FIELD_INDEX_POLICY"
            | "TRANSFORMER_POLICY"
            | "METRIC_EXTRACTION_POLICY"
    ) {
        return Err(invalid(if action == "DescribeAccountPolicies" {
            "policyType is required and must be valid."
        } else {
            "policyType is invalid."
        }));
    }
    if action == "DescribeAccountPolicies" {
        // The per-type quotas fit in one response. Never accept an unissued token.
        if text(input, "nextToken")?.is_some() {
            return Err(invalid(
                "nextToken was not issued by DescribeAccountPolicies.",
            ));
        }
        if let Some(accounts) = input.get("accountIdentifiers").filter(|v| !v.is_null()) {
            let accounts = accounts
                .as_array()
                .ok_or_else(|| invalid("accountIdentifiers must be an array."))?;
            if accounts.len() > 1 {
                return Err(invalid(
                    "accountIdentifiers can specify only one account ID.",
                ));
            }
            for account in accounts {
                let account = account
                    .as_str()
                    .filter(|v| v.len() == 12 && v.bytes().all(|b| b.is_ascii_digit()))
                    .ok_or_else(|| invalid("accountIdentifiers must contain an AWS account ID."))?;
                if account != ctx.account {
                    return Err(Error::unsupported("Linked-account policy reads"));
                }
            }
        }
        let policies = list(db, ctx, kind)?
            .into_iter()
            .filter(|v| name.is_none_or(|name| v["policyName"] == name))
            .collect::<Vec<_>>();
        if name.is_some() && policies.is_empty() {
            return Err(missing());
        }
        return Ok(json!({"accountPolicies":policies}));
    }
    let name = name.expect("validated name");
    if action == "DeleteAccountPolicy" {
        subscriptions::accounts::remove(db, ctx, kind, name)?;
        if db.execute("DELETE FROM logs_account_policies WHERE account=?1 AND region=?2 AND kind=?3 AND name=?4", params![ctx.account,ctx.region,kind,name])? == 0 {
            return Err(missing());
        }
        return Ok(json!({}));
    }
    let raw = text(input, "policyDocument")?
        .filter(|v| !blank(v))
        .ok_or_else(|| invalid("policyDocument is required."))?;
    if raw.encode_utf16().count() > 30_720 {
        return Err(invalid("policyDocument exceeds the maximum size."));
    }
    let parsed: Value = serde_json::from_str(raw)
        .map_err(|_| invalid("policyDocument must contain valid JSON."))?;
    if !parsed.is_object() && !(kind == "TRANSFORMER_POLICY" && parsed.is_array()) {
        return Err(invalid(if kind == "TRANSFORMER_POLICY" {
            "policyDocument must contain a JSON object or processor array."
        } else {
            "policyDocument must contain a JSON object."
        }));
    }
    if kind == "DATA_PROTECTION_POLICY" && parsed.get("Statement").is_some() {
        super::masking::compile(raw)?;
    }
    if kind == "FIELD_INDEX_POLICY" { super::indexes::fields(raw)?; }
    let scope = text(input, "scope")?.unwrap_or("ALL");
    if scope != "ALL" {
        return Err(invalid("scope must be ALL."));
    }
    let selection = text(input, "selectionCriteria")?;
    validate_selection(kind, selection)?;
    quota(db, ctx, kind, name, selection)?;
    let mut policy = json!({"accountId":ctx.account,"policyName":name,"policyDocument":raw,"policyType":kind,"scope":scope,"lastUpdatedTime":now()});
    if let Some(selection) = selection {
        policy["selectionCriteria"] = json!(selection);
    }
    let subscription = if kind == "SUBSCRIPTION_FILTER_POLICY" {
        Some(subscriptions::accounts::bind(db, ctx, input, prepared)?)
    } else {
        None
    };
    db.execute("INSERT INTO logs_account_policies(account,region,kind,name,document,subscription) VALUES(?1,?2,?3,?4,?5,?6) ON CONFLICT(account,region,kind,name) DO UPDATE SET document=excluded.document,subscription=excluded.subscription", params![ctx.account,ctx.region,kind,name,policy.to_string(),subscription.map(|v|v.to_string())])?;
    Ok(json!({"accountPolicy":policy}))
}
pub(super) fn list(db: &Connection, ctx: &Context, kind: &str) -> Result<Vec<Value>, Error> {
    let mut statement = db.prepare("SELECT document FROM logs_account_policies WHERE account=?1 AND region=?2 AND kind=?3 ORDER BY name")?;
    let mut values = Vec::new();
    for row in statement.query_map(params![ctx.account, ctx.region, kind], |r| {
        r.get::<_, String>(0)
    })? {
        values.push(serde_json::from_str(&row?)?);
    }
    Ok(values)
}
fn missing() -> Error {
    Error::new(
        "ResourceNotFoundException",
        "The specified account policy does not exist.",
    )
}
fn text<'a>(input: &'a Value, key: &str) -> Result<Option<&'a str>, Error> {
    match input.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(v) => v
            .as_str()
            .map(Some)
            .ok_or_else(|| invalid(format!("{key} must be a string."))),
    }
}
// Match Java's String.isBlank, including its exclusion of non-breaking spaces.
pub(super) fn blank(value: &str) -> bool {
    value.chars().all(|c| matches!(c, '\u{9}'..='\u{d}' | '\u{1c}'..='\u{20}' | '\u{1680}' | '\u{2000}'..='\u{2006}' | '\u{2008}'..='\u{200a}' | '\u{2028}' | '\u{2029}' | '\u{205f}' | '\u{3000}'))
}
fn scoped(selection: Option<&str>) -> bool {
    selection.is_some_and(|v| !blank(v))
}
fn operators(selection: &str) -> String {
    // Reserved field names in quoted values are not selection operators.
    Regex::new(r#"'(?:\\[^\n\r\x{85}\x{2028}\x{2029}]|[^'\\])*'|"(?:\\[^\n\r\x{85}\x{2028}\x{2029}]|[^"\\])*""#)
        .expect("quoted values").replace_all(selection, "").into_owned()
}
fn field_scope(selection: Option<&str>) -> &'static str {
    if !scoped(selection) {
        return "global";
    }
    let fields = operators(selection.unwrap());
    if fields.contains("DataSourceName") && fields.contains("DataSourceType") {
        "source"
    } else {
        "prefix"
    }
}
fn quota(
    db: &Connection,
    ctx: &Context,
    kind: &str,
    name: &str,
    selection: Option<&str>,
) -> Result<(), Error> {
    let others = list(db, ctx, kind)?
        .into_iter()
        .filter(|v| v["policyName"] != name)
        .collect::<Vec<_>>();
    let exceeded = match kind {
        "DATA_PROTECTION_POLICY" | "SUBSCRIPTION_FILTER_POLICY" => !others.is_empty(),
        "TRANSFORMER_POLICY" | "METRIC_EXTRACTION_POLICY" => {
            if scoped(selection) {
                others
                    .iter()
                    .any(|v| !scoped(v["selectionCriteria"].as_str()))
                    || others.len() >= if kind == "TRANSFORMER_POLICY" { 20 } else { 5 }
            } else {
                !others.is_empty()
            }
        }
        "FIELD_INDEX_POLICY" => {
            let scopes = others
                .iter()
                .map(|v| field_scope(v["selectionCriteria"].as_str()))
                .collect::<Vec<_>>();
            match field_scope(selection) {
                "global" => scopes.iter().any(|v| *v == "global" || *v == "prefix"),
                "prefix" => {
                    scopes.contains(&"global")
                        || scopes.iter().filter(|v| **v == "prefix").count() >= 20
                }
                _ => scopes.iter().filter(|v| **v == "source").count() >= 20,
            }
        }
        _ => unreachable!("validated policy type"),
    };
    if exceeded {
        return Err(Error::new(
            "LimitExceededException",
            format!("The account policy quota for {kind} has been exceeded."),
        ));
    }
    Ok(())
}
fn validate_selection(kind: &str, selection: Option<&str>) -> Result<(), Error> {
    let Some(selection) = selection.filter(|v| !blank(v)) else {
        return Ok(());
    };
    if selection.len() > 25 * 1024 {
        return Err(invalid("selectionCriteria exceeds 25 KB."));
    }
    match kind {
        "DATA_PROTECTION_POLICY" => return Err(invalid("selectionCriteria is not supported for data protection policies.")),
        "SUBSCRIPTION_FILTER_POLICY" => {
            if !Regex::new(r"\A(?-u:\s)*LogGroupName(?-u:\s)+NOT(?-u:\s)+IN(?-u:\s)*\[[^\n\r\x{85}\x{2028}\x{2029}]*\](?-u:\s)*\z").expect("subscription selection").is_match(selection) {
                return Err(invalid("Subscription filter selectionCriteria must use LogGroupName NOT IN [...]."));
            }
        }
        "TRANSFORMER_POLICY" => {
            if !selection.contains("LogGroupNamePrefix") { return Err(invalid("Transformer selectionCriteria must use LogGroupNamePrefix.")); }
        }
        "FIELD_INDEX_POLICY" => {
            let fields = operators(selection);
            let prefix = fields.contains("LogGroupNamePrefix");
            let name = fields.contains("DataSourceName");
            let kind = fields.contains("DataSourceType");
            if !((prefix && !name && !kind) || (!prefix && name && kind)) {
                return Err(invalid("Field index selectionCriteria must use either LogGroupNamePrefix or DataSourceName and DataSourceType."));
            }
        }
        "METRIC_EXTRACTION_POLICY" => {
            let pattern = Regex::new(r"\A(?s)(?-u:\s)*(LogGroupName|LogGroupNamePrefix)(?-u:\s)+(IN|NOT(?-u:\s)+IN)(?-u:\s)*(\[.*\])(?-u:\s)*\z").expect("metric selection");
            let captures = pattern.captures(selection).ok_or_else(|| invalid("Metric extraction selectionCriteria must use LogGroupName or LogGroupNamePrefix with IN or NOT IN."))?;
            let parsed: Value = serde_json::from_str(&captures[3]).map_err(|_| invalid("Metric extraction selectionCriteria must contain a valid JSON string array."))?;
            let values = parsed.as_array().filter(|v| (1..=50).contains(&v.len())).ok_or_else(|| invalid("Metric extraction selectionCriteria must contain between 1 and 50 values."))?;
            if values.iter().any(|v| v.as_str().is_none_or(blank)) {
                return Err(invalid("Metric extraction selectionCriteria values must be non-empty strings."));
            }
        }
        _ => unreachable!("validated policy type"),
    }
    Ok(())
}

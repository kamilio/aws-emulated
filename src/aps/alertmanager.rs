//! Stored Alertmanager configuration; no alert evaluation or notification delivery.
use super::*;
use std::collections::HashSet;

fn yaml(text: &str) -> Result<Value, Error> {
    serde_yaml_ng::from_str(text).map_err(|e| invalid(format!("Invalid Alertmanager YAML: {e}")))
}

fn duration(mut value: &str) -> bool {
    if value == "0" {
        return true;
    }
    if value.is_empty() {
        return false;
    }
    while !value.is_empty() {
        let digits = value.bytes().take_while(u8::is_ascii_digit).count();
        if digits == 0 {
            return false;
        }
        value = &value[digits..];
        let Some(unit) = ["ms", "y", "w", "d", "h", "m", "s"]
            .into_iter()
            .find(|unit| value.starts_with(unit))
        else {
            return false;
        };
        value = &value[unit.len()..];
    }
    true
}

fn route(value: &Value, receivers: &HashSet<&str>, root: bool) -> Result<(), Error> {
    let object = value
        .as_object()
        .ok_or_else(|| invalid("route must be a mapping"))?;
    if root || object.contains_key("receiver") {
        let receiver = required(value, "receiver")?;
        if !receivers.contains(receiver) {
            return Err(invalid("route references an undefined receiver"));
        }
    }
    for field in ["group_wait", "group_interval", "repeat_interval"] {
        if let Some(value) = object.get(field) {
            if !value.as_str().is_some_and(duration) {
                return Err(invalid(format!("{field} must be a duration string")));
            }
        }
    }
    if let Some(children) = object.get("routes") {
        for child in children
            .as_array()
            .ok_or_else(|| invalid("routes must be a list"))?
        {
            route(child, receivers, false)?;
        }
    }
    Ok(())
}

fn data(input: &Value) -> Result<Value, Error> {
    let encoded = required(input, "data")?;
    let bytes = STANDARD
        .decode(encoded)
        .map_err(|_| invalid("data must be base64 encoded"))?;
    if bytes.is_empty() || bytes.len() > 1024 * 1024 {
        return Err(invalid(
            "Alertmanager definition must contain 1 to 1048576 bytes",
        ));
    }
    let text = std::str::from_utf8(&bytes)
        .map_err(|_| invalid("Alertmanager definition must be UTF-8"))?;
    let definition = yaml(text)?;
    let config = yaml(required(&definition, "alertmanager_config")?)?;
    let receivers = config["receivers"]
        .as_array()
        .filter(|v| !v.is_empty())
        .ok_or_else(|| invalid("receivers must be a nonempty list"))?;
    let mut names = HashSet::new();
    for receiver in receivers {
        if !names.insert(required(receiver, "name")?) {
            return Err(invalid("receiver names must be unique"));
        }
    }
    route(&config["route"], &names, true)?;
    if let Some(templates) = definition.get("template_files") {
        if !templates
            .as_object()
            .is_some_and(|m| m.iter().all(|(k, v)| !k.is_empty() && v.is_string()))
        {
            return Err(invalid("template_files must map filenames to strings"));
        }
    }
    Ok(json!(STANDARD.encode(bytes)))
}

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let id = required(input, "workspaceId")?;
    workspace(db, ctx, id)?;
    let existing: Option<String> = db
        .query_row(
            "SELECT document FROM aps_alertmanager WHERE account=?1 AND region=?2 AND workspace=?3",
            params![ctx.account, ctx.region, id],
            |r| r.get(0),
        )
        .optional()?;
    match action {
        "DescribeAlertManagerDefinition" => Ok(
            json!({"alertManagerDefinition":serde_json::from_str::<Value>(&existing.ok_or_else(missing)?)?}),
        ),
        "DeleteAlertManagerDefinition" => {
            existing.ok_or_else(missing)?;
            db.execute(
                "DELETE FROM aps_alertmanager WHERE account=?1 AND region=?2 AND workspace=?3",
                params![ctx.account, ctx.region, id],
            )?;
            Ok(json!({}))
        }
        _ => {
            if action == "CreateAlertManagerDefinition" && existing.is_some() {
                return Err(conflict("Alertmanager definition already exists"));
            }
            if action == "PutAlertManagerDefinition" && existing.is_none() {
                return Err(missing());
            }
            let data = data(input)?;
            let now = now();
            let created = existing
                .as_deref()
                .map(serde_json::from_str::<Value>)
                .transpose()?
                .map(|v| v["createdAt"].clone())
                .unwrap_or_else(|| json!(now));
            let doc = json!({"data":data,"createdAt":created,"modifiedAt":now,"status":{"statusCode":"ACTIVE"}});
            db.execute("INSERT INTO aps_alertmanager(account,region,workspace,document) VALUES(?1,?2,?3,?4) ON CONFLICT(account,region,workspace) DO UPDATE SET document=excluded.document",params![ctx.account,ctx.region,id,doc.to_string()])?;
            Ok(json!({"status":doc["status"]}))
        }
    }
}

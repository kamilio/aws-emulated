//! Partner offers share the existing EventBridge rules and durable delivery path.
use super::*;

pub(super) fn valid_name(value: &str) -> Result<(), Error> {
    let parts: Vec<_> = value.split('/').collect();
    if value.len() > 256 || parts.len() < 3 || parts[0] != "aws.partner" {
        return Err(invalid("Invalid partner event source name"));
    }
    for part in &parts[1..] {
        name(part, 256)?;
    }
    Ok(())
}
fn load(db: &Connection, ctx: &Context, name: &str, owner: bool) -> Result<Value, Error> {
    valid_name(name)?;
    let column = if owner { "owner" } else { "account" };
    let raw:Option<String>=db.query_row(&format!("SELECT document FROM eventbridge_partner_sources WHERE region=?1 AND name=?2 AND {column}=?3"),params![ctx.region,name,ctx.account],|r|r.get(0)).optional()?;
    Ok(serde_json::from_str(&raw.ok_or_else(missing)?)?)
}
fn save(db: &Connection, ctx: &Context, doc: &Value) -> Result<(), Error> {
    db.execute(
        "UPDATE eventbridge_partner_sources SET document=?3 WHERE region=?1 AND name=?2",
        params![ctx.region, required(doc, "Name")?, doc.to_string()],
    )?;
    Ok(())
}
pub(super) fn expire(db: &Connection, ctx: &Context) -> Result<(), Error> {
    let mut stmt=db.prepare("SELECT account,document FROM eventbridge_partner_sources WHERE region=?1 AND json_extract(document,'$.State')='PENDING' AND json_extract(document,'$.ExpirationTime')<=?2")?;
    let rows = stmt
        .query_map(params![ctx.region, now()], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    for (account, raw) in rows {
        let mut doc: Value = serde_json::from_str(&raw)?;
        let recipient = Context {
            account,
            ..ctx.clone()
        };
        if bus(db, &recipient, required(&doc, "Name")?).is_ok() {
            doc["State"] = json!("DELETED");
            save(db, ctx, &doc)?;
        } else {
            db.execute(
                "DELETE FROM eventbridge_partner_sources WHERE region=?1 AND name=?2",
                params![ctx.region, required(&doc, "Name")?],
            )?;
        }
    }
    Ok(())
}
pub(super) fn associate(db: &Connection, ctx: &Context, input: &Value) -> Result<(), Error> {
    let selected = required(input, "Name")?;
    let source = required(input, "EventSourceName")?;
    if selected != source {
        return Err(invalid("Partner bus name must match EventSourceName"));
    }
    let mut doc = load(db, ctx, source, false)?;
    if doc["State"] == "DELETED" {
        return Err(missing());
    }
    doc["State"] = json!("ACTIVE");
    doc.as_object_mut().unwrap().remove("ExpirationTime");
    save(db, ctx, &doc)
}
pub(super) fn detached(db: &Connection, ctx: &Context, name: &str) -> Result<(), Error> {
    if !name.starts_with("aws.partner/") {
        return Ok(());
    }
    let mut doc = match load(db, ctx, name, false) {
        Ok(v) => v,
        Err(e) if e.code == "ResourceNotFoundException" => return Ok(()),
        Err(e) => return Err(e),
    };
    if doc["State"] == "DELETED" {
        db.execute(
            "DELETE FROM eventbridge_partner_sources WHERE region=?1 AND name=?2",
            params![ctx.region, name],
        )?;
    } else {
        doc["State"] = json!("PENDING");
        doc["ExpirationTime"] = json!(now() + 14.0 * 86400.0);
        save(db, ctx, &doc)?;
    }
    Ok(())
}
pub(super) fn destination(
    db: &Connection,
    ctx: &Context,
    name: &str,
) -> Result<(Context, bool), Error> {
    let doc = load(db, ctx, name, true).map_err(|_| {
        Error::new(
            "NotAuthorizedForSourceException",
            "Partner source does not belong to this producer",
        )
    })?;
    if doc["State"] == "DELETED" {
        return Err(Error::new(
            "NotAuthorizedForSourceException",
            "Partner source was deleted",
        ));
    }
    let account: String = db.query_row(
        "SELECT account FROM eventbridge_partner_sources WHERE region=?1 AND name=?2",
        params![ctx.region, name],
        |r| r.get(0),
    )?;
    Ok((
        Context {
            account,
            ..ctx.clone()
        },
        doc["State"] == "ACTIVE",
    ))
}
pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    match action {
        "CreatePartnerEventSource" => {
            let name = required(input, "Name")?;
            valid_name(name)?;
            let account = required(input, "Account")?;
            if account.len() != 12 || !account.bytes().all(|v| v.is_ascii_digit()) {
                return Err(invalid("Account must contain 12 digits"));
            }
            let exists:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM eventbridge_partner_sources WHERE region=?1 AND name=?2)",params![ctx.region,name],|r|r.get(0))?;
            if exists {
                return Err(Error::new(
                    "ResourceAlreadyExistsException",
                    "Partner event source already exists",
                ));
            }
            let arn = format!(
                "arn:{}:events:{}::event-source/{name}",
                ctx.partition(),
                ctx.region
            );
            let doc = json!({"Name":name,"Arn":arn,"CreatedBy":name.split('/').nth(1),"CreationTime":now(),"ExpirationTime":now()+14.0*86400.0,"State":"PENDING"});
            db.execute("INSERT INTO eventbridge_partner_sources(region,name,owner,account,document) VALUES(?1,?2,?3,?4,?5)",params![ctx.region,name,ctx.account,account,doc.to_string()])?;
            Ok(json!({"EventSourceArn":arn}))
        }
        "DescribeEventSource" => load(db, ctx, required(input, "Name")?, false),
        "DescribePartnerEventSource" => {
            let doc = load(db, ctx, required(input, "Name")?, true)?;
            if doc["State"] == "DELETED" {
                return Err(missing());
            }
            Ok(json!({"Name":doc["Name"],"Arn":doc["Arn"]}))
        }
        "DeletePartnerEventSource" => {
            let name = required(input, "Name")?;
            let mut doc = load(db, ctx, name, true)?;
            let account = required(input, "Account")?;
            let recipient: String = db.query_row(
                "SELECT account FROM eventbridge_partner_sources WHERE region=?1 AND name=?2",
                params![ctx.region, name],
                |r| r.get(0),
            )?;
            if recipient != account {
                return Err(missing());
            }
            let customer = Context {
                account: recipient,
                ..ctx.clone()
            };
            if bus(db, &customer, name).is_ok() {
                doc["State"] = json!("DELETED");
                save(db, ctx, &doc)?;
            } else {
                db.execute(
                    "DELETE FROM eventbridge_partner_sources WHERE region=?1 AND name=?2",
                    params![ctx.region, name],
                )?;
            }
            Ok(json!({}))
        }
        "ActivateEventSource" | "DeactivateEventSource" => {
            let name = required(input, "Name")?;
            let mut doc = load(db, ctx, name, false)?;
            if doc["State"] == "DELETED" {
                return Err(Error::new(
                    "InvalidStateException",
                    "Partner source has been deleted",
                ));
            }
            if action == "ActivateEventSource" {
                bus(db, ctx, name)?;
                doc["State"] = json!("ACTIVE");
                doc.as_object_mut().unwrap().remove("ExpirationTime");
            } else {
                doc["State"] = json!("PENDING");
                doc["ExpirationTime"] = json!(now() + 14.0 * 86400.0);
            }
            save(db, ctx, &doc)?;
            Ok(json!({}))
        }
        "ListEventSources" | "ListPartnerEventSources" | "ListPartnerEventSourceAccounts" => {
            let owner = action != "ListEventSources";
            let selected = if action == "ListPartnerEventSourceAccounts" {
                Some(required(input, "EventSourceName")?)
            } else {
                None
            };
            if let Some(name) = selected {
                load(db, ctx, name, true)?;
            }
            if action == "ListPartnerEventSources" {
                let prefix = required(input, "NamePrefix")?;
                let tail = prefix
                    .strip_prefix("aws.partner/")
                    .ok_or_else(|| invalid("Invalid partner NamePrefix"))?;
                let (partner, _) = tail
                    .split_once('/')
                    .ok_or_else(|| invalid("Invalid partner NamePrefix"))?;
                name(partner, 256)?;
            }
            let prefix = input
                .get("NamePrefix")
                .map(|_| required(input, "NamePrefix"))
                .transpose()?
                .unwrap_or("");
            if prefix.len() > 256
                || !prefix
                    .bytes()
                    .all(|v| v.is_ascii_alphanumeric() || b"/.-_".contains(&v))
            {
                return Err(invalid("Invalid NamePrefix"));
            }
            let column = if owner { "owner" } else { "account" };
            let mut stmt=db.prepare(&format!("SELECT account,document FROM eventbridge_partner_sources WHERE region=?1 AND {column}=?2 ORDER BY name"))?;
            let mut values = Vec::new();
            for row in stmt.query_map(params![ctx.region, ctx.account], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
            })? {
                let (account, raw) = row?;
                let doc: Value = serde_json::from_str(&raw)?;
                let name = required(&doc, "Name")?;
                if !name.starts_with(prefix)
                    || selected.is_some_and(|v| v != name)
                    || (action == "ListPartnerEventSources" && doc["State"] == "DELETED")
                {
                    continue;
                }
                values.push(if action == "ListPartnerEventSources" {
                    json!({"Name":name,"Arn":doc["Arn"]})
                } else if selected.is_some() {
                    let mut value = doc;
                    for key in ["Name", "Arn", "CreatedBy"] {
                        value.as_object_mut().unwrap().remove(key);
                    }
                    value["Account"] = json!(account);
                    value
                } else {
                    doc
                });
            }
            page(
                ctx,
                action,
                input,
                values,
                match action {
                    "ListEventSources" => "EventSources",
                    "ListPartnerEventSources" => "PartnerEventSources",
                    _ => "PartnerEventSourceAccounts",
                },
            )
        }
        _ => Err(Error::unsupported(action)),
    }
}

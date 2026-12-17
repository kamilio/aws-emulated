use super::*;

fn status(value: &Value) -> Result<&str, Error> {
    value
        .as_str()
        .filter(|s| matches!(*s, "OPT_IN" | "OPT_OUT"))
        .ok_or_else(|| invalid("Invalid subscription status"))
}
fn topics(input: &Value) -> Result<Value, Error> {
    let topics = input.get("Topics").cloned().unwrap_or(json!([]));
    let rows = topics
        .as_array()
        .filter(|r| r.len() <= 20)
        .ok_or_else(|| invalid("Topics must be a list of at most 20 topics"))?;
    let mut names = std::collections::BTreeSet::new();
    for topic in rows {
        let n = required(topic, "TopicName")?;
        name(n)?;
        if !names.insert(n) {
            return Err(invalid("Duplicate topic"));
        }
        required(topic, "DisplayName")?;
        status(&topic["DefaultSubscriptionStatus"])?;
    }
    Ok(topics)
}
fn defaults(list: &Value) -> Value {
    json!(list["Topics"].as_array().unwrap().iter().map(|t|
        json!({"TopicName":t["TopicName"],"SubscriptionStatus":t["DefaultSubscriptionStatus"]})
    ).collect::<Vec<_>>())
}
fn contact(input: &Value, list: &Value) -> Result<Value, Error> {
    let preferences = input.get("TopicPreferences").cloned().unwrap_or(json!([]));
    let mut names = std::collections::BTreeSet::new();
    for p in preferences
        .as_array()
        .ok_or_else(|| invalid("Invalid TopicPreferences"))?
    {
        let n = required(p, "TopicName")?;
        if !list["Topics"]
            .as_array()
            .unwrap()
            .iter()
            .any(|t| t["TopicName"] == n)
            || !names.insert(n)
        {
            return Err(invalid("Unknown or duplicate topic preference"));
        }
        status(&p["SubscriptionStatus"])?;
    }
    let unsubscribe = input
        .get("UnsubscribeAll")
        .map(|v| v.as_bool().ok_or_else(|| invalid("Invalid UnsubscribeAll")))
        .transpose()?
        .unwrap_or(false);
    let mut value = json!({"ContactListName":input["ContactListName"],"EmailAddress":input["EmailAddress"],"TopicPreferences":preferences,"UnsubscribeAll":unsubscribe,"LastUpdatedTimestamp":now()});
    if let Some(attributes) = input.get("AttributesData") {
        let text = attributes
            .as_str()
            .ok_or_else(|| invalid("Invalid AttributesData"))?;
        if !serde_json::from_str::<Value>(text)
            .map_err(|_| invalid("Invalid AttributesData JSON"))?
            .is_object()
        {
            return Err(invalid("AttributesData must contain a JSON object"));
        }
        value["AttributesData"] = attributes.clone();
    }
    Ok(value)
}
fn present(mut value: Value, list: &Value) -> Value {
    value["TopicPreferences"]
        .as_array_mut()
        .unwrap()
        .retain(|p| {
            list["Topics"]
                .as_array()
                .unwrap()
                .iter()
                .any(|t| t["TopicName"] == p["TopicName"])
        });
    value["TopicDefaultPreferences"] = defaults(list);
    value
}

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if action == "ListContactLists" {
        let mut page = list(db, ctx, "contact-list", input)?;
        let rows = page.as_object_mut().unwrap().remove("Items").unwrap();
        page["ContactLists"] = json!(rows.as_array().unwrap().iter().map(|r|
            json!({"ContactListName":r["Name"],"LastUpdatedTimestamp":r["Document"]["LastUpdatedTimestamp"]})
        ).collect::<Vec<_>>());
        return Ok(page);
    }
    let n = required(input, "ContactListName")?;
    name(n)?;
    if action == "CreateContactList" || action == "UpdateContactList" {
        let old = if action == "UpdateContactList" {
            Some(load(db, ctx, "contact-list", n)?)
        } else {
            None
        };
        let mut value = json!({"ContactListName":n,"Topics":topics(input)?,"CreatedTimestamp":old.as_ref().map(|v|v["CreatedTimestamp"].clone()).unwrap_or(json!(now())),"LastUpdatedTimestamp":now(),"Tags":old.as_ref().map(|v|v["Tags"].clone()).unwrap_or(tags(input.get("Tags"))?)});
        if let Some(description) = input.get("Description") {
            if !description.is_string() {
                return Err(invalid("Invalid Description"));
            }
            value["Description"] = description.clone();
        }
        if old.is_some() {
            save(db, ctx, "contact-list", n, &value)?;
            let kind = format!("contact/{n}");
            let mut stmt = db.prepare("SELECT name,document FROM ses_resources WHERE account=?1 AND region=?2 AND kind=?3")?;
            let rows = stmt
                .query_map(params![ctx.account, ctx.region, kind], |r| {
                    Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
                })?
                .collect::<Result<Vec<_>, _>>()?;
            for (email, document) in rows {
                let mut contact = present(serde_json::from_str(&document)?, &value);
                contact
                    .as_object_mut()
                    .unwrap()
                    .remove("TopicDefaultPreferences");
                save(db, ctx, &kind, &email, &contact)?;
            }
        } else {
            create(db, ctx, "contact-list", n, &value)?;
        }
        return Ok(json!({}));
    }
    let list = load(db, ctx, "contact-list", n)?;
    let kind = format!("contact/{n}");
    match action {
        "GetContactList" => Ok(list),
        "DeleteContactList" => {
            db.execute(
                "DELETE FROM ses_resources WHERE account=?1 AND region=?2 AND kind=?3",
                params![ctx.account, ctx.region, kind],
            )?;
            delete(db, ctx, "contact-list", n)?;
            Ok(json!({}))
        }
        "ListContacts" => page(db, ctx, &kind, input, &list),
        _ => {
            let email = required(input, "EmailAddress")?;
            if mailbox(email)? != email {
                return Err(invalid("Expected an email address without a display name"));
            }
            match action {
                "CreateContact" | "UpdateContact" => {
                    let old = if action == "UpdateContact" {
                        Some(load(db, ctx, &kind, email)?)
                    } else {
                        None
                    };
                    let mut value = contact(input, &list)?;
                    value["CreatedTimestamp"] = old
                        .as_ref()
                        .map(|v| v["CreatedTimestamp"].clone())
                        .unwrap_or(json!(now()));
                    if old.is_some() {
                        save(db, ctx, &kind, email, &value)?;
                    } else {
                        create(db, ctx, &kind, email, &value)?;
                    }
                    Ok(json!({}))
                }
                "GetContact" => Ok(present(load(db, ctx, &kind, email)?, &list)),
                "DeleteContact" => {
                    load(db, ctx, &kind, email)?;
                    delete(db, ctx, &kind, email)?;
                    Ok(json!({}))
                }
                _ => Err(Error::unsupported(action)),
            }
        }
    }
}

fn page(
    db: &Connection,
    ctx: &Context,
    kind: &str,
    input: &Value,
    list: &Value,
) -> Result<Value, Error> {
    let filter = &input["Filter"];
    if !filter.is_null() && !filter.is_object() {
        return Err(invalid("Invalid Filter"));
    }
    let filtered = filter.get("FilteredStatus").map(status).transpose()?;
    let topic = filter
        .get("TopicFilter")
        .map(|t| required(t, "TopicName"))
        .transpose()?;
    if let Some(t) = topic {
        if !list["Topics"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v["TopicName"] == t)
        {
            return Err(invalid("Unknown filter topic"));
        }
    }
    let use_default = filter["TopicFilter"]
        .get("UseDefaultIfPreferenceUnavailable")
        .map(|v| {
            v.as_bool()
                .ok_or_else(|| invalid("Invalid UseDefaultIfPreferenceUnavailable"))
        })
        .transpose()?
        .unwrap_or(false);
    let scope = json!([ctx.account, ctx.region, kind, filter]);
    let after = if let Some(token) = input.get("NextToken") {
        let decoded: Value = serde_json::from_slice(
            &URL_SAFE_NO_PAD
                .decode(token.as_str().ok_or_else(|| invalid("Invalid NextToken"))?)
                .map_err(|_| invalid("Invalid NextToken"))?,
        )
        .map_err(|_| invalid("Invalid NextToken"))?;
        if decoded["scope"] != scope {
            return Err(invalid("NextToken belongs to another listing"));
        }
        required(&decoded, "after")?.to_owned()
    } else {
        String::new()
    };
    let limit = input
        .get("PageSize")
        .map(|v| v.as_u64().ok_or_else(|| invalid("Invalid PageSize")))
        .transpose()?
        .unwrap_or(100);
    if !(1..=1000).contains(&limit) {
        return Err(invalid("Invalid PageSize"));
    }
    let mut stmt = db.prepare("SELECT name,document FROM ses_resources WHERE account=?1 AND region=?2 AND kind=?3 AND name>?4 ORDER BY name")?;
    let mut rows = Vec::new();
    for row in stmt.query_map(params![ctx.account, ctx.region, kind, after], |r| {
        Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
    })? {
        let (_, doc) = row?;
        let mut value = present(serde_json::from_str(&doc)?, list);
        if let Some(wanted) = filtered {
            let actual = if value["UnsubscribeAll"] == true {
                Some("OPT_OUT")
            } else if let Some(t) = topic {
                value["TopicPreferences"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|p| p["TopicName"] == t)
                    .or_else(|| {
                        if use_default {
                            value["TopicDefaultPreferences"]
                                .as_array()
                                .unwrap()
                                .iter()
                                .find(|p| p["TopicName"] == t)
                        } else {
                            None
                        }
                    })
                    .and_then(|p| p["SubscriptionStatus"].as_str())
            } else {
                Some("OPT_IN")
            };
            if actual != Some(wanted) {
                continue;
            }
        }
        for key in ["ContactListName", "CreatedTimestamp", "AttributesData"] {
            value.as_object_mut().unwrap().remove(key);
        }
        rows.push(value);
        if rows.len() > limit as usize {
            break;
        }
    }
    let mut output = json!({});
    if rows.len() > limit as usize {
        rows.pop();
        output["NextToken"] = json!(URL_SAFE_NO_PAD.encode(
            json!({"scope":scope,"after":rows.last().unwrap()["EmailAddress"]}).to_string()
        ));
    }
    output["Contacts"] = json!(rows);
    Ok(output)
}

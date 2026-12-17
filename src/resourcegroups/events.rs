use super::*;

fn enabled(db: &Connection, ctx: &Context) -> Result<bool, Error> {
    if !cfg!(feature = "eventbridge") {
        return Ok(false);
    }
    Ok(db.query_row("SELECT EXISTS(SELECT 1 FROM resource_group_settings WHERE account=?1 AND region=?2 AND status='ACTIVE')", params![ctx.account,ctx.region], |r| r.get(0))?)
}
fn emit(
    db: &Connection,
    ctx: &Context,
    doc: &mut Value,
    kind: &str,
    detail: Value,
) -> Result<(), Error> {
    if !enabled(db, ctx)? {
        return Ok(());
    }
    #[cfg(not(feature = "eventbridge"))]
    {
        let _ = (doc, kind, detail);
        return Err(Error::unsupported(
            "Group lifecycle events require local EventBridge",
        ));
    }
    #[cfg(feature = "eventbridge")]
    {
        let mut detail = detail;
        let sequence = doc["eventSequence"].as_u64().unwrap_or(0) + 1;
        detail["event-sequence"] = json!(sequence);
        detail["group"] = json!({"arn":doc["Group"]["GroupArn"],"name":doc["Group"]["Name"],"unique-id":doc["generation"]});
        let mut resources = vec![doc["Group"]["GroupArn"].clone()];
        resources.extend(
            detail["resources"]
                .as_array()
                .into_iter()
                .flatten()
                .map(|r| r["arn"].clone()),
        );
        let event = json!({"version":"0","id":uuid::Uuid::new_v4().to_string(),"source":"aws.resource-groups","detail-type":kind,"account":ctx.account,"region":ctx.region,"time":chrono::Utc::now().to_rfc3339(),"resources":resources,"detail":detail});
        crate::eventbridge::default_bus(db, ctx)?;
        crate::eventbridge::route(db, ctx, "default", &event, false, 0)?;
        doc["eventSequence"] = json!(sequence);
        Ok(())
    }
}
fn metadata(doc: &Value) -> Value {
    let mut state = json!({});
    if let Some(description) = doc["Group"].get("Description") {
        state["description"] = description.clone();
    }
    if let Some(query) = doc.get("ResourceQuery") {
        state["resource-query"] = json!({"type":query["Type"],"query":query["Query"]});
    }
    if let Some(config) = doc.get("GroupConfiguration") {
        state["group-configuration"] = config["Configuration"].clone();
    }
    state
}
pub(super) fn state(
    db: &Connection,
    ctx: &Context,
    old: Option<&Value>,
    doc: &mut Value,
    change: &str,
) -> Result<(), Error> {
    let mut detail = json!({"state-change":change});
    if change != "delete" {
        let mut new = metadata(doc);
        if let Some(old) = old {
            let mut previous = metadata(old);
            previous
                .as_object_mut()
                .unwrap()
                .retain(|key, value| new.get(key) != Some(value));
            new.as_object_mut()
                .unwrap()
                .retain(|key, value| metadata(old).get(key) != Some(value));
            if new.as_object().unwrap().is_empty() && previous.as_object().unwrap().is_empty() {
                return Ok(());
            }
            detail["old-state"] = previous;
        }
        detail["new-state"] = new;
    }
    emit(db, ctx, doc, "ResourceGroups Group State Change", detail)
}
pub(super) fn membership(
    db: &Connection,
    ctx: &Context,
    doc: &mut Value,
    previous: &[Value],
    current: &[Value],
) -> Result<(), Error> {
    let mut changes = Vec::new();
    for (rows, other, change) in [(current, previous, "add"), (previous, current, "remove")] {
        for row in rows {
            if !other.iter().any(|r| r["ResourceArn"] == row["ResourceArn"]) {
                changes.push(json!({"arn":row["ResourceArn"],"resource-type":row["ResourceType"],"membership-change":change}));
            }
        }
    }
    if !changes.is_empty() {
        emit(
            db,
            ctx,
            doc,
            "ResourceGroups Group Membership Change",
            json!({"resources":changes}),
        )?;
    }
    Ok(())
}
pub(super) fn pool(doc: &Value) -> Vec<Value> {
    doc["members"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|arn| json!({"ResourceArn":arn,"ResourceType":RESOURCE}))
        .collect()
}

/// Reconcile query membership against the resource owners' current tag catalogs.
pub async fn tick(store: &Store, discovery: Option<&Discovery>) -> Result<(), Error> {
    let rows = {
        let db = store.lock()?;
        let mut statement = db.prepare("SELECT g.account,g.region,g.document,g.name FROM resource_groups g JOIN resource_group_settings s ON s.account=g.account AND s.region=g.region WHERE s.status='ACTIVE' AND json_type(g.document,'$.ResourceQuery')='object'")?;
        let rows = statement
            .query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        rows
    };
    for (account, region, raw, name) in rows {
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        let result = async {
            let original: Value = serde_json::from_str(&raw)?;
            let rows = query::search(
                store,
                &ctx,
                &query::parse(&original["ResourceQuery"])?,
                discovery,
            )
            .await?;
            if original["observedMembers"]
                .as_array()
                .map(Vec::as_slice)
                .unwrap_or_default()
                == rows.as_slice()
            {
                return Ok::<(), Error>(());
            }
            let mut db = store.lock()?;
            let tx = db.transaction()?;
            let current: Option<String> = tx
                .query_row(
                    "SELECT document FROM resource_groups WHERE generation=?1",
                    [text(&original, "generation")?],
                    |r| r.get(0),
                )
                .optional()?;
            let Some(current) = current else {
                return Ok(());
            };
            let mut doc: Value = serde_json::from_str(&current)?;
            if doc["ResourceQuery"] != original["ResourceQuery"] || !enabled(&tx, &ctx)? {
                return Ok(());
            }
            let previous = doc["observedMembers"]
                .as_array()
                .cloned()
                .unwrap_or_default();
            if previous == rows {
                return Ok(());
            }
            membership(&tx, &ctx, &mut doc, &previous, &rows)?;
            doc["observedMembers"] = json!(rows);
            save(&tx, &ctx, &doc)?;
            tx.commit()?;
            Ok(())
        }
        .await;
        if let Err(error) = result {
            tracing::warn!(%error, account=%ctx.account, region=%ctx.region, group=%name, "Resource group membership reconciliation will retry");
        }
    }
    Ok(())
}

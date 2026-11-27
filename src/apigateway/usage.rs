use super::*;
mod control;
mod import;
mod limits;
pub(super) use control::{dispatch, tags};
pub(super) use import::{import, is_import};
pub(super) use limits::admit;
use limits::{report, update};

fn load(db: &Connection, ctx: &Context, kind: &str, id: &str) -> Result<Value, Error> {
    let raw: String = db.query_row("SELECT document FROM rest_gateway_usage_resources WHERE account=?1 AND region=?2 AND kind=?3 AND id=?4",params![ctx.account,ctx.region,kind,id],|r|r.get(0)).optional()?.ok_or_else(missing)?;
    Ok(serde_json::from_str(&raw)?)
}
fn all(db: &Connection, ctx: &Context, kind: &str) -> Result<Vec<Value>, Error> {
    let mut stmt = db.prepare("SELECT document FROM rest_gateway_usage_resources WHERE account=?1 AND region=?2 AND kind=?3 ORDER BY id")?;
    let rows = stmt
        .query_map(params![ctx.account, ctx.region, kind], |r| {
            r.get::<_, String>(0)
        })?
        .collect::<Result<Vec<_>, _>>()?;
    rows.into_iter()
        .map(|v| serde_json::from_str(&v).map_err(Into::into))
        .collect()
}
fn save(db: &Connection, ctx: &Context, kind: &str, value: &Value) -> Result<(), Error> {
    db.execute("INSERT INTO rest_gateway_usage_resources(id,account,region,kind,document) VALUES(?1,?2,?3,?4,?5) ON CONFLICT(account,region,id) DO UPDATE SET document=excluded.document",params![required(value,"id")?,ctx.account,ctx.region,kind,value.to_string()])?;
    Ok(())
}
fn linked(db: &Connection, ctx: &Context, plan: &str) -> Result<Vec<String>, Error> {
    let mut stmt =
        db.prepare("SELECT key FROM rest_gateway_plan_keys WHERE plan=?1 AND account=?2 AND region=?3 ORDER BY key")?;
    Ok(stmt
        .query_map(params![plan, ctx.account, ctx.region], |r| r.get(0))?
        .collect::<Result<Vec<_>, _>>()?)
}
fn association(db: &Connection, ctx: &Context, plan: &str, key: &str) -> Result<(), Error> {
    if !db.query_row(
        "SELECT EXISTS(SELECT 1 FROM rest_gateway_plan_keys WHERE plan=?1 AND key=?2 AND account=?3 AND region=?4)",
        params![plan, key,ctx.account,ctx.region],
        |r| r.get::<_, bool>(0),
    )? {
        return Err(missing());
    }
    Ok(())
}
fn attach(db: &Connection, ctx: &Context, plan: &Value, key: &str) -> Result<Value, Error> {
    let value = load(db, ctx, "apikeys", key)?;
    let pid = required(plan, "id")?;
    if db.query_row(
        "SELECT EXISTS(SELECT 1 FROM rest_gateway_plan_keys WHERE plan=?1 AND key=?2 AND account=?3 AND region=?4)",
        params![pid, key,ctx.account,ctx.region],
        |r| r.get::<_, bool>(0),
    )? {
        return Err(conflict(
            "API key is already associated with this usage plan",
        ));
    }
    overlap(db, ctx, plan, &[key.to_owned()])?;
    db.execute(
        "INSERT INTO rest_gateway_plan_keys(plan,key,account,region) VALUES(?1,?2,?3,?4)",
        params![pid, key, ctx.account, ctx.region],
    )?;
    Ok(plan_key(&value))
}
fn plan_key(value: &Value) -> Value {
    let mut result = json!({"id":value["id"],"type":"API_KEY","value":value["value"]});
    if let Some(name) = value.get("name") {
        result["name"] = name.clone();
    }
    result
}
fn overlap(db: &Connection, ctx: &Context, plan: &Value, keys: &[String]) -> Result<(), Error> {
    for other in all(db, ctx, "usageplans")? {
        if other["id"] == plan["id"] {
            continue;
        }
        let stages = other["apiStages"].as_array().expect("stages");
        if plan["apiStages"]
            .as_array()
            .expect("stages")
            .iter()
            .any(|s| {
                stages
                    .iter()
                    .any(|o| o["apiId"] == s["apiId"] && o["stage"] == s["stage"])
            })
            && linked(db, ctx, required(&other, "id")?)?
                .iter()
                .any(|k| keys.contains(k))
        {
            return Err(conflict(
                "An API key may belong to only one usage plan for an API stage",
            ));
        }
    }
    Ok(())
}
pub(super) fn remove_stage(
    db: &Connection,
    ctx: &Context,
    aid: &str,
    stage: Option<&str>,
) -> Result<(), Error> {
    for mut plan in all(db, ctx, "usageplans")? {
        let stages = plan["apiStages"].as_array_mut().expect("stages");
        let before = stages.len();
        stages.retain(|s| s["apiId"] != aid || stage.is_some_and(|name| s["stage"] != name));
        if stages.len() != before {
            save(db, ctx, "usageplans", &plan)?;
        }
    }
    for mut key in all(db, ctx, "apikeys")? {
        let stages = key["stageKeys"].as_array_mut().expect("stages");
        let before = stages.len();
        stages.retain(|s| {
            s.as_str()
                .and_then(|s| s.split_once('/'))
                .is_none_or(|(api, name)| api != aid || stage.is_some_and(|s| s != name))
        });
        if stages.len() != before {
            save(db, ctx, "apikeys", &key)?;
        }
    }
    Ok(())
}
fn query(uri: &Uri) -> std::collections::BTreeMap<String, String> {
    url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
        .into_owned()
        .collect()
}
fn flag(query: &std::collections::BTreeMap<String, String>, name: &str) -> Result<bool, Error> {
    query
        .get(name)
        .map(|v| v.parse().map_err(|_| invalid(format!("Invalid {name}"))))
        .transpose()
        .map(|v| v.unwrap_or(false))
}

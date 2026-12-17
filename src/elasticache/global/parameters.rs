//! Regional copies preserve one global datastore's parameter values without changing user groups.
use super::*;

// Adopt persisted datastores created before regional parameter ownership existed.
// Resolve the primary template before changing any member, in one transaction.
pub(in crate::elasticache) fn recover(store: &Store) -> Result<(), Error> {
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let groups: Vec<Value> = {
        let mut stmt = tx.prepare("SELECT DISTINCT g.document FROM elasticache_resources g
            JOIN elasticache_resources c ON c.account=g.account AND c.region=g.region
                AND c.kind='cluster' AND c.name=json_extract(g.document,'$.Local.Primary')
            JOIN elasticache_resources p ON p.account=c.account AND p.region=c.region
                AND p.kind='parametergroup' AND p.name=json_extract(c.document,'$.CacheParameterGroup.CacheParameterGroupName')
            WHERE g.kind='replicationgroup' AND json_extract(g.document,'$.Local.Global') IS NOT NULL
                AND (json_extract(p.document,'$.Local.GlobalParameters') IS NOT json_extract(g.document,'$.Local.Global')
                    OR json_extract(p.document,'$.Local.GlobalMember') IS NOT g.name)")?;
        stmt.query_map([], |r| r.get::<_, String>(0))?
            .map(|r| Ok(serde_json::from_str(&r?)?))
            .collect::<Result<_, Error>>()?
    };
    let mut adopted = std::collections::HashSet::new();
    for group in groups {
        let ctx = context(&group)?;
        let id = required(&group["Local"], "Global")?;
        if !adopted.insert((ctx.account.clone(), id.to_owned())) {
            continue;
        }
        let (_, global) = find(&tx, &ctx, id)?;
        let (owner, primary) = primary(&tx, &global, &ctx)?;
        let source = template(&tx, &owner, &primary)?;
        for member in members(&tx, &ctx, id)? {
            bind(&tx, &context(&member)?, id, &member, &source)?;
        }
    }
    tx.commit()?;
    Ok(())
}

pub(super) fn template(db: &Connection, ctx: &Context, group: &Value) -> Result<Value, Error> {
    let cluster = load(db, ctx, "cluster", required(&group["Local"], "Primary")?)?;
    load(
        db,
        ctx,
        "parametergroup",
        required(&cluster["CacheParameterGroup"], "CacheParameterGroupName")?,
    )
}
fn copy(
    db: &Connection,
    ctx: &Context,
    global: &str,
    member: &str,
    template: &Value,
) -> Result<String, Error> {
    let existing:Option<String>=db.query_row("SELECT name FROM elasticache_resources WHERE account=?1 AND region=?2 AND kind='parametergroup' AND json_extract(document,'$.Local.GlobalParameters')=?3 AND json_extract(document,'$.Local.GlobalMember')=?4",params![ctx.account,ctx.region,global,member],|row|row.get(0)).optional()?;
    let name = existing.unwrap_or_else(|| {
        format!(
            "global-{global}-{member}-{}",
            &uuid::Uuid::new_v4().simple().to_string()[..8]
        )
    });
    let mut document = template.clone();
    document["CacheParameterGroupName"] = json!(name);
    document["ARN"] = json!(arn(ctx, "parametergroup", &name));
    document["IsGlobal"] = json!(true);
    let custom = template["Local"]["GlobalCustom"]
        .as_bool()
        .unwrap_or_else(|| {
            !template["CacheParameterGroupName"]
                .as_str()
                .is_some_and(|name| name.starts_with("default."))
        });
    document["Local"] =
        json!({"GlobalParameters":global,"GlobalMember":member,"GlobalCustom":custom});
    save(db, ctx, "parametergroup", &name, &document)?;
    Ok(name)
}
pub(super) fn bind(
    db: &Connection,
    ctx: &Context,
    global: &str,
    group: &Value,
    template: &Value,
) -> Result<String, Error> {
    let name = copy(
        db,
        ctx,
        global,
        required(group, "ReplicationGroupId")?,
        template,
    )?;
    for cluster in super::super::replication::cluster_names(group)? {
        let mut cluster = load(db, ctx, "cluster", &cluster)?;
        cluster["CacheParameterGroup"]["CacheParameterGroupName"] = json!(name);
        cluster["CacheParameterGroup"]["ParameterApplyStatus"] = json!("applying");
        save(
            db,
            ctx,
            "cluster",
            required(&cluster, "CacheClusterId")?,
            &cluster,
        )?;
    }
    Ok(name)
}
pub(in crate::elasticache) fn inherit(
    db: &Connection,
    ctx: &Context,
    input: &Value,
) -> Result<Value, Error> {
    let mut input = input.clone();
    if let Some(id) = text(&input, "GlobalReplicationGroupId") {
        let (_, global) = find(db, ctx, id)?;
        let (owner, group) = primary(db, &global, ctx)?;
        let source = template(db, &owner, &group)?;
        input["CacheParameterGroupName"] = json!(copy(
            db,
            ctx,
            id,
            required(&input, "ReplicationGroupId")?,
            &source
        )?);
    }
    Ok(input)
}
pub(in crate::elasticache) fn changed(
    db: &Connection,
    ctx: &Context,
    document: &Value,
) -> Result<(), Error> {
    let Some(global) = text(&document["Local"], "GlobalParameters") else {
        return Ok(());
    };
    find(db, ctx, global)?;
    for group in members(db, ctx, global)? {
        bind(db, &context(&group)?, global, &group, document)?;
    }
    Ok(())
}
pub(super) fn detach(db: &Connection, ctx: &Context, group: &Value) -> Result<(), Error> {
    let mut document = template(db, ctx, group)?;
    if document["Local"].get("GlobalParameters").is_some() {
        document["Local"]
            .as_object_mut()
            .unwrap()
            .remove("GlobalParameters");
        document["IsGlobal"] = json!(false);
        save(
            db,
            ctx,
            "parametergroup",
            required(&document, "CacheParameterGroupName")?,
            &document,
        )?;
    }
    Ok(())
}

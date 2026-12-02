use super::*;

pub(super) fn resolve(
    db: &Connection,
    ctx: &Context,
    resource_arn: &str,
    aliases: bool,
) -> Result<(Value, Option<String>, Option<String>), Error> {
    let selected = resource(ctx, resource_arn, "stateMachine")?;
    let (n, qualifier) = selected
        .split_once(':')
        .map_or((selected, None), |(n, q)| (n, Some(q)));
    let doc = machine(db, ctx, n)?;
    let Some(qualifier) = qualifier else {
        return Ok((doc, None, None));
    };
    if let Ok(version) = qualifier.parse::<u32>() {
        let raw:String=db.query_row("SELECT document FROM stepfunctions_versions WHERE account=?1 AND region=?2 AND name=?3 AND version=?4",params![ctx.account,ctx.region,n,version],|r|r.get(0)).optional()?.ok_or_else(||Error::new("StateMachineDoesNotExist","State machine version does not exist"))?;
        return Ok((serde_json::from_str(&raw)?, Some(resource_arn.into()), None));
    }
    if !aliases {
        return Err(Error::new(
            "InvalidArn",
            "This operation does not accept a state machine alias",
        ));
    }
    let alias = alias(db, ctx, n, qualifier)?;
    let draw = (uuid::Uuid::new_v4().as_u128() % 100) as u64;
    let mut cumulative = 0;
    for choice in alias["routingConfiguration"].as_array().expect("routing") {
        cumulative += choice["weight"].as_u64().expect("weight");
        if draw < cumulative {
            let (doc, version, _) =
                resolve(db, ctx, required(choice, "stateMachineVersionArn")?, false)?;
            return Ok((doc, version, Some(resource_arn.into())));
        }
    }
    Err(Error::internal("Invalid alias routing weights"))
}
fn alias(db: &Connection, ctx: &Context, n: &str, selected: &str) -> Result<Value, Error> {
    let raw:String=db.query_row("SELECT document FROM stepfunctions_aliases WHERE account=?1 AND region=?2 AND name=?3 AND alias=?4",params![ctx.account,ctx.region,n,selected],|r|r.get(0)).optional()?.ok_or_else(||Error::new("ResourceNotFound","State machine alias does not exist"))?;
    Ok(serde_json::from_str(&raw)?)
}
fn description(input: &Value, key: &str) -> Result<Option<Value>, Error> {
    input
        .get(key)
        .map(|v| {
            v.as_str()
                .filter(|v| v.chars().count() <= 256)
                .map(|v| json!(v))
                .ok_or_else(|| invalid("Description exceeds 256 characters"))
        })
        .transpose()
}
pub(super) fn maybe_publish(
    db: &Connection,
    ctx: &Context,
    input: &Value,
    doc: &mut Value,
    result: &mut Value,
) -> Result<(), Error> {
    let publish = input
        .get("publish")
        .map(|v| {
            v.as_bool()
                .ok_or_else(|| invalid("publish must be a boolean"))
        })
        .transpose()?
        .unwrap_or(false);
    if !publish && input.get("versionDescription").is_some() {
        return Err(invalid("versionDescription requires publish=true"));
    }
    if publish {
        let version = publish_version(db, ctx, doc, description(input, "versionDescription")?)?;
        result["stateMachineVersionArn"] = version["stateMachineArn"].clone();
    }
    Ok(())
}
fn publish_version(
    db: &Connection,
    ctx: &Context,
    doc: &mut Value,
    description: Option<Value>,
) -> Result<Value, Error> {
    let n = required(doc, "name")?.to_owned();
    let previous:Option<String>=db.query_row("SELECT document FROM stepfunctions_versions WHERE account=?1 AND region=?2 AND name=?3 ORDER BY version DESC LIMIT 1",params![ctx.account,ctx.region,n],|r|r.get(0)).optional()?;
    if let Some(previous) = previous {
        let previous: Value = serde_json::from_str(&previous)?;
        if previous["revisionId"] == doc["revisionId"] {
            return Ok(previous);
        }
    }
    let number = doc["versionCount"].as_i64().unwrap_or(0) + 1;
    doc["versionCount"] = json!(number);
    save(db, ctx, doc)?;
    let mut version = public(doc.clone());
    if let Some(default) = doc.get("defaultLogging") {
        version["defaultLogging"] = default.clone();
    }
    version["stateMachineArn"] = json!(format!("{}:{number}", required(doc, "stateMachineArn")?));
    version["creationDate"] = json!(now());
    if let Some(description) = description {
        version["description"] = description;
    }
    db.execute("INSERT INTO stepfunctions_versions(account,region,name,version,document) VALUES(?1,?2,?3,?4,?5)",params![ctx.account,ctx.region,n,number,version.to_string()])?;
    Ok(version)
}
fn routing(db: &Connection, ctx: &Context, input: &Value) -> Result<(String, Value), Error> {
    let choices = input
        .as_array()
        .filter(|v| !v.is_empty() && v.len() <= 2)
        .ok_or_else(|| invalid("An alias routes to one or two versions"))?;
    let mut machine_name = None;
    let mut sum = 0;
    let mut seen = std::collections::BTreeSet::new();
    for choice in choices {
        let resource_arn = required(choice, "stateMachineVersionArn")?;
        let (doc, version, _) = resolve(db, ctx, resource_arn, false)?;
        if version.is_none() || !seen.insert(resource_arn) {
            return Err(invalid("Routing requires distinct state machine versions"));
        }
        let n = required(&doc, "name")?;
        if machine_name.as_ref().is_some_and(|v| v != n) {
            return Err(invalid("Alias versions must belong to one state machine"));
        }
        machine_name = Some(n.to_owned());
        sum += choice["weight"]
            .as_u64()
            .filter(|v| *v <= 100)
            .ok_or_else(|| invalid("Invalid routing weight"))?;
    }
    if sum != 100 {
        return Err(invalid("Routing weights must total 100"));
    }
    Ok((machine_name.expect("routing"), input.clone()))
}
pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    match action {
        "PublishStateMachineVersion" => {
            let n = resource(ctx, required(input, "stateMachineArn")?, "stateMachine")?;
            let mut doc = machine(db, ctx, n)?;
            if input
                .get("revisionId")
                .is_some_and(|v| v != &doc["revisionId"])
            {
                return Err(Error::new(
                    "ConflictException",
                    "State machine revision changed",
                ));
            }
            let version = publish_version(db, ctx, &mut doc, description(input, "description")?)?;
            Ok(
                json!({"stateMachineVersionArn":version["stateMachineArn"],"creationDate":version["creationDate"]}),
            )
        }
        "DeleteStateMachineVersion" => {
            let selected = resource(
                ctx,
                required(input, "stateMachineVersionArn")?,
                "stateMachine",
            )?;
            let (n, version) = selected
                .split_once(':')
                .ok_or_else(|| invalid("A version ARN is required"))?;
            let version: u32 = version
                .parse()
                .map_err(|_| invalid("A version ARN is required"))?;
            let in_use:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM stepfunctions_aliases a, json_each(a.document,'$.routingConfiguration') r WHERE a.account=?1 AND a.region=?2 AND a.name=?3 AND json_extract(r.value,'$.stateMachineVersionArn')=?4)",params![ctx.account,ctx.region,n,input["stateMachineVersionArn"].as_str()],|r|r.get(0))?;
            if in_use {
                return Err(Error::new(
                    "ConflictException",
                    "A state machine alias references this version",
                ));
            }
            db.execute("DELETE FROM stepfunctions_versions WHERE account=?1 AND region=?2 AND name=?3 AND version=?4",params![ctx.account,ctx.region,n,version])?;
            Ok(json!({}))
        }
        "ListStateMachineVersions" | "ListStateMachineAliases" => {
            let n = resource(ctx, required(input, "stateMachineArn")?, "stateMachine")?;
            machine(db, ctx, n)?;
            let (table, order, field, key) = if action == "ListStateMachineVersions" {
                (
                    "stepfunctions_versions",
                    "version DESC",
                    "stateMachineVersions",
                    "stateMachineVersionArn",
                )
            } else {
                (
                    "stepfunctions_aliases",
                    "alias",
                    "stateMachineAliases",
                    "stateMachineAliasArn",
                )
            };
            let mut stmt=db.prepare(&format!("SELECT document FROM {table} WHERE account=?1 AND region=?2 AND name=?3 ORDER BY {order}"))?;
            let mut values = Vec::new();
            for raw in stmt.query_map(params![ctx.account, ctx.region, n], |r| {
                r.get::<_, String>(0)
            })? {
                let doc: Value = serde_json::from_str(&raw?)?;
                values.push(json!({key:doc[if action=="ListStateMachineVersions"{"stateMachineArn"}else{"stateMachineAliasArn"}],"creationDate":doc["creationDate"]}));
            }
            page(ctx, action, input, values, field)
        }
        "CreateStateMachineAlias" => {
            let selected = required(input, "name")?;
            name(selected)?;
            if selected.bytes().all(|b| b.is_ascii_digit()) {
                return Err(invalid("Alias names cannot be numeric"));
            }
            let (n, routes) = routing(db, ctx, &input["routingConfiguration"])?;
            let desc = description(input, "description")?;
            let old = match alias(db, ctx, &n, selected) {
                Ok(old) => Some(old),
                Err(e) if e.code == "ResourceNotFound" => None,
                Err(e) => return Err(e),
            };
            if let Some(old) = old {
                if old["routingConfiguration"] != routes || old.get("description") != desc.as_ref()
                {
                    return Err(Error::new(
                        "ConflictException",
                        "Alias already exists with different settings",
                    ));
                }
                return Ok(
                    json!({"stateMachineAliasArn":old["stateMachineAliasArn"],"creationDate":old["creationDate"]}),
                );
            }
            let mut doc = json!({"stateMachineAliasArn":arn(ctx,"stateMachine",&format!("{n}:{selected}")),"name":selected,"creationDate":now(),"updateDate":now(),"routingConfiguration":routes});
            if let Some(desc) = desc {
                doc["description"] = desc;
            }
            db.execute("INSERT INTO stepfunctions_aliases(account,region,name,alias,document) VALUES(?1,?2,?3,?4,?5)",params![ctx.account,ctx.region,n,selected,doc.to_string()])?;
            Ok(
                json!({"stateMachineAliasArn":doc["stateMachineAliasArn"],"creationDate":doc["creationDate"]}),
            )
        }
        _ => {
            let selected = resource(
                ctx,
                required(input, "stateMachineAliasArn")?,
                "stateMachine",
            )?;
            let (n, selected) = selected
                .split_once(':')
                .ok_or_else(|| invalid("An alias ARN is required"))?;
            if action == "DeleteStateMachineAlias" {
                db.execute("DELETE FROM stepfunctions_aliases WHERE account=?1 AND region=?2 AND name=?3 AND alias=?4",params![ctx.account,ctx.region,n,selected])?;
                return Ok(json!({}));
            }
            let mut doc = alias(db, ctx, n, selected)?;
            if action == "DescribeStateMachineAlias" {
                return Ok(doc);
            }
            if let Some(routes) = input.get("routingConfiguration") {
                let (target, routes) = routing(db, ctx, routes)?;
                if target != n {
                    return Err(invalid("Alias cannot change state machines"));
                }
                doc["routingConfiguration"] = routes;
            }
            if let Some(desc) = description(input, "description")? {
                doc["description"] = desc;
            }
            doc["updateDate"] = json!(now());
            db.execute("UPDATE stepfunctions_aliases SET document=?5 WHERE account=?1 AND region=?2 AND name=?3 AND alias=?4",params![ctx.account,ctx.region,n,selected,doc.to_string()])?;
            Ok(json!({"updateDate":doc["updateDate"]}))
        }
    }
}

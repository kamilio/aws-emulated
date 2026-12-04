//! Bind account subscriptions once, then use the existing group delivery queue.
use super::*;

const KIND: &str = "SUBSCRIPTION_FILTER_POLICY";

#[derive(PartialEq)]
pub(in crate::logs) struct Prepared {
    previous: Option<(String, Option<String>)>,
    config: Option<Value>,
    resolved: Option<(String, String, bool)>,
    remote: bool,
}
fn saved(
    db: &Connection,
    ctx: &Context,
    name: &str,
) -> Result<Option<(String, Option<String>)>, Error> {
    Ok(db.query_row("SELECT document,subscription FROM logs_account_policies WHERE account=?1 AND region=?2 AND kind=?3 AND name=?4",
        params![ctx.account,ctx.region,KIND,name], |r|Ok((r.get(0)?,r.get(1)?))).optional()?)
}
fn old_binding(previous: &Option<(String, Option<String>)>) -> Result<Value, Error> {
    Ok(serde_json::from_str(
        previous
            .as_ref()
            .and_then(|v| v.1.as_deref())
            .unwrap_or("{}"),
    )?)
}
fn local(kind: &str) -> bool {
    match kind {
        "kinesis" => cfg!(feature = "kinesis"),
        "firehose" => cfg!(feature = "firehose"),
        "lambda" => cfg!(feature = "lambda"),
        _ => false,
    }
}
fn excluded(input: &Value) -> Result<Vec<String>, Error> {
    let Some(selection) = input["selectionCriteria"]
        .as_str()
        .filter(|v| !account_policies::blank(v))
    else {
        return Ok(Vec::new());
    };
    let (start, end) = selection
        .find('[')
        .zip(selection.rfind(']'))
        .filter(|(a, b)| a < b)
        .ok_or_else(|| {
            invalid("Subscription filter selectionCriteria must use LogGroupName NOT IN [...].")
        })?;
    let values: Vec<String> = serde_json::from_str(&selection[start..=end]).map_err(|_| {
        invalid(
            "An active subscription policy requires a JSON string array of excluded log groups.",
        )
    })?;
    for value in &values {
        valid_group(value)?;
    }
    Ok(values)
}
fn prepare(
    db: &Connection,
    ctx: &Context,
    input: &Value,
    discovery: bool,
) -> Result<Prepared, Error> {
    let name = required(input, "policyName")?;
    let previous = saved(db, ctx, name)?;
    let old = old_binding(&previous)?;
    let raw = required(input, "policyDocument")?;
    let parsed: Value = serde_json::from_str(raw)
        .map_err(|_| invalid("policyDocument must contain valid JSON."))?;
    // Floci accepts arbitrary object documents, including {}. No destination means no forwarding.
    let Some(destination) = parsed.get("DestinationArn") else {
        return Ok(Prepared {
            previous,
            config: None,
            resolved: None,
            remote: false,
        });
    };
    let destination = destination
        .as_str()
        .filter(|v| !v.is_empty())
        .ok_or_else(|| invalid("DestinationArn must be a non-empty string."))?;
    let pattern = optional(&parsed, "FilterPattern")?.unwrap_or("");
    filter::Pattern::parse(pattern)?;
    excluded(input)?;
    // Account-wide selection can include future groups, so the grant must cover the account's groups.
    let resolved = destinations::resolve(db, ctx, destination, "*")?;
    let physical = resolved
        .as_ref()
        .map(|v| v.1.as_str())
        .unwrap_or(destination);
    let target_ctx = if resolved.is_some() {
        delivery_context(ctx.clone(), physical)
    } else {
        ctx.clone()
    };
    let (kind, _) = target(&target_ctx, physical)?;
    let distribution = optional(&parsed, "Distribution")?.unwrap_or("ByLogStream");
    if !matches!(distribution, "Random" | "ByLogStream")
        || (distribution == "Random" && kind != "kinesis")
    {
        return Err(invalid("Invalid subscription policy Distribution."));
    }
    let role = optional(&parsed, "RoleArn")?;
    let prefix = format!("arn:{}:iam::{}:role/", ctx.partition(), ctx.account);
    if role.is_some_and(|v| !v.starts_with(&prefix) || v.len() <= prefix.len())
        || (resolved.is_none() && kind != "lambda" && role.is_none())
    {
        return Err(invalid(
            "A local account RoleArn is required for stream destinations.",
        ));
    }
    let remote = resolved.as_ref().map(|v| v.2).unwrap_or_else(|| {
        if old["config"]["destinationArn"] == destination {
            old["remote"].as_bool().unwrap_or(false)
        } else {
            discovery && !local(kind)
        }
    });
    let mut config = json!({"filterName":name,"filterPattern":pattern,"destinationArn":destination,"distribution":distribution});
    if let Some(role) = role {
        config["roleArn"] = json!(role);
    }
    Ok(Prepared {
        previous,
        config: Some(config),
        resolved,
        remote,
    })
}
fn physical(prepared: &Prepared) -> Option<&str> {
    prepared
        .resolved
        .as_ref()
        .map(|v| v.1.as_str())
        .or_else(|| {
            prepared
                .config
                .as_ref()
                .and_then(|v| v["destinationArn"].as_str())
        })
}

pub(in crate::logs) fn bind(
    db: &Connection,
    ctx: &Context,
    input: &Value,
    prepared: Option<&Prepared>,
) -> Result<Value, Error> {
    let current = prepare(db, ctx, input, prepared.is_some_and(|v| v.remote))?;
    if prepared.is_some_and(|v| *v != current) {
        return Err(Error::new(
            "OperationAbortedException",
            "Account policy or destination changed during validation; retry the request.",
        ));
    }
    if let Some(physical) = physical(&current) {
        if current.remote {
            if prepared.is_none() {
                return Err(Error::new(
                    "ServiceDisabled",
                    "Account subscription requires service discovery",
                ));
            }
        } else {
            let target_ctx = if current.resolved.is_some() {
                delivery_context(ctx.clone(), physical)
            } else {
                ctx.clone()
            };
            validate_destination(db, &target_ctx, physical)?;
        }
    }
    let old = old_binding(&current.previous)?;
    let id = old["id"]
        .as_str()
        .map(str::to_owned)
        .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
    let revision = uuid::Uuid::new_v4().to_string();
    let destination_id = current.resolved.as_ref().map(|v| v.0.as_str());
    let binding = json!({"id":id,"revision":revision,"config":current.config,"remote":current.remote,"destinationId":destination_id});
    if let Some(config) = &current.config {
        // Keep immutable queued batches. New failures cannot suspend this replacement revision.
        db.execute("UPDATE logs_subscription_filters SET document=?2,remote=?3,revision=?4,destination_id=?5,disabled_until=0,last_error=NULL WHERE name=?1 AND group_id IN(SELECT id FROM logs_groups WHERE account=?6 AND region=?7)",
            params![format!(":account:{id}"),config.to_string(),current.remote,revision,destination_id,ctx.account,ctx.region])?;
    }
    Ok(binding)
}

pub(in crate::logs) fn remove(
    db: &Connection,
    ctx: &Context,
    kind: &str,
    name: &str,
) -> Result<(), Error> {
    if kind == KIND {
        let old = old_binding(&saved(db, ctx, name)?)?;
        if let Some(id) = old["id"].as_str() {
            db.execute("DELETE FROM logs_subscription_filters WHERE name=?1 AND group_id IN(SELECT id FROM logs_groups WHERE account=?2 AND region=?3)",params![format!(":account:{id}"),ctx.account,ctx.region])?;
        }
    }
    Ok(())
}

pub(super) fn materialize(
    db: &Connection,
    ctx: &Context,
    group: &str,
    name: &str,
) -> Result<Option<String>, Error> {
    let row:Option<(String,String)>=db.query_row("SELECT document,subscription FROM logs_account_policies WHERE account=?1 AND region=?2 AND kind=?3 AND subscription IS NOT NULL",
        params![ctx.account,ctx.region,KIND],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    let Some((policy, binding)) = row else {
        return Ok(None);
    };
    let binding: Value = serde_json::from_str(&binding)?;
    if binding["config"].is_null() {
        return Ok(None);
    }
    let policy: Value = serde_json::from_str(&policy)?;
    if excluded(&policy)?.iter().any(|v| v == name) {
        return Ok(None);
    }
    let destination_id = binding["destinationId"].as_str();
    let remote = if let Some(id) = destination_id {
        let owner: Option<bool> = db
            .query_row(
                "SELECT remote FROM logs_destinations WHERE id=?1",
                [id],
                |r| r.get(0),
            )
            .optional()?;
        let Some(remote) = owner else {
            return Ok(None);
        };
        remote
    } else {
        binding["remote"].as_bool().unwrap_or(false)
    };
    let key = format!(":account:{}", required(&binding, "id")?);
    db.execute("INSERT OR IGNORE INTO logs_subscription_filters(group_id,name,document,remote,revision,destination_id) VALUES(?1,?2,?3,?4,?5,?6)",
        params![group,key,binding["config"].to_string(),remote,required(&binding,"revision")?,destination_id])?;
    Ok(Some(key))
}

#[cfg(feature = "discovery")]
pub(in crate::logs) async fn put_discovered(
    store: &Store,
    services: Option<&crate::discovery::Discovery>,
    ctx: &Context,
    input: &Value,
) -> Result<Value, Error> {
    let prepared = {
        let mut db = store.lock()?;
        authorization::check(&db, ctx, "PutAccountPolicy", input)?;
        let prepared = prepare(&db, ctx, input, services.is_some())?;
        if !prepared.remote {
            let tx = db.transaction()?;
            let value = account_policies::handle_bound(
                &tx,
                ctx,
                "PutAccountPolicy",
                input,
                Some(&prepared),
            )?;
            tx.commit()?;
            return Ok(value);
        }
        prepared
    };
    if let Some(physical) = physical(&prepared) {
        let target_ctx = if prepared.resolved.is_some() {
            delivery_context(ctx.clone(), physical)
        } else {
            ctx.clone()
        };
        discovered::validate(
            services.ok_or_else(|| {
                Error::new(
                    "ServiceDisabled",
                    "Account subscription requires service discovery",
                )
            })?,
            &target_ctx,
            physical,
        )
        .await?;
    }
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    authorization::check(&tx, ctx, "PutAccountPolicy", input)?;
    let value =
        account_policies::handle_bound(&tx, ctx, "PutAccountPolicy", input, Some(&prepared))?;
    tx.commit()?;
    Ok(value)
}

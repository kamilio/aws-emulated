//! Simulated agent release rollout. No host software is installed or restarted.
use super::*;

// https://github.com/aws/amazon-ecs-agent/releases/tag/v1.108.3
const RELEASE: &str = "1.108.3";
const PHASE_SECONDS: f64 = 0.75;

fn version(value: &str) -> Option<[u32; 3]> {
    let mut parts = value.strip_prefix('v').unwrap_or(value).split('.');
    let numbers = [
        parts.next()?.parse().ok()?,
        parts.next()?.parse().ok()?,
        parts.next()?.parse().ok()?,
    ];
    parts.next().is_none().then_some(numbers)
}

fn transition(
    db: &Connection,
    ctx: &Context,
    cluster: &str,
    doc: &mut Value,
    status: &str,
) -> Result<(), Error> {
    doc["agentUpdateStatus"] = json!(status);
    doc["version"] = json!(doc["version"].as_u64().unwrap_or_default() + 1);
    save(db, ctx, doc)?;
    let mut event = doc.clone();
    event["clusterArn"] = json!(cluster);
    state_changes::state_event(db, ctx, event, false)
}

pub(super) fn start(
    db: &Connection,
    ctx: &Context,
    cluster: &str,
    reference: &str,
) -> Result<Value, Error> {
    let mut doc = load(db, ctx, cluster, reference)?.ok_or_else(missing)?;
    if doc["agentConnected"] != true
        || doc["status"] == "INACTIVE"
        || doc["attributes"].as_array().is_some_and(|attrs| {
            attrs.iter().any(|a| {
                a["name"] == "ecs.os-type"
                    && a["value"]
                        .as_str()
                        .is_some_and(|os| os.eq_ignore_ascii_case("windows"))
            })
        })
    {
        return Err(Error::new(
            "ClientException",
            "Agent update requires a connected Linux container instance",
        ));
    }
    let current = doc["versionInfo"]["agentVersion"]
        .as_str()
        .and_then(version)
        .ok_or_else(|| {
            Error::new(
                "MissingVersionException",
                "No valid agent version was registered",
            )
        })?;
    if current >= version(RELEASE).unwrap() {
        return Err(Error::new(
            "NoUpdateAvailableException",
            "No newer local agent release is available",
        ));
    }
    if db.execute("INSERT INTO ecs_agent_updates(account,region,arn,due) VALUES(?1,?2,?3,?4) ON CONFLICT DO NOTHING",
        params![ctx.account,ctx.region,required(&doc,"containerInstanceArn")?,now()+PHASE_SECONDS])?==0 {
        return Err(Error::new("UpdateInProgressException","An agent update is already in progress"));
    }
    transition(db, ctx, cluster, &mut doc, "PENDING")?;
    Ok(json!({"containerInstance":doc}))
}

pub(super) fn cancel(db: &Connection, ctx: &Context, doc: &mut Value) -> Result<(), Error> {
    if db.execute(
        "DELETE FROM ecs_agent_updates WHERE account=?1 AND region=?2 AND arn=?3",
        params![
            ctx.account,
            ctx.region,
            required(doc, "containerInstanceArn")?
        ],
    )? != 0
    {
        doc["agentUpdateStatus"] = json!("FAILED");
    }
    Ok(())
}

pub(in crate::ecs) fn advance(store: &Store) -> Result<(), Error> {
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let stamp = now();
    let jobs = {
        let mut stmt=tx.prepare_cached("SELECT account,region,arn,cluster FROM ecs_agent_updates JOIN ecs_container_instances USING(account,region,arn) WHERE due<=?1")?;
        stmt.query_map([stamp], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    for (account, region, arn, cluster) in jobs {
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            access_key: String::new(),
            identity: None,
        };
        let mut doc = load(&tx, &ctx, &cluster, &arn)?.ok_or_else(missing)?;
        let status = match doc["agentUpdateStatus"].as_str() {
            Some("PENDING") => "STAGING",
            Some("STAGING") => "STAGED",
            Some("STAGED") => "UPDATING",
            _ => "UPDATED",
        };
        if status == "UPDATED" {
            let info = &mut doc["versionInfo"];
            if info["agentVersion"].as_str().and_then(version) < version(RELEASE) {
                info["agentVersion"] = json!(RELEASE);
                info.as_object_mut().unwrap().remove("agentHash");
            }
            tx.execute(
                "DELETE FROM ecs_agent_updates WHERE account=?1 AND region=?2 AND arn=?3",
                params![ctx.account, ctx.region, arn],
            )?;
        } else {
            tx.execute(
                "UPDATE ecs_agent_updates SET due=due+?4 WHERE account=?1 AND region=?2 AND arn=?3",
                params![ctx.account, ctx.region, arn, PHASE_SECONDS],
            )?;
        }
        transition(&tx, &ctx, &cluster, &mut doc, status)?;
    }
    tx.commit()?;
    Ok(())
}

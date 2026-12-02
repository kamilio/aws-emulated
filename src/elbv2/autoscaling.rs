//! Durable target-group ownership for independently running Auto Scaling.
use super::*;
use rusqlite::OptionalExtension;
use std::collections::BTreeMap;

fn ids(value: &Value) -> Result<BTreeSet<String>, Error> {
    value
        .as_array()
        .ok_or_else(|| invalid("Expected target list"))?
        .iter()
        .map(|v| {
            v.as_str()
                .filter(|v| !v.is_empty())
                .map(str::to_owned)
                .ok_or_else(|| invalid("Invalid target identifier"))
        })
        .collect()
}
fn binding(db: &Connection, ctx: &Context, input: &Value) -> Result<Option<(Value, bool)>, Error> {
    let row: Option<(String, String, bool)> = db.query_row(
        "SELECT owner,request,released FROM elbv2_autoscaling_references WHERE account=?1 AND region=?2 AND token=?3",
        params![ctx.account, ctx.region, required(input,"token")?],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?))).optional()?;
    row.map(|(owner, request, released)| {
        if input["owner"] != owner {
            return Err(invalid(
                "Target reference belongs to another Auto Scaling group",
            ));
        }
        Ok((serde_json::from_str(&request)?, released))
    })
    .transpose()
}
fn active(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    match binding(db, ctx, input)? {
        Some((request, false)) => Ok(request),
        _ => Err(invalid(
            "Auto Scaling target reference is unavailable or released",
        )),
    }
}
fn registrations(db: &Connection, ctx: &Context, owner: &str) -> Result<Value, Error> {
    let raw: Option<String> = db.query_row(
        "SELECT targets FROM elbv2_autoscaling_updates WHERE account=?1 AND region=?2 AND owner=?3",
        params![ctx.account,ctx.region,owner], |r| r.get(0)).optional()?;
    raw.map(|v| serde_json::from_str(&v).map_err(Into::into))
        .unwrap_or_else(|| Ok(json!({})))
}
fn snapshot(db: &Connection, ctx: &Context, request: &Value) -> Result<Value, Error> {
    let attached = ids(&request["groups"])?;
    let previous = registrations(db, ctx, required(request, "owner")?)?;
    let mut groups = serde_json::Map::new();
    for arn in attached.iter().chain(
        previous
            .as_object()
            .into_iter()
            .flatten()
            .map(|(arn, _)| arn),
    ) {
        match load(db, ctx, "targetgroup", arn) {
            Ok((group, private)) => {
                groups.insert(
                    arn.clone(),
                    json!({"group":group,"targets":private["targets"]}),
                );
            }
            Err(e) if e.code == "TargetGroupNotFound" && !attached.contains(arn) => {}
            Err(e) => return Err(e),
        }
    }
    Ok(json!({"owner":request["owner"],"token":request["token"],"groups":groups}))
}
fn deregister(
    db: &Connection,
    ctx: &Context,
    arn: &str,
    targets: &BTreeSet<String>,
) -> Result<(), Error> {
    if targets.is_empty() {
        return Ok(());
    }
    match aws_mock::elbv2_catalog::targets(
        db,
        ctx,
        "DeregisterTargets",
        &json!({"TargetGroupArn":arn,"Targets":targets.iter().map(|id| json!({"Id":id})).collect::<Vec<_>>()}),
    ) {
        Err(e) if e.code == "TargetGroupNotFound" => Ok(()),
        result => result.map(|_| ()),
    }
}
fn replay(
    db: &Connection,
    ctx: &Context,
    input: &Value,
    revision: i64,
) -> Result<Option<Value>, Error> {
    active(db, ctx, input)?;
    let row: Option<(i64,String,String)> = db.query_row(
        "SELECT revision,request,response FROM elbv2_autoscaling_updates WHERE account=?1 AND region=?2 AND owner=?3",
        params![ctx.account,ctx.region,required(input,"owner")?], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
    if let Some((saved, request, response)) = row {
        if revision < saved {
            return Err(Error::new(
                "ResourceContention",
                "Auto Scaling target update was superseded",
            ));
        }
        if revision == saved {
            if serde_json::from_str::<Value>(&request)? != *input {
                return Err(Error::new(
                    "IdempotentParameterMismatch",
                    "Target revision has different parameters",
                ));
            }
            return Ok(Some(serde_json::from_str(&response)?));
        }
    }
    Ok(None)
}

pub(crate) async fn handle(
    app: &Arc<App>,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let owner = required(input, "owner")?;
    let token = required(input, "token")?;
    let prefix = format!(
        "arn:{}:autoscaling:{}:{}:autoScalingGroup:",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    if !owner.strip_prefix(&prefix).is_some_and(|s| {
        s.split_once(":autoScalingGroupName/")
            .is_some_and(|(id, name)| uuid::Uuid::parse_str(id).is_ok() && !name.is_empty())
    }) {
        return Err(invalid(
            "Auto Scaling owner must match caller account and region",
        ));
    }
    if token.len() != 32 || !token.bytes().all(|c| c.is_ascii_hexdigit()) {
        return Err(invalid("Invalid Auto Scaling target reference token"));
    }
    let _operation = app.load_balancers.network_operations.lock().await;
    if action == "SyncAutoScalingTargets" {
        let revision = input["revision"]
            .as_i64()
            .filter(|n| *n > 0)
            .ok_or_else(|| invalid("Invalid target revision"))?;
        let desired = input["targets"]
            .as_object()
            .ok_or_else(|| invalid("Expected target registrations"))?;
        let request = {
            let db = app.store.lock()?;
            if let Some(response) = replay(&db, ctx, input, revision)? {
                return Ok(response);
            }
            active(&db, ctx, input)?
        };
        let allowed = ids(&request["groups"])?;
        let mut proofs = BTreeMap::new();
        for (arn, targets) in desired {
            if !allowed.contains(arn) {
                return Err(invalid("Target group is outside the acquired reference"));
            }
            let targets = ids(targets)?;
            if !targets.is_empty() {
                let args = json!({"TargetGroupArn":arn,"Targets":targets.iter().map(|id| json!({"Id":id})).collect::<Vec<_>>()});
                proofs.insert(
                    arn,
                    network_catalog::prepare(app, ctx, "RegisterTargets", &args).await?,
                );
            }
        }
        let mut db = app.store.lock()?;
        let tx = db.transaction()?;
        let before = registrations(&tx, ctx, owner)?;
        for arn in before
            .as_object()
            .into_iter()
            .flatten()
            .map(|(arn, _)| arn)
            .chain(desired.keys())
            .collect::<BTreeSet<_>>()
        {
            let old = before.get(arn).map(ids).transpose()?.unwrap_or_default();
            let new = desired.get(arn).map(ids).transpose()?.unwrap_or_default();
            deregister(&tx, ctx, arn, &old.difference(&new).cloned().collect())?;
            if !new.is_empty() {
                aws_mock::elbv2_catalog::targets_checked(
                    &tx,
                    ctx,
                    "RegisterTargets",
                    &json!({"TargetGroupArn":arn,"Targets":new.iter().map(|id| json!({"Id":id})).collect::<Vec<_>>()}),
                    &proofs[arn]["targets"],
                )?;
            }
        }
        // Retain emptied groups until later reads can observe their drain deadlines.
        let mut tracked = before;
        for targets in tracked.as_object_mut().expect("registrations").values_mut() {
            *targets = json!([]);
        }
        for (arn, targets) in desired {
            tracked[arn] = targets.clone();
        }
        tx.execute("INSERT INTO elbv2_autoscaling_updates(account,region,owner,revision,request,response,targets) VALUES(?1,?2,?3,?4,?5,'{}',?6) ON CONFLICT(account,region,owner) DO UPDATE SET revision=excluded.revision,request=excluded.request,targets=excluded.targets",
            params![ctx.account,ctx.region,owner,revision,input.to_string(),tracked.to_string()])?;
        let response = snapshot(&tx, ctx, &request)?;
        tx.execute("UPDATE elbv2_autoscaling_updates SET response=?4 WHERE account=?1 AND region=?2 AND owner=?3",
            params![ctx.account,ctx.region,owner,response.to_string()])?;
        tx.commit()?;
        return Ok(response);
    }
    let mut db = app.store.lock()?;
    let tx = db.transaction()?;
    let previous = binding(&tx, ctx, input)?;
    if action == "ReleaseAutoScalingTargets" {
        tx.execute("INSERT INTO elbv2_autoscaling_references(account,region,token,owner,request,released) VALUES(?1,?2,?3,?4,'null',1) ON CONFLICT(account,region,token) DO UPDATE SET released=1",
            params![ctx.account,ctx.region,token,owner])?;
        let covered = {
            let mut statement = tx.prepare("SELECT request FROM elbv2_autoscaling_references WHERE account=?1 AND region=?2 AND owner=?3 AND released=0")?;
            let requests = statement
                .query_map(params![ctx.account, ctx.region, owner], |r| {
                    r.get::<_, String>(0)
                })?
                .collect::<Result<Vec<_>, _>>()?;
            let mut covered = BTreeSet::new();
            for request in requests {
                covered.extend(ids(&serde_json::from_str::<Value>(&request)?["groups"])?);
            }
            covered
        };
        let mut targets = registrations(&tx, ctx, owner)?;
        for (arn, members) in targets.as_object_mut().expect("registrations") {
            if !covered.contains(arn) {
                deregister(&tx, ctx, arn, &ids(members)?)?;
                *members = json!([]);
            }
        }
        tx.execute("UPDATE elbv2_autoscaling_updates SET targets=?4 WHERE account=?1 AND region=?2 AND owner=?3",
            params![ctx.account,ctx.region,owner,targets.to_string()])?;
        tx.commit()?;
        return Ok(json!({}));
    }
    if !matches!(
        action,
        "AcquireAutoScalingTargets" | "GetAutoScalingTargets"
    ) {
        return Err(Error::unsupported(action));
    }
    if let Some((request, released)) = previous {
        if released {
            return Err(invalid("Auto Scaling target reference has been released"));
        }
        if action == "AcquireAutoScalingTargets" && request != *input {
            return Err(Error::new(
                "IdempotentParameterMismatch",
                "Target reference has different parameters",
            ));
        }
        return snapshot(&tx, ctx, &request);
    }
    if action == "GetAutoScalingTargets" {
        return Err(invalid("Auto Scaling target reference is unavailable"));
    }
    let groups = ids(&input["groups"])?;
    if groups.len() > 50 {
        return Err(invalid("At most 50 target groups are supported"));
    }
    let vpc = required(input, "vpc")?;
    for arn in groups {
        let (group, _) = load(&tx, ctx, "targetgroup", &arn)?;
        if group["TargetType"] != "instance" || group["VpcId"] != vpc {
            return Err(invalid(
                "Target groups must use instance targets in the group's VPC",
            ));
        }
    }
    let response = snapshot(&tx, ctx, input)?;
    tx.execute("INSERT INTO elbv2_autoscaling_references(account,region,token,owner,request,released) VALUES(?1,?2,?3,?4,?5,0)",
        params![ctx.account,ctx.region,token,owner,input.to_string()])?;
    tx.commit()?;
    Ok(response)
}

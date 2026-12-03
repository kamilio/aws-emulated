//! Each role assignment has its own lifetime, including switching back to a role.
use super::*;

fn selected(app: &App, db: &Connection) -> Result<bool, Error> {
    if db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='iam_resources')",
        [],
        |r| r.get::<_, bool>(0),
    )? {
        return Ok(false);
    }
    let Some(services) = &app.services else {
        return Ok(false);
    };
    match services.endpoint("iam") {
        Ok(_) => Ok(true),
        Err(error) if error.code == "ServiceDisabled" => Ok(false),
        Err(error) => Err(error),
    }
}
fn discovery(app: &App) -> Result<&aws_mock::discovery::Discovery, Error> {
    app.services.as_ref().ok_or_else(|| {
        Error::new(
            "ServiceDisabled",
            "Auto Scaling role ownership requires IAM discovery",
        )
    })
}
fn journal(db: &Connection, ctx: &Context, group: &Value) -> Result<String, Error> {
    let token = uuid::Uuid::new_v4().to_string();
    db.execute(
        "INSERT INTO autoscaling_roles(token,account,region,owner,role_arn) VALUES(?1,?2,?3,?4,?5)",
        params![
            token,
            ctx.account,
            ctx.region,
            required(group, "AutoScalingGroupARN")?,
            required(group, "ServiceLinkedRoleARN")?
        ],
    )?;
    Ok(token)
}
async fn acquire(app: &App, ctx: &Context, token: &str, group: &Value) -> Result<(), Error> {
    let owner = required(group, "AutoScalingGroupARN")?;
    let role = required(group, "ServiceLinkedRoleARN")?;
    let result = discovery(app)?
        .json(
            ctx,
            "iam",
            "AwsEmulatedIam.AcquireAutoScalingServiceRole",
            &json!({"Token":token,"Owner":owner,"RoleArn":role}),
        )
        .await?;
    if result["Token"] != token
        || result["Owner"] != owner
        || result["RoleArn"] != role
        || result["RoleId"].as_str().is_none_or(str::is_empty)
    {
        return Err(Error::internal("Incorrect IAM role acknowledgement"));
    }
    app.store.lock()?.execute(
        "UPDATE autoscaling_roles SET role_id=?1 WHERE token=?2",
        params![result["RoleId"].as_str(), token],
    )?;
    Ok(())
}
pub(super) async fn prepare(
    app: &App,
    ctx: &Context,
    action: &str,
    input: &Value,
    checked: &mut Value,
) -> Result<(), Error> {
    if !matches!(action, "CreateAutoScalingGroup" | "UpdateAutoScalingGroup") {
        return Ok(());
    }
    let prepared = {
        let db = app.store.lock()?;
        let group = if action == "CreateAutoScalingGroup" {
            new_group(&db, ctx, input, checked)?
        } else {
            protect_managed(&db, ctx, action, input)?;
            let mut group = checked["current"].clone();
            refreshes::validate_update(&db, ctx, required(&group, "AutoScalingGroupName")?, input)?;
            configure(&db, ctx, &mut group, input, false, checked)?;
            group
        };
        let previous:Option<(String,String,Option<String>)>=db.query_row("SELECT r.token,r.role_arn,r.role_id FROM autoscaling_groups g JOIN autoscaling_roles r ON g.role_token=r.token WHERE g.account=?1 AND g.region=?2 AND g.name=?3",params![ctx.account,ctx.region,required(&group,"AutoScalingGroupName")?],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
        match previous {
            Some((token, role, id)) if group["ServiceLinkedRoleARN"] == role => {
                Some((group, token, id.is_none()))
            }
            Some(_) => {
                let token = journal(&db, ctx, &group)?;
                Some((group, token, true))
            }
            None if selected(app, &db)? => {
                let token = journal(&db, ctx, &group)?;
                Some((group, token, true))
            }
            None => None,
        }
    };
    if let Some((group, token, pending)) = prepared {
        if pending {
            acquire(app, ctx, &token, &group).await?;
        }
        checked["roleToken"] = json!(token);
    }
    Ok(())
}
pub(super) fn local(
    db: &Connection,
    ctx: &Context,
    group: &Value,
    checked: &Value,
) -> Result<(), Error> {
    #[cfg(feature = "iam")]
    if !checked["roleToken"].is_string() && !checked["internal"]["eks"].is_object() {
        aws_mock::iam::ensure_service_linked_role(
            db,
            ctx,
            "autoscaling.amazonaws.com",
            Some(required(group, "ServiceLinkedRoleARN")?),
        )?;
    }
    let _ = (db, ctx, group, checked);
    Ok(())
}
pub(super) fn bind(
    db: &Connection,
    ctx: &Context,
    group: &Value,
    checked: &Value,
) -> Result<(), Error> {
    if let Some(token) = checked["roleToken"].as_str() {
        db.execute("UPDATE autoscaling_groups SET role_token=?1 WHERE account=?2 AND region=?3 AND name=?4",params![token,ctx.account,ctx.region,required(group,"AutoScalingGroupName")?])?;
    }
    Ok(())
}
async fn adopt(app: &App, ctx: &Context, name: &str) -> Result<(), Error> {
    let (group, token) = {
        let mut db = app.store.lock()?;
        let tx = db.transaction()?;
        let row:Option<(String,String,Option<String>)>=tx.query_row("SELECT document,internal,role_token FROM autoscaling_groups WHERE account=?1 AND region=?2 AND name=?3",params![ctx.account,ctx.region,name],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
        let Some((raw, private, token)) = row else {
            return Ok(());
        };
        let group: Value = serde_json::from_str(&raw)?;
        let internal: Value = serde_json::from_str(&private)?;
        if internal["deleting"] == true {
            return Ok(());
        }
        let token = if let Some(token) = token {
            if tx.query_row(
                "SELECT role_id IS NOT NULL FROM autoscaling_roles WHERE token=?1",
                [&token],
                |r| r.get::<_, bool>(0),
            )? {
                return Ok(());
            }
            token
        } else {
            if !selected(app, &tx)? {
                return Ok(());
            }
            let token = journal(&tx, ctx, &group)?;
            tx.execute("UPDATE autoscaling_groups SET role_token=?1 WHERE account=?2 AND region=?3 AND name=?4",params![token,ctx.account,ctx.region,name])?;
            token
        };
        tx.commit()?;
        (group, token)
    };
    acquire(app, ctx, &token, &group).await
}
/// A managed group is provisionally reserved before IAM lookup. EKS receives
/// no usable handoff until role admission succeeds, and can finish/cancel the
/// reservation after errors. Binding recovery never changes its JSON snapshot.
pub(crate) async fn managed(
    app: &App,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let _operation = app.store.autoscaling_targets.lock().await;
    let response = aws_mock::eks_scaling::handle(&app.store, ctx, action, input)?;
    if action == "ReserveEksScaling" && response.is_array() {
        adopt(app, ctx, required(&response[0], "AutoScalingGroupName")?).await?;
    }
    Ok(response)
}

async fn reconcile(app: &App) -> Result<(), Error> {
    // Admission shares this lock. Native scaling and EKS handoffs can continue;
    // only the binding column and journal are updated, never a stale group snapshot.
    let _operation = app.store.autoscaling_targets.lock().await;
    let rows = {
        let db = app.store.lock()?;
        let adopt = selected(app, &db)?;
        let mut stmt=db.prepare("SELECT g.account,g.region,g.name FROM autoscaling_groups g LEFT JOIN autoscaling_roles r ON r.token=g.role_token WHERE json_extract(g.internal,'$.deleting') IS NOT 1 AND r.role_id IS NULL AND (?1 OR g.role_token IS NOT NULL)")?;
        stmt.query_map([adopt], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    let mut failure = None;
    for (account, region, name) in rows {
        let ctx = Context {
            account,
            region,
            endpoint: app.endpoint.clone(),
            identity: None,
            access_key: String::new(),
        };
        let result = adopt(app, &ctx, &name).await;
        if let Err(error) = result {
            let account_error = error.code == "InvalidInput";
            failure = Some(error);
            if !account_error {
                break;
            }
        }
    }
    let rows = {
        let db = app.store.lock()?;
        let mut stmt=db.prepare("SELECT token,account,region FROM autoscaling_roles r WHERE NOT EXISTS(SELECT 1 FROM autoscaling_groups g WHERE g.role_token=r.token)")?;
        stmt.query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    for (token, account, region) in rows {
        let ctx = Context {
            account,
            region,
            endpoint: app.endpoint.clone(),
            identity: None,
            access_key: String::new(),
        };
        let result = async {
            let result = discovery(app)?
                .json(
                    &ctx,
                    "iam",
                    "AwsEmulatedIam.ReleaseAutoScalingServiceRole",
                    &json!({"Token":token}),
                )
                .await?;
            if result["Token"] != token || result["Released"] != true {
                return Err(Error::internal(
                    "Incorrect IAM role release acknowledgement",
                ));
            }
            app.store
                .lock()?
                .execute("DELETE FROM autoscaling_roles WHERE token=?1", [token])?;
            Ok(())
        }
        .await;
        if let Err(error) = result {
            if failure.is_none() {
                failure = Some(error)
            }
            break;
        }
    }
    failure.map_or(Ok(()), Err)
}
pub(crate) async fn monitor(app: std::sync::Weak<App>) {
    let mut interval = tokio::time::interval(std::time::Duration::from_secs(1));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        interval.tick().await;
        let Some(app) = app.upgrade() else { return };
        if let Err(error) = reconcile(&app).await {
            tracing::warn!(%error,"Auto Scaling IAM ownership will retry");
        }
    }
}

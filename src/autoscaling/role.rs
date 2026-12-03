//! Each role assignment has its own lifetime, including switching back to a role.
use super::*;
use aws_mock::autoscaling_role::{acquire, adopt, journal, selected};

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
            None if selected(app.services.as_ref(), &db)? => {
                let token = journal(&db, ctx, &group)?;
                Some((group, token, true))
            }
            None => None,
        }
    };
    if let Some((group, token, pending)) = prepared {
        if pending {
            acquire(&app.store, app.services.as_ref(), ctx, &token, &group).await?;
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
        adopt(
            &app.store,
            app.services.as_ref(),
            ctx,
            required(&response[0], "AutoScalingGroupName")?,
        )
        .await?;
    }
    Ok(response)
}

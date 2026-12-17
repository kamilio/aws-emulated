use super::*;

fn associated(
    db: &Connection,
    ctx: &Context,
    paths: &[&str],
) -> Result<Vec<(Value, Value)>, Error> {
    let mut stmt = db.prepare("SELECT r.parent,r.document,v.document FROM appconfig_extension_links l JOIN appconfig_resources r ON r.account=l.account AND r.region=l.region AND r.path=l.association JOIN appconfig_extension_versions v ON v.account=l.account AND v.region=l.region AND v.extension=l.extension AND v.number=l.version WHERE l.account=?1 AND l.region=?2 ORDER BY l.association")?;
    let rows = stmt.query_map(params![ctx.account, ctx.region], |r| {
        Ok((
            r.get::<_, String>(0)?,
            r.get::<_, String>(1)?,
            r.get::<_, String>(2)?,
        ))
    })?;
    let mut result = Vec::new();
    for row in rows {
        let (parent, association, extension) = row?;
        if paths.contains(&parent.as_str()) {
            result.push((
                serde_json::from_str(&association)?,
                serde_json::from_str(&extension)?,
            ));
        }
    }
    Ok(result)
}

// Definitions can be stored even when their execution backend is unavailable.
// Refuse the affected workflow before changing configuration in that case.
pub(in crate::appconfig) fn check(
    db: &Connection,
    ctx: &Context,
    paths: &[&str],
    hosted: bool,
) -> Result<(), Error> {
    for (_, extension) in associated(db, ctx, paths)? {
        for (point, actions) in extension["Actions"].as_object().into_iter().flatten() {
            if hosted != (point == "PRE_CREATE_HOSTED_CONFIGURATION_VERSION") {
                continue;
            }
            if !point.starts_with("ON_") {
                return Err(Error::unsupported(&format!(
                    "AppConfig {point} extension execution"
                )));
            }
            for action in actions.as_array().into_iter().flatten() {
                let target = required(action, "Uri")?;
                let p = target.splitn(6, ':').collect::<Vec<_>>();
                let supported = match p[2] {
                    "sqs" => cfg!(feature = "sqs") && !p[5].ends_with(".fifo"),
                    "sns" => cfg!(feature = "sns") && !p[5].ends_with(".fifo"),
                    "events" => cfg!(feature = "eventbridge") && p[5] == "event-bus/default",
                    _ => false,
                };
                if !supported
                    || p[1] != ctx.partition()
                    || p[3] != ctx.region
                    || p[4] != ctx.account
                {
                    return Err(Error::unsupported(
                        "AppConfig extension target execution; local standard SQS/SNS and default EventBridge bus are supported",
                    ));
                }
            }
        }
    }
    Ok(())
}

pub(in crate::appconfig) fn notify(
    db: &Connection,
    ctx: &Context,
    deployment: &Value,
    point: &str,
) -> Result<(), Error> {
    let app = path("application", "", required(deployment, "ApplicationId")?);
    let env = path("environment", &app, required(deployment, "EnvironmentId")?);
    let profile = path(
        "configurationprofile",
        &app,
        required(deployment, "ConfigurationProfileId")?,
    );
    let kind = point
        .split('_')
        .map(|part| {
            let lower = part.to_ascii_lowercase();
            format!("{}{}", &part[..1], &lower[1..])
        })
        .collect::<String>();
    for (association, extension) in associated(db, ctx, &[&app, &env, &profile])? {
        for action in extension["Actions"][point].as_array().into_iter().flatten() {
            let detail = json!({"InvocationId":uuid::Uuid::new_v4().to_string(),"Parameters":association["Parameters"],"Type":kind,
                "Application":{"Id":deployment["ApplicationId"],"Name":get(db,ctx,&app)?["Name"]},
                "Environment":{"Id":deployment["EnvironmentId"],"Name":get(db,ctx,&env)?["Name"]},
                "ConfigurationProfile":{"Id":deployment["ConfigurationProfileId"],"Name":get(db,ctx,&profile)?["Name"]},
                "DeploymentNumber":deployment["DeploymentNumber"],"ConfigurationVersion":deployment["ConfigurationVersion"]});
            // AWS ON hooks are asynchronous and cannot fail the deployment. Keep
            // native deliveries atomic without retaining partial failed fanout.
            db.execute_batch("SAVEPOINT appconfig_notification")?;
            let result = deliver(
                db,
                ctx,
                required(action, "Uri")?,
                &association,
                &detail,
                point,
            );
            if let Err(error) = result {
                db.execute_batch("ROLLBACK TO appconfig_notification")?;
                tracing::warn!(%error, "AppConfig extension notification failed");
            }
            db.execute_batch("RELEASE appconfig_notification")?;
        }
    }
    Ok(())
}
fn deliver(
    db: &Connection,
    ctx: &Context,
    target: &str,
    association: &Value,
    detail: &Value,
    point: &str,
) -> Result<(), Error> {
    match target.split(':').nth(2) {
        #[cfg(feature = "sqs")]
        Some("sqs") => {
            crate::sqs::send_to_arn(db, target, &json!({"MessageBody":detail.to_string()}))?;
        }
        #[cfg(feature = "sns")]
        Some("sns") => {
            crate::sns::publish(
                db,
                ctx,
                &json!({"TopicArn":target,"Message":detail.to_string()}),
                0,
            )?;
        }
        #[cfg(feature = "eventbridge")]
        Some("events") => {
            let title = point
                .split('_')
                .map(|part| {
                    let lower = part.to_ascii_lowercase();
                    format!("{}{}", &part[..1], &lower[1..])
                })
                .collect::<Vec<_>>()
                .join(" ");
            let event = json!({"version":"0","id":uuid::Uuid::new_v4().to_string(),"detail-type":title,"source":"aws.appconfig","account":ctx.account,"region":ctx.region,"time":chrono::Utc::now().to_rfc3339(),"resources":[association["Arn"]],"detail":detail});
            crate::eventbridge::default_bus(db, ctx)?;
            crate::eventbridge::route(db, ctx, "default", &event, false, 0)?;
        }
        _ => return Err(Error::unsupported("AppConfig extension target")),
    }
    Ok(())
}

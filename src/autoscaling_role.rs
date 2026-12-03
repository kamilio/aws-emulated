//! Durable IAM ownership shared by ordinary and EKS-managed Auto Scaling groups.
use crate::{Context, Error, Store, discovery::Discovery};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};

fn required<'a>(value: &'a Value, key: &str) -> Result<&'a str, Error> {
    value[key]
        .as_str()
        .filter(|v| !v.is_empty())
        .ok_or_else(|| Error::new("ValidationError", format!("{key} is required")))
}
pub fn selected(services: Option<&Discovery>, db: &Connection) -> Result<bool, Error> {
    if db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='iam_resources')",
        [],
        |r| r.get::<_, bool>(0),
    )? {
        return Ok(false);
    }
    let Some(services) = services else {
        return Ok(false);
    };
    match services.endpoint("iam") {
        Ok(_) => Ok(true),
        Err(error) if error.code == "ServiceDisabled" => Ok(false),
        Err(error) => Err(error),
    }
}
fn discovery(services: Option<&Discovery>) -> Result<&Discovery, Error> {
    services.ok_or_else(|| {
        Error::new(
            "ServiceDisabled",
            "Auto Scaling role ownership requires IAM discovery",
        )
    })
}
pub fn journal(db: &Connection, ctx: &Context, group: &Value) -> Result<String, Error> {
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
pub async fn acquire(
    store: &Store,
    services: Option<&Discovery>,
    ctx: &Context,
    token: &str,
    group: &Value,
) -> Result<(), Error> {
    let owner = required(group, "AutoScalingGroupARN")?;
    let role = required(group, "ServiceLinkedRoleARN")?;
    let result = discovery(services)?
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
    store.lock()?.execute(
        "UPDATE autoscaling_roles SET role_id=?1 WHERE token=?2",
        params![result["RoleId"].as_str(), token],
    )?;
    Ok(())
}
/// Caller holds `Store::autoscaling_targets` through admission and its resource change.
pub async fn adopt(
    store: &Store,
    services: Option<&Discovery>,
    ctx: &Context,
    name: &str,
) -> Result<(), Error> {
    let (group, token) = {
        let mut db = store.lock()?;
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
            if !selected(services, &tx)? {
                return Ok(());
            }
            let token = journal(&tx, ctx, &group)?;
            tx.execute("UPDATE autoscaling_groups SET role_token=?1 WHERE account=?2 AND region=?3 AND name=?4",params![token,ctx.account,ctx.region,name])?;
            token
        };
        tx.commit()?;
        (group, token)
    };
    acquire(store, services, ctx, &token, &group).await
}
/// Periodically adopt pending groups and release orphaned assignments, including retained catalogs.
pub async fn reconcile(store: &Store, services: Option<&Discovery>) -> Result<(), Error> {
    // Admission shares this lock. Native scaling and EKS handoffs can continue;
    // only the binding column and journal are updated, never a stale group snapshot.
    let _operation = store.autoscaling_targets.lock().await;
    let rows = {
        let db = store.lock()?;
        if !db.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='autoscaling_groups')",
            [],
            |r| r.get::<_, bool>(0),
        )? {
            return Ok(());
        }
        let adopt = selected(services, &db)?;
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
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        let result = adopt(store, services, &ctx, &name).await;
        if let Err(error) = result {
            let account_error = error.code == "InvalidInput";
            failure = Some(error);
            if !account_error {
                break;
            }
        }
    }
    let rows = {
        let db = store.lock()?;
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
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        let result = async {
            let result = discovery(services)?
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
            store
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

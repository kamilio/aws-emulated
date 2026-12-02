//! ECS owns task lifetime; STS owns every generation of its credentials.
use super::*;
use crate::discovery::Discovery;

/// Private ECS coordination. Released task ARNs can never acquire another session.
pub async fn handle(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
    services: Option<&Discovery>,
) -> Result<Value, Error> {
    if !matches!(
        action,
        "ValidateEcsTaskRole" | "GetEcsTaskCredentials" | "ReleaseEcsTaskCredentials"
    ) {
        return Err(Error::unsupported(action));
    }
    if action == "ReleaseEcsTaskCredentials" {
        let task = required(input, "TaskArn")?;
        task_name(ctx, task)?;
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        tx.execute("INSERT INTO sts_ecs_credentials(task,released) VALUES(?1,1) ON CONFLICT(task) DO UPDATE SET released=1", [task])?;
        // Revoke all generations, including sessions whose response never arrived.
        tx.execute("UPDATE local_credentials SET document=json_set(document,'$.Status','Inactive') WHERE json_extract(document,'$.SessionSourceArn')=?1", [task])?;
        tx.commit()?;
        return Ok(json!({}));
    }
    let arn = required(input, "RoleArn")?;
    if role_name(ctx.partition(), arn)?.0 != ctx.account {
        return Err(denied("The task role must belong to the task account"));
    }
    let tasks = if action == "ValidateEcsTaskRole" {
        input["TaskArns"]
            .as_array()
            .filter(|v| !v.is_empty() && v.len() <= 10)
            .ok_or_else(|| invalid("TaskArns must contain between 1 and 10 tasks"))?
            .iter()
            .map(|v| v.as_str().ok_or_else(|| invalid("Invalid TaskArn")))
            .collect::<Result<Vec<_>, _>>()?
    } else {
        required(input, "RoleId")?;
        vec![required(input, "TaskArn")?]
    };
    for task in &tasks {
        task_name(ctx, task)?;
    }
    // No SQLite guard crosses the IAM request. Local roles are read inside the
    // final transaction so deleting/recreating a local role cannot race issuance.
    let remote = discovered::uses_remote_catalog(&*store.lock()?, arn)?;
    let snapshot = if remote {
        let services = services.ok_or_else(|| {
            Error::new(
                "ServiceDisabled",
                "This task role requires IAM service discovery",
            )
        })?;
        Some(discovered::role(services, ctx, arn).await?)
    } else {
        None
    };
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let role = match snapshot {
        Some(role) => role,
        None => super::role(&tx, ctx.partition(), arn)?,
    };
    let role_id = required(&role, "RoleId")?;
    let service = if ctx.partition() == "aws-cn" {
        "ecs-tasks.amazonaws.com.cn"
    } else {
        "ecs-tasks.amazonaws.com"
    };
    let result = if action == "ValidateEcsTaskRole" {
        for task in tasks {
            service_session(ctx, &role, service, task, task_name(ctx, task)?)?;
        }
        json!({"RoleId":role_id})
    } else {
        if input["RoleId"] != role_id {
            return Err(denied("The task role was replaced"));
        }
        let task = tasks[0];
        let receipt: Option<(Option<String>, Option<String>, Option<String>, bool)> = tx
            .query_row(
                "SELECT role,role_id,key,released FROM sts_ecs_credentials WHERE task=?1",
                [task],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .optional()?;
        let key = match receipt {
            Some((saved_role, saved_id, key, released)) => {
                if released
                    || saved_role.as_deref() != Some(arn)
                    || saved_id.as_deref() != Some(role_id)
                {
                    return Err(denied("Task credentials are unavailable"));
                }
                key
            }
            None => None,
        };
        let saved: Option<String> = tx
            .query_row(
                "SELECT document FROM local_credentials WHERE id=?1",
                [key],
                |row| row.get(0),
            )
            .optional()?;
        let saved: Option<Value> = saved.map(|v| serde_json::from_str(&v)).transpose()?;
        let credentials = if let Some(saved) = saved.filter(|v| {
            v["Status"] == "Active"
                && v["Expiration"]
                    .as_i64()
                    .is_some_and(|v| v > chrono::Utc::now().timestamp() + 300)
        }) {
            json!({"AccessKeyId":saved["AccessKeyId"],"SecretAccessKey":saved["SecretAccessKey"],"SessionToken":saved["SessionToken"],"Expiration":chrono::DateTime::from_timestamp(saved["Expiration"].as_i64().expect("expiration"),0).ok_or_else(|| Error::internal("Invalid credential expiration"))?.to_rfc3339_opts(chrono::SecondsFormat::Secs,true)})
        } else {
            let mut session = service_session(ctx, &role, service, task, task_name(ctx, task)?)?;
            let credentials = issue(&tx, &mut session, 21600)?;
            tx.execute("INSERT INTO sts_ecs_credentials(task,role,role_id,key) VALUES(?1,?2,?3,?4) ON CONFLICT(task) DO UPDATE SET key=excluded.key", params![task, arn, role_id, required(&credentials, "AccessKeyId")?])?;
            credentials
        };
        json!({"RoleArn":arn,"RoleId":role_id,"Credentials":credentials})
    };
    if remote {
        tx.execute(
            "INSERT OR IGNORE INTO sts_remote_roles(arn) VALUES(?1)",
            [arn],
        )?;
    }
    tx.commit()?;
    Ok(result)
}

fn task_name<'a>(ctx: &Context, task: &'a str) -> Result<&'a str, Error> {
    let prefix = format!(
        "arn:{}:ecs:{}:{}:task/",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    let (cluster, id) = task
        .strip_prefix(&prefix)
        .and_then(|v| v.split_once('/'))
        .ok_or_else(|| invalid("Invalid task ARN for this account and region"))?;
    if cluster.is_empty()
        || cluster.len() > 255
        || !cluster
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_-".contains(&b))
        || id.len() != 32
        || !id.bytes().all(|b| b.is_ascii_hexdigit())
    {
        return Err(invalid("Invalid ECS task ARN"));
    }
    Ok(id)
}

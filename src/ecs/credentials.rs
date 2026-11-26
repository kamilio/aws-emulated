use super::*;
use axum::{
    http::{HeaderMap, Method, Uri},
    response::{IntoResponse, Response},
};
use runtime::Tasks;
use sha2::{Digest, Sha256};

const PROXY: &str =
    "alpine/socat@sha256:beb4a68d9e4fe6b0f21ea774a0fde6c31f580dde6368939ed70100c5385b015e";
const PREFIX: &str = "/__aws-emulated/ecs/credentials/";

pub(super) fn allocate(
    db: &Connection,
    ctx: &Context,
    task: &Value,
    internal: &Value,
) -> Result<Value, Error> {
    #[cfg(not(feature = "sts"))]
    {
        let _ = (db, ctx, task, internal);
        Err(Error::unsupported("ECS task roles require the STS module"))
    }
    #[cfg(feature = "sts")]
    {
        let role_arn = required(&internal["definition"], "taskRoleArn")?;
        let role = task_role(db, ctx, role_arn)?;
        let arn = required(task, "taskArn")?;
        let value = issue(db, ctx, role_arn, arn)?;
        let mut stmt = db.prepare("SELECT json_extract(internal,'$.credentials.linkLocal') FROM ecs_tasks WHERE json_extract(internal,'$.network.name')=?1 AND json_extract(internal,'$.cleaned')=0 AND json_type(internal,'$.credentials.linkLocal')='text'")?;
        let used = stmt
            .query_map([required(&internal["network"], "name")?], |r| {
                r.get::<_, String>(0)
            })?
            .collect::<Result<BTreeSet<_>, _>>()?;
        let address = (256..65280u32)
            .map(|suffix| format!("169.254.{}.{}", suffix / 256, suffix % 256))
            .find(|candidate| candidate != "169.254.170.2" && !used.contains(candidate));
        Ok(
            json!({"id":uuid::Uuid::new_v4().simple().to_string(),"token":format!("{}{}",uuid::Uuid::new_v4().simple(),uuid::Uuid::new_v4().simple()),"role":role_arn,"roleId":role["RoleId"],"key":value["AccessKeyId"],"linkLocal":address.ok_or_else(||invalid("No free ECS credential addresses"))?}),
        )
    }
}

#[cfg(feature = "sts")]
fn task_role(db: &Connection, ctx: &Context, arn: &str) -> Result<Value, Error> {
    if arn.split(':').nth(4) != Some(&ctx.account) {
        return Err(invalid("The task role must belong to the task account"));
    }
    crate::sts::role(db, ctx, arn)
}

#[cfg(feature = "sts")]
fn issue(db: &Connection, ctx: &Context, role: &str, task: &str) -> Result<Value, Error> {
    crate::sts::service_credentials(
        db,
        ctx,
        role,
        if ctx.partition() == "aws-cn" {
            "ecs-tasks.amazonaws.com.cn"
        } else {
            "ecs-tasks.amazonaws.com"
        },
        task,
        task.rsplit('/').next().expect("task ID"),
    )
}

pub(super) fn revoke(db: &Connection, task: &str) -> Result<(), Error> {
    let exists: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='local_credentials')",[],|r|r.get(0))?;
    if exists {
        db.execute("UPDATE local_credentials SET document=json_set(document,'$.Status','Inactive') WHERE json_extract(document,'$.SessionSourceArn')=?1",[task])?;
    }
    Ok(())
}

impl Tasks {
    /// Serve the SDK container-credential protocol before AWS request dispatch.
    pub fn credentials_request(
        &self,
        method: &Method,
        uri: &Uri,
        headers: &HeaderMap,
    ) -> Option<Response> {
        let id = uri.path().strip_prefix(PREFIX)?;
        let result = if method == Method::GET {
            self.credentials(
                id,
                headers
                    .get("authorization")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or_default(),
            )
        } else {
            Err(Error::new(
                "InvalidRequest",
                "Credential requests must use GET",
            ))
        };
        Some(match result {
            Ok(value) => ([("cache-control", "no-store")], axum::Json(value)).into_response(),
            Err(error) => (
                error.status,
                [("cache-control", "no-store")],
                axum::Json(json!({"Code":error.code,"Message":error.message})),
            )
                .into_response(),
        })
    }
    fn credentials(&self, id: &str, token: &str) -> Result<Value, Error> {
        #[cfg(not(feature = "sts"))]
        {
            let _ = (id, token);
            Err(Error::unsupported(
                "ECS task credentials require the STS module",
            ))
        }
        #[cfg(feature = "sts")]
        {
            let denied = || {
                let mut error = Error::new("AccessDenied", "Task credentials are unavailable");
                error.status = axum::http::StatusCode::FORBIDDEN;
                error
            };
            let mut db = self.store.lock()?;
            let tx = db.transaction()?;
            let saved:Option<(String,String,String,String)>=tx.query_row("SELECT account,region,document,internal FROM ecs_tasks WHERE json_extract(internal,'$.credentials.id')=?1",[id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).optional()?;
            let (account, region, doc, internal) = saved.ok_or_else(denied)?;
            let task: Value = serde_json::from_str(&doc)?;
            let internal: Value = serde_json::from_str(&internal)?;
            let credentials = &internal["credentials"];
            if task["desiredStatus"] != "RUNNING"
                || task["lastStatus"] == "STOPPED"
                || token.is_empty()
                || credentials["token"] != token
            {
                return Err(denied());
            }
            let ctx = Context {
                account,
                region,
                endpoint: internal["endpoint"].as_str().unwrap_or_default().into(),
                identity: None,
                access_key: String::new(),
            };
            let role = task_role(&tx, &ctx, required(credentials, "role")?)?;
            if role["RoleId"] != credentials["roleId"] {
                return Err(denied());
            }
            let saved: Option<String> = tx
                .query_row(
                    "SELECT document FROM local_credentials WHERE id=?1",
                    [required(credentials, "key")?],
                    |r| r.get(0),
                )
                .optional()?;
            let saved: Option<Value> = saved.map(|s| serde_json::from_str(&s)).transpose()?;
            let value = if let Some(value) = saved.filter(|v| {
                v["Status"] == "Active"
                    && v["Expiration"]
                        .as_i64()
                        .is_some_and(|v| v > chrono::Utc::now().timestamp() + 300)
            }) {
                json!({"AccessKeyId":value["AccessKeyId"],"SecretAccessKey":value["SecretAccessKey"],"SessionToken":value["SessionToken"],"Expiration":chrono::DateTime::from_timestamp(value["Expiration"].as_i64().expect("expiry"),0).ok_or_else(||Error::internal("Invalid credential expiration"))?.to_rfc3339_opts(chrono::SecondsFormat::Secs,true)})
            } else {
                let value = issue(
                    &tx,
                    &ctx,
                    required(credentials, "role")?,
                    required(&task, "taskArn")?,
                )?;
                tx.execute("UPDATE ecs_tasks SET internal=json_set(internal,'$.credentials.key',?1) WHERE arn=?2",params![required(&value,"AccessKeyId")?,required(&task,"taskArn")?])?;
                value
            };
            tx.commit()?;
            Ok(
                json!({"RoleArn":credentials["role"],"AccessKeyId":value["AccessKeyId"],"SecretAccessKey":value["SecretAccessKey"],"Token":value["SessionToken"],"Expiration":value["Expiration"]}),
            )
        }
    }
}

fn proxy_name(network: &Value) -> Result<String, Error> {
    Ok(format!("{}-credentials", required(network, "name")?))
}

pub(super) async fn prepare(tasks: &Tasks, internal: &Value) -> Result<(), Error> {
    if !internal["credentials"].is_object() {
        return Ok(());
    }
    let network = &internal["network"];
    let name = proxy_name(network)?;
    let owner = format!("credentials:{}", required(network, "name")?);
    let mut state = tasks.inspect(&name, &owner).await?;
    if state.is_none() {
        let endpoint = url::Url::parse(required(internal, "endpoint")?)
            .map_err(|_| invalid("Invalid ECS endpoint"))?;
        if endpoint.scheme() != "http" {
            return Err(Error::unsupported(
                "ECS credential proxy currently requires an HTTP emulator endpoint",
            ));
        }
        let host = endpoint
            .host_str()
            .ok_or_else(|| invalid("Invalid ECS endpoint host"))?;
        if host.contains(',') {
            return Err(invalid("Invalid ECS endpoint host"));
        }
        let base = required(network, "cidr")?
            .split('/')
            .next()
            .expect("cidr")
            .parse::<std::net::Ipv4Addr>()
            .map_err(|_| invalid("Invalid subnet CIDR"))?;
        let address = std::net::Ipv4Addr::from(u32::from(base) + 2);
        // Keep neighbor caches usable when recreating the proxy on this subnet.
        let hash = Sha256::digest(name.as_bytes());
        let mac = format!(
            "02:{:02x}:{:02x}:{:02x}:{:02x}:{:02x}",
            hash[0], hash[1], hash[2], hash[3], hash[4]
        );
        let args = vec![
            "create".into(),
            "--name".into(),
            name.clone(),
            "--label".into(),
            format!("aws-emulated.ecs.owner={}", tasks.owner),
            "--label".into(),
            format!("aws-emulated.ecs.task={owner}"),
            "--network".into(),
            required(network, "name")?.into(),
            "--ip".into(),
            address.to_string(),
            "--link-local-ip".into(),
            "169.254.170.2".into(),
            "--mac-address".into(),
            mac,
            "--memory".into(),
            "32m".into(),
            PROXY.into(),
            "TCP-LISTEN:80,bind=169.254.170.2,fork,reuseaddr".into(),
            format!(
                "TCP:{host}:{}",
                endpoint
                    .port_or_known_default()
                    .ok_or_else(|| invalid("Invalid endpoint port"))?
            ),
        ];
        if let Err(error) = tasks.command(&args).await
            && tasks.inspect(&name, &owner).await?.is_none()
        {
            return Err(error);
        }
        state = tasks.inspect(&name, &owner).await?;
    }
    let state = state.ok_or_else(|| Error::internal("Missing ECS credential proxy"))?;
    if state["State"]["Running"] != true {
        tasks.command(&["start".into(), name.clone()]).await?;
    }
    // Verify both the link-local listener and its upstream API are reachable.
    tasks
        .command(&[
            "exec".into(),
            name,
            "wget".into(),
            "-q".into(),
            "-T2".into(),
            "-O".into(),
            "/dev/null".into(),
            "http://169.254.170.2/health".into(),
        ])
        .await?;
    Ok(())
}

pub(super) async fn cleanup(tasks: &Tasks, network: &Value) -> Result<(), Error> {
    let name = proxy_name(network)?;
    let owner = format!("credentials:{}", required(network, "name")?);
    match tasks.inspect(&name, &owner).await {
        Ok(Some(_)) => {
            tasks.command(&["rm".into(), "-fv".into(), name]).await?;
        }
        Ok(None) => {}
        Err(error) if error.code == "ContainerOwnershipConflict" => {}
        Err(error) => return Err(error),
    }
    Ok(())
}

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
    owner: &str,
) -> Result<Value, Error> {
    #[cfg(not(feature = "sts"))]
    {
        let _ = (db, ctx, task, internal, owner);
        Err(Error::unsupported("ECS task roles require the STS module"))
    }
    #[cfg(feature = "sts")]
    {
        let role_arn = required(&internal["definition"], "taskRoleArn")?;
        let role = task_role(db, ctx, role_arn)?;
        let arn = required(task, "taskArn")?;
        let value = issue(db, ctx, role_arn, arn)?;
        let separate = !internal["network"].is_object();
        let network = if separate {
            format!("aws-emulated-ecs-{}-roles", &owner[..12])
        } else {
            required(&internal["network"], "name")?.to_owned()
        };
        let mut stmt = db.prepare("SELECT json_extract(internal,'$.credentials') FROM ecs_tasks WHERE coalesce(json_extract(internal,'$.credentials.network.name'),json_extract(internal,'$.network.name'))=?1 AND json_extract(internal,'$.cleaned')=0 AND json_type(internal,'$.credentials')='object'")?;
        let rows = stmt
            .query_map([&network], |r| r.get::<_, String>(0))?
            .collect::<Result<Vec<_>, _>>()?;
        let mut used = BTreeSet::from(["169.254.170.2".to_owned()]);
        for row in rows {
            let value: Value = serde_json::from_str(&row)?;
            if let Some(address) = value["linkLocal"].as_str() {
                used.insert(address.to_owned());
            }
            for address in value["containerAddresses"]
                .as_object()
                .into_iter()
                .flat_map(|v| v.values())
            {
                if let Some(address) = address.as_str() {
                    used.insert(address.to_owned());
                }
            }
        }
        let mut available = (256..65280u32)
            .map(|suffix| format!("169.254.{}.{}", suffix / 256, suffix % 256))
            .filter(|v| !used.contains(v));
        let mut credentials = json!({"id":uuid::Uuid::new_v4().simple().to_string(),"token":format!("{}{}",uuid::Uuid::new_v4().simple(),uuid::Uuid::new_v4().simple()),"role":role_arn,"roleId":role["RoleId"],"key":value["AccessKeyId"]});
        if separate {
            credentials["network"] = json!({"name":network});
        }
        if internal["definition"]["networkMode"] == "bridge" {
            credentials["containerAddresses"] = json!({});
            for container in internal["definition"]["containerDefinitions"]
                .as_array()
                .expect("containers")
            {
                credentials["containerAddresses"][required(container, "name")?] = json!(
                    available
                        .next()
                        .ok_or_else(|| invalid("No free ECS credential addresses"))?
                );
            }
        } else if !separate {
            credentials["linkLocal"] = json!(
                available
                    .next()
                    .ok_or_else(|| invalid("No free ECS credential addresses"))?
            );
        }
        Ok(credentials)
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

pub(super) async fn prepare(
    tasks: &Tasks,
    task: &Value,
    internal: &Value,
) -> Result<Option<u16>, Error> {
    if !internal["credentials"].is_object() {
        return Ok(None);
    }
    let separate = internal["credentials"]["network"].is_object();
    let network = if separate {
        &internal["credentials"]["network"]
    } else {
        &internal["network"]
    };
    if separate && !bridge_exists(tasks, network).await? {
        if task["lastStatus"] != "PENDING" && internal["definition"]["networkMode"] == "bridge" {
            return Err(Error::new(
                "TaskNetworkLost",
                "Task credential bridge was removed",
            ));
        }
        let args = vec![
            "network".into(),
            "create".into(),
            "--label".into(),
            format!("aws-emulated.ecs.owner={}", tasks.owner),
            "--label".into(),
            "aws-emulated.ecs.role-network=true".into(),
            required(network, "name")?.into(),
        ];
        if let Err(error) = tasks.command(&args).await
            && !bridge_exists(tasks, network).await?
        {
            return Err(error);
        }
    }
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
        // Keep neighbor caches usable when recreating the proxy on this network.
        let hash = Sha256::digest(name.as_bytes());
        let mac = format!(
            "02:{:02x}:{:02x}:{:02x}:{:02x}:{:02x}",
            hash[0], hash[1], hash[2], hash[3], hash[4]
        );
        let mut args = vec![
            "create".into(),
            "--name".into(),
            name.clone(),
            "--label".into(),
            format!("aws-emulated.ecs.owner={}", tasks.owner),
            "--label".into(),
            format!("aws-emulated.ecs.task={owner}"),
            "--network".into(),
            required(network, "name")?.into(),
            "--link-local-ip".into(),
            "169.254.170.2".into(),
            "--mac-address".into(),
            mac,
            "--memory".into(),
            "32m".into(),
        ];
        if separate {
            let port: Option<u16>=tasks.store.lock()?.query_row("SELECT json_extract(internal,'$.credentials.proxyPort') FROM ecs_tasks WHERE json_extract(internal,'$.credentials.network.name')=?1 AND json_extract(internal,'$.cleaned')=0 AND json_type(internal,'$.credentials.proxyPort')='integer' LIMIT 1",[required(network,"name")?],|r|r.get(0)).optional()?;
            args.extend([
                "--publish".into(),
                format!("127.0.0.1:{}:80", port.unwrap_or(0)),
            ]);
        } else {
            let base = required(network, "cidr")?
                .split('/')
                .next()
                .expect("cidr")
                .parse::<std::net::Ipv4Addr>()
                .map_err(|_| invalid("Invalid subnet CIDR"))?;
            args.extend([
                "--ip".into(),
                std::net::Ipv4Addr::from(u32::from(base) + 2).to_string(),
            ]);
        }
        args.extend([
            PROXY.into(),
            if separate {
                "TCP-LISTEN:80,fork,reuseaddr"
            } else {
                "TCP-LISTEN:80,bind=169.254.170.2,fork,reuseaddr"
            }
            .into(),
            format!(
                "TCP:{host}:{}",
                endpoint
                    .port_or_known_default()
                    .ok_or_else(|| invalid("Invalid endpoint port"))?
            ),
        ]);
        if let Err(error) = tasks.command(&args).await
            && tasks.inspect(&name, &owner).await?.is_none()
        {
            return Err(error);
        }
        state = tasks.inspect(&name, &owner).await?;
    }
    let mut state = state.ok_or_else(|| Error::internal("Missing ECS credential proxy"))?;
    let starting = state["State"]["Running"] != true;
    if starting {
        tasks.command(&["start".into(), name.clone()]).await?;
        state = tasks
            .inspect(&name, &owner)
            .await?
            .ok_or_else(|| Error::internal("Missing credential proxy"))?;
    }
    // Check new listeners before allowing applications to use their credentials.
    if starting || task["lastStatus"] == "PENDING" {
        tasks
            .command(&[
                "exec".into(),
                name.clone(),
                "wget".into(),
                "-q".into(),
                "-T2".into(),
                "-O".into(),
                "/dev/null".into(),
                "http://169.254.170.2/health".into(),
            ])
            .await?;
    }
    if separate {
        let port = state["NetworkSettings"]["Ports"]["80/tcp"][0]["HostPort"]
            .as_str()
            .and_then(|v| v.parse::<u16>().ok())
            .filter(|v| *v > 0)
            .ok_or_else(|| Error::internal("Credential proxy has no published port"))?;
        if internal["credentials"]["proxyPort"]
            .as_u64()
            .is_some_and(|v| v != u64::from(port))
        {
            return Err(Error::new(
                "ContainerOwnershipConflict",
                "Credential proxy port changed",
            ));
        }
        if internal["credentials"]["proxyPort"].as_u64().is_none() {
            tasks.store.lock()?.execute("UPDATE ecs_tasks SET internal=json_set(internal,'$.credentials.proxyPort',?1) WHERE arn=?2",params![port,required(task,"taskArn")?]).map_err(|error| {
            let mut error:Error=error.into();
            error.code="TaskCredentialStateUnavailable".into();
            error
        })?;
        }
        return Ok(Some(port));
    }
    Ok(None)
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

async fn bridge_exists(tasks: &Tasks, network: &Value) -> Result<bool, Error> {
    let name = required(network, "name")?;
    let found = tasks
        .command(&[
            "network".into(),
            "ls".into(),
            "-q".into(),
            "--filter".into(),
            format!("name=^{name}$"),
        ])
        .await?;
    if found.is_empty() {
        return Ok(false);
    }
    let values: Vec<Value> = serde_json::from_slice(
        &tasks
            .command(&["network".into(), "inspect".into(), name.into()])
            .await?,
    )?;
    let saved = values
        .first()
        .ok_or_else(|| Error::internal("Missing credential bridge"))?;
    if saved["Labels"]["aws-emulated.ecs.owner"] != tasks.owner
        || saved["Labels"]["aws-emulated.ecs.role-network"] != "true"
    {
        return Err(Error::new(
            "ContainerOwnershipConflict",
            "Credential bridge belongs to another owner",
        ));
    }
    Ok(true)
}

pub(super) async fn cleanup_bridge(
    tasks: &Tasks,
    task: &Value,
    internal: &Value,
) -> Result<(), Error> {
    let network = &internal["credentials"]["network"];
    if !network.is_object() {
        return Ok(());
    }
    let others:bool=tasks.store.lock()?.query_row("SELECT EXISTS(SELECT 1 FROM ecs_tasks WHERE arn!=?1 AND json_extract(internal,'$.credentials.network.name')=?2 AND json_extract(internal,'$.cleaned')=0)",params![required(task,"taskArn")?,required(network,"name")?],|r|r.get(0))?;
    if others {
        return Ok(());
    }
    cleanup(tasks, network).await?;
    if bridge_exists(tasks, network).await? {
        tasks
            .command(&[
                "network".into(),
                "rm".into(),
                required(network, "name")?.into(),
            ])
            .await?;
    }
    Ok(())
}

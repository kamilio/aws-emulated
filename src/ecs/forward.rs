use super::*;
use std::{
    collections::BTreeMap,
    net::{Ipv4Addr, TcpListener},
    process::Stdio,
    sync::{Arc, Mutex, Weak},
};
use tokio::{
    task::{JoinHandle, JoinSet},
};

const IMAGE: &str =
    "alpine/socat@sha256:beb4a68d9e4fe6b0f21ea774a0fde6c31f580dde6368939ed70100c5385b015e";

type Listener = (String, JoinHandle<()>);
#[derive(Default)]
pub(super) struct Forwarders(Mutex<BTreeMap<(String, u16), Listener>>);
impl Drop for Forwarders {
    fn drop(&mut self) {
        for (_, (_, task)) in std::mem::take(
            self.0
                .get_mut()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        ) {
            task.abort();
        }
    }
}
fn name(internal: &Value) -> String {
    format!(
        "{}-forward",
        internal["names"][0].as_str().expect("container name")
    )
}
pub(super) fn configured(internal: &Value) -> bool {
    balancers::configured(internal)
        || internal["serviceRegistries"][0].get("port").is_some()
        || internal["serviceRegistries"][0]
            .get("containerPort")
            .is_some()
}
pub(super) async fn prepare(tasks: &Tasks, task: &Value, internal: &Value) -> Result<(), Error> {
    let name = name(internal);
    let arn = required(task, "taskArn")?;
    if tasks.inspect(&name, arn).await?.is_none() {
        let result = tasks
            .command(&[
                "create".into(),
                "--name".into(),
                name.clone(),
                "--network".into(),
                format!("container:{}", required(&internal["network"], "anchor")?),
                "--label".into(),
                format!("aws-emulated.ecs.owner={}", tasks.owner),
                "--label".into(),
                format!("aws-emulated.ecs.task={arn}"),
                "--entrypoint".into(),
                "/bin/sh".into(),
                IMAGE.into(),
                "-c".into(),
                "exec sleep infinity".into(),
            ])
            .await;
        if let Err(error) = result
            && tasks.inspect(&name, arn).await?.is_none()
        {
            return Err(error);
        }
    }
    if tasks
        .inspect(&name, arn)
        .await?
        .is_some_and(|v| v["State"]["Running"] != true)
    {
        tasks.command(&["start".into(), name]).await?;
    }
    Ok(())
}
pub(super) async fn cleanup(tasks: &Tasks, task: &Value, internal: &Value) -> Result<(), Error> {
    let arn = required(task, "taskArn")?;
    {
        let mut listeners = tasks
            .forwarders
            .0
            .lock()
            .map_err(|_| Error::internal("ECS forwarders are poisoned"))?;
        listeners.retain(|(id, _), (_, task)| {
            if id == arn {
                task.abort();
                false
            } else {
                true
            }
        });
    }
    let name = name(internal);
    match tasks.inspect(&name, arn).await {
        Ok(Some(_)) => {
            tasks.command(&["rm".into(), "-fv".into(), name]).await?;
        }
        Ok(None) => {}
        Err(error) if error.code == "ContainerOwnershipConflict" => {}
        Err(error) => return Err(error),
    }
    Ok(())
}
impl Tasks {
    /// Resolve an ECS service target through the configured task runtime.
    pub fn forward_port(
        self: &Arc<Self>,
        ctx: &Context,
        vpc: &str,
        ip: &str,
        port: u16,
    ) -> Result<Option<String>, Error> {
        self.forward_selected(ctx,vpc,ip,port,None)
    }
    /// Resolve only the named task; an address reused by another task cannot match.
    pub fn resolve_load_balancer_target(self: &Arc<Self>, ctx: &Context, input: &Value) -> Result<Value,Error> {
        let task=required(input,"task")?;
        let port=input["port"].as_u64().filter(|p|*p>0 && *p<=65535).ok_or_else(||invalid("Invalid target port"))? as u16;
        let address=self.forward_selected(ctx,required(input,"vpc")?,required(input,"ip")?,port,Some(task))?
            .ok_or_else(||Error::new("InvalidTarget","ECS task target is unavailable"))?;
        Ok(json!({"task":task,"address":address}))
    }
    fn forward_selected(self: &Arc<Self>,ctx:&Context,vpc:&str,ip:&str,port:u16,task:Option<&str>)->Result<Option<String>,Error>{
        let mut listeners = self
            .forwarders
            .0
            .lock()
            .map_err(|_| Error::internal("ECS forwarders are poisoned"))?;
        let row: Option<(String, String, String)> = self.store.lock()?.query_row(
            "SELECT arn,internal,document FROM ecs_tasks WHERE account=?1 AND region=?2 AND (?5 IS NULL OR arn=?5) AND json_extract(internal,'$.network.vpc')=?3 AND json_extract(internal,'$.network.privateIp')=?4 AND json_extract(internal,'$.cleaned')=0 AND json_extract(document,'$.lastStatus') IN ('RUNNING','DEACTIVATING','STOPPING') AND (json_array_length(internal,'$.loadBalancers')>0 OR json_extract(internal,'$.serviceRegistries[0].port') IS NOT NULL OR json_extract(internal,'$.serviceRegistries[0].containerPort') IS NOT NULL)",
            params![ctx.account,ctx.region,vpc,ip,task], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
        let Some((arn, internal, document)) = row else {
            return Ok(None);
        };
        let internal: Value = serde_json::from_str(&internal)?;
        if internal["local"] == true {
            let task: Value = serde_json::from_str(&document)?;
            if self.local.is_none() || task["lastStatus"] != "RUNNING" || task["desiredStatus"] != "RUNNING"
                || !task["containers"].as_array().into_iter().flatten().any(|container|
                    container["lastStatus"] == "RUNNING" && container["networkBindings"].as_array().into_iter().flatten()
                        .any(|binding| binding["protocol"] == "tcp" && binding["containerPort"] == port && binding["hostPort"] == port)) {
                return Err(Error::new("InvalidTarget", "Local ECS target port is not running or declared"));
            }
            return Ok(Some("127.0.0.1".into()));
        }
        if let Some((address, handle)) = listeners.get(&(arn.clone(), port))
            && !handle.is_finished()
        {
            return Ok(Some(address.clone()));
        }
        let mut socket = None;
        for _ in 0..16 {
            let bytes = uuid::Uuid::new_v4().into_bytes();
            let address = Ipv4Addr::new(127, 224 + bytes[0] % 16, bytes[1], 1 + bytes[2] % 254);
            match TcpListener::bind((address, port)) {
                Ok(listener) => {
                    socket = Some((address.to_string(), listener));
                    break;
                }
                Err(error) if error.kind() == std::io::ErrorKind::AddrInUse => continue,
                Err(error) => {
                    return Err(Error::internal(format!(
                        "Cannot bind ECS target forwarder: {error}"
                    )));
                }
            }
        }
        let (address, listener) =
            socket.ok_or_else(|| Error::internal("No free ECS target forwarding address"))?;
        listener
            .set_nonblocking(true)
            .map_err(|e| Error::internal(e.to_string()))?;
        let listener = tokio::net::TcpListener::from_std(listener)
            .map_err(|e| Error::internal(e.to_string()))?;
        let handle = tokio::spawn(accept(
            Arc::downgrade(self),
            listener,
            arn.clone(),
            name(&internal),
            port,
        ));
        if let Some((_, old)) = listeners.insert((arn, port), (address.clone(), handle)) {
            old.abort();
        }
        Ok(Some(address))
    }
}
async fn accept(
    tasks: Weak<Tasks>,
    listener: tokio::net::TcpListener,
    arn: String,
    name: String,
    port: u16,
) {
    let mut connections = JoinSet::new();
    // Native helpers share the task's persistent network namespace. Its named
    // handle lasts until task cleanup, which also aborts this listener. Keeping
    // that exact handle avoids Podman exec/inspect contention on every probe
    // without routing by an IP that another VPC can also use.
    let mut namespace = None;
    loop {
        tokio::select! {
            _ = connections.join_next(), if !connections.is_empty() => {}
            result = listener.accept() => {
                let Ok((mut stream, _)) = result else { break; };
                let Some(tasks) = tasks.upgrade() else { break; };
                if tasks.native.is_some() && namespace.is_none() {
                    let Ok(Some(helper)) = tasks.inspect(&name, &arn).await else { continue; };
                    namespace = helper["NetworkSettings"]["SandboxKey"].as_str()
                        .filter(|value| !value.is_empty()).map(str::to_owned);
                    if namespace.is_none() { continue; }
                }
                let (name, arn, namespace) = (name.clone(), arn.clone(), namespace.clone());
                connections.spawn(async move {
                    let mut command = if let (Some(native), Some(namespace)) = (&tasks.native, namespace) {
                        native.forward(&namespace, port)
                    } else {
                        if !matches!(tasks.inspect(&name, &arn).await, Ok(Some(_))) { return; }
                        tasks.docker.command(&["exec", "-i", &name, "socat", "-t", "60", "STDIO", &format!("TCP:127.0.0.1:{port},connect-timeout=10")])
                    };
                    let result = command.stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::null()).kill_on_drop(true).spawn();
                    let Ok(mut child) = result else { return; };
                    let mut io = tokio::io::join(child.stdout.take().expect("stdout"), child.stdin.take().expect("stdin"));
                    let _ = tokio::io::copy_bidirectional(&mut stream, &mut io).await;
                    drop(io);
                    let _ = child.kill().await;
                });
            }
        }
    }
}

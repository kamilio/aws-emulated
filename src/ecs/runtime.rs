use super::*;
use futures_util::StreamExt;
use sha2::{Digest, Sha256};
use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

type StopRequest = tokio::task::JoinHandle<Result<(), Error>>;

// RunTask tokens expire after 24 hours or one hour after the last task stops.
// Use the same indexed lookup before remote preparation and at commit, including
// for requests persisted by older versions with only the 24-hour deadline.
pub(super) fn prior_run(
    db: &Connection, ctx: &Context, cluster: &str, token: &str,
) -> Result<Option<(String, String)>, Error> {
    if !(1..=64).contains(&token.len()) || !token.bytes().all(|b| b.is_ascii_graphic()) {
        return Err(invalid("Invalid clientToken"));
    }
    Ok(db.query_row(
        "SELECT fingerprint,tasks FROM ecs_requests r
         WHERE account=?1 AND region=?2 AND cluster=?3 AND token=?4 AND expires>?5
         AND EXISTS (SELECT 1 FROM json_each(r.tasks) ids JOIN ecs_tasks t ON t.arn=ids.value
                     WHERE json_extract(t.document,'$.lastStatus')!='STOPPED'
                        OR coalesce(json_extract(t.document,'$.stoppedAt'),?5)>?5-3600)",
        params![ctx.account,ctx.region,cluster,token,now()],
        |row| Ok((row.get(0)?,row.get(1)?)),
    ).optional()?)
}

pub struct Tasks {
    pub(super) local: Option<local::Local>,
    pub(super) native: Option<native::Native>,
    pub(super) store: Arc<Store>,
    pub(super) docker: crate::docker::Engine,
    #[cfg(feature = "discovery")]
    pub(super) discovered: Option<crate::discovery::Discovery>,
    pub(super) owner: String,
    #[cfg(feature = "discovery")]
    pub(super) network_operations: Arc<tokio::sync::Mutex<()>>,
    stops: tokio::sync::Mutex<std::collections::BTreeMap<String, StopRequest>>,
    pub(super) forwarders: forward::Forwarders,
    pub(super) efs_operations: tokio::sync::Mutex<()>,
    pub(super) images: tokio::sync::Mutex<std::collections::BTreeMap<String, String>>,
    pub(super) dns_bind: Option<std::net::IpAddr>,
    pub(super) dns_servers:
        tokio::sync::Mutex<std::collections::BTreeMap<String, crate::dns::Server>>,
}
impl Tasks {
    /// Local socket for the native runtime's ordinary Podman remote client.
    pub async fn container_engine(&self, endpoint: &str, certificate: &str) -> Result<Option<PathBuf>, Error> {
        self.native.as_ref().ok_or_else(|| Error::unsupported("Start the emulator with --ecs-native to build or manage local images"))?
            .engine_socket(endpoint, certificate).await
    }
    /// Close build clients and stop an unused native VM during owner shutdown.
    pub async fn close_container_engine(&self) -> Result<(), Error> {
        if let Some(native) = &self.native {
            native.close_engine().await;
            let live: bool = self.store.lock()?.query_row(
                "SELECT EXISTS(SELECT 1 FROM ecs_tasks WHERE json_extract(document,'$.lastStatus')!='STOPPED')", [], |r| r.get(0))?;
            if !live { native.shutdown_idle().await?; }
        }
        Ok(())
    }
    pub fn new(
        store: Arc<Store>,
        docker: PathBuf,
        database: &Path,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let path = std::fs::canonicalize(database)?;
        Ok(Self {
            native: None,
            local: None,
            store,
            docker: docker.into(),
            #[cfg(feature = "discovery")]
            discovered: None,
            #[cfg(feature = "discovery")]
            network_operations: Arc::new(tokio::sync::Mutex::new(())),
            dns_bind: None,
            dns_servers: tokio::sync::Mutex::new(std::collections::BTreeMap::new()),
            stops: tokio::sync::Mutex::new(std::collections::BTreeMap::new()),
            forwarders: forward::Forwarders::default(),
            efs_operations: tokio::sync::Mutex::new(()),
            images: tokio::sync::Mutex::new(std::collections::BTreeMap::new()),
            owner: format!("{:x}", Sha256::digest(path.as_os_str().as_encoded_bytes())),
        })
    }
    /// Map image names to installed executables for trusted local development.
    pub fn local(mut self, database: &Path, manifest: &Path) -> Result<Self, Error> {
        if self.native.is_some() { return Err(invalid("Choose one ECS runtime")); }
        self.local = Some(local::Local::new(database, manifest)?);
        self.check_engine(&*self.store.lock()?)?;
        Ok(self)
    }
    /// Run containers in a persistent Podman/QEMU VM with local AWS DNS for awsvpc tasks.
    pub fn native(mut self, database: &Path, qemu: PathBuf, image_tool: PathBuf, image: PathBuf) -> Result<Self, Error> {
        if self.local.is_some() { return Err(invalid("Choose one ECS runtime")); }
        let recorded: bool = self.store.lock()?.query_row("SELECT EXISTS(SELECT 1 FROM ecs_tasks WHERE json_extract(internal,'$.native')=1)", [], |r| r.get(0))?;
        let native = native::Native::new(database, qemu, image_tool, image, recorded)?;
        self.docker = native.engine();
        self.native = Some(native);
        self.dns_bind.get_or_insert(std::net::Ipv4Addr::LOCALHOST.into());
        self.check_engine(&*self.store.lock()?)?;
        Ok(self)
    }
    fn check_engine(&self, db: &Connection) -> Result<(), Error> {
        let conflict: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM ecs_tasks WHERE coalesce(json_extract(internal,'$.native'),0) != ?1)", [self.docker.native()], |r| r.get(0))?;
        let local_conflict: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM ecs_tasks WHERE coalesce(json_extract(internal,'$.local'),0) != ?1)", [self.local.is_some()], |r| r.get(0))?;
        if conflict || local_conflict { return Err(Error::new("ContainerRuntimeConflict", "This ECS database belongs to another runtime; restart with its original runtime or use a separate state directory")) }
        Ok(())
    }
    /// Discover independent services used by ECS secrets, networking, logs and metrics.
    #[cfg(feature = "discovery")]
    pub fn discovery(mut self, services: crate::discovery::Discovery) -> Self {
        self.discovered = Some(services);
        self
    }
    /// Deliver container output through discovery; retained for existing callers.
    #[cfg(feature = "discovery")]
    pub fn discovered_logs(self, services: crate::discovery::Discovery) -> Self {
        self.discovery(services)
    }
    #[cfg(feature = "discovery")]
    pub async fn handle_discovered(
        &self,
        ctx: &Context,
        action: &str,
        input: &Value,
    ) -> Result<Value, Error> {
        if let Some(local) = &self.local { local.validate_service(&self.store, ctx, action, input)?; }
        if matches!(action, "CreateCluster" | "DeleteCluster" | "CreateService" | "UpdateService" | "DeleteService" | "ContinueServiceDeployment" | "StopServiceDeployment") {
            super::handle_discovered(&self.store, ctx, action, input, self.discovered.as_ref())
                .await
        } else {
            self.dispatch_discovered(ctx, action, input, false).await
        }
    }
    #[cfg(feature = "discovery")]
    pub(super) async fn dispatch_discovered(&self, ctx: &Context, action: &str, input: &Value, service: bool) -> Result<Value, Error> {
        if !matches!(action, "RunTask" | "StartTask") {
            return self.dispatch(ctx, action, input, service);
        }
        let start = if action == "StartTask" {
            Some(instances::start(&*self.store.lock()?, ctx, input)?.0)
        } else {
            None
        };
        let admission = start.as_ref().unwrap_or(input);
        let prepared = if action == "StartTask"
            && admission["containerInstances"].as_array().is_some_and(Vec::is_empty)
        {
            None
        } else {
            self.prepare_run(ctx, admission).await?
        };
        let mut db = self.store.lock()?;
        let tx = db.transaction()?;
        if let Some(start) = &start {
            let current = instances::start(&tx, ctx, input)?.0;
            if current["containerInstances"] != start["containerInstances"] {
                return Err(invalid("Container instance placement changed during task admission; retry StartTask"));
            }
        }
        let result = self.request_prepared(&tx, ctx, action, input, service, prepared.as_ref())?;
        tx.commit()?;
        Ok(result)
    }
    pub(super) fn discovery_enabled(&self) -> bool {
        #[cfg(feature = "discovery")]
        return self.discovered.is_some();
        #[cfg(not(feature = "discovery"))]
        false
    }
    pub(super) fn logging_enabled(&self) -> bool {
        #[cfg(feature = "discovery")]
        if self.discovered.is_some() {
            return true;
        }
        cfg!(feature = "logs")
    }
    /// Enable VPC-scoped DNS for newly allocated awsvpc tasks.
    pub fn enable_dns(&mut self, bind: std::net::IpAddr) {
        self.dns_bind = Some(bind);
    }
    pub fn handle(&self, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
        self.dispatch(ctx, action, input, false)
    }
    pub(super) fn dispatch(
        &self,
        ctx: &Context,
        action: &str,
        input: &Value,
        service: bool,
    ) -> Result<Value, Error> {
        if let Some(local) = &self.local { local.validate_service(&self.store, ctx, action, input)?; }
        if daemons::handles(action){
            let mut db=self.store.lock()?;let tx=db.transaction()?;
            let result=daemons::handle(&tx,ctx,action,input,Some(self))?;tx.commit()?;return Ok(result);
        }
        if !matches!(
            action,
            "RunTask" | "StartTask" | "DescribeTasks" | "ListTasks" | "StopTask" | "SubmitTaskStateChange" | "SubmitContainerStateChange" | "SubmitAttachmentStateChanges"
        ) {
            return super::handle(&self.store, ctx, action, input);
        }
        if !input.is_object() {
            return Err(invalid("Expected a JSON object"));
        }
        let mut db = self.store.lock()?;
        let tx = db.transaction()?;
        let result = self.request(&tx, ctx, action, input, service)?;
        tx.commit()?;
        Ok(result)
    }
    /// Admit a task operation inside another service's delivery transaction.
    pub(crate) fn request(
        &self,
        tx: &Connection,
        ctx: &Context,
        action: &str,
        input: &Value,
        service: bool,
    ) -> Result<Value, Error> {
        self.request_prepared(tx, ctx, action, input, service, None)
    }
    pub(crate) fn request_prepared(
        &self, tx: &Connection, ctx: &Context, action: &str, input: &Value,
        service: bool, prepared: Option<&credentials::PreparedRun>,
    ) -> Result<Value, Error> {
        self.request_admitted(tx,ctx,action,input,service,prepared,None)
    }
    pub(super) fn request_daemon(&self,tx:&Connection,ctx:&Context,input:&Value,definition:&Value)->Result<Value,Error>{
        if self.local.is_none(){return Err(Error::unsupported("Daemon scheduling requires --ecs-local"));}
        self.request_admitted(tx,ctx,"StartTask",input,false,None,Some(definition))
    }
    fn request_admitted(
        &self, tx: &Connection, ctx: &Context, action: &str, input: &Value,
        service: bool, prepared: Option<&credentials::PreparedRun>, daemon:Option<&Value>,
    ) -> Result<Value, Error> {
        if !input.is_object() { return Err(invalid("Expected a JSON object")) }
        let selector = input
            .get("cluster")
            .map_or(Ok("default"), |_| required(input, "cluster"))?;
        let cluster = cluster(tx, ctx, selector)?;
        let cluster_arn = required(&cluster, "clusterArn")?;
        let service_arn = if service {
            let current: Option<String> = tx
                .query_row(
                    "SELECT arn FROM ecs_services WHERE cluster=?1
                    AND json_extract(internal,'$.pending.action')=?2
                    AND json_extract(internal,'$.pending.request')=?3",
                    params![cluster_arn, action, input.to_string()],
                    |r| r.get(0),
                )
                .optional()?;
            Some(current.ok_or_else(|| {
                Error::new(
                    "ServiceNotActiveException",
                    "The service scheduler request changed",
                )
            })?)
        } else {
            None
        };
        let start = if action == "StartTask" {
            Some(instances::start(tx, ctx, input)?)
        } else {
            None
        };
        let input = start.as_ref().map(|v| &v.0).unwrap_or(input);
        let result = match action {
            "RunTask" | "StartTask" => {
                self.check_engine(tx)?;
                if cluster["status"] != "ACTIVE" {
                    return Err(missing_cluster());
                }
                let count = input
                    .get("count")
                    .map_or(Some(1), Value::as_u64)
                    .filter(|n| *n > 0 && *n <= 10)
                    .ok_or_else(|| invalid("count must be between 1 and 10"))?;
                let token = input
                    .get("clientToken")
                    .map(|v| {
                        v.as_str()
                            .ok_or_else(|| invalid("Invalid clientToken"))
                    })
                    .transpose()?;
                let mut parameters = input.clone();
                parameters
                    .as_object_mut()
                    .expect("input")
                    .remove("clientToken");
                // Replays return the original tasks even if a family alias has
                // advanced or the original definition was deregistered.
                let fingerprint =
                    format!("{:x}", Sha256::digest(parameters.to_string().as_bytes()));
                if let Some(token) = token {
                    if let Some((previous, ids)) = prior_run(tx, ctx, cluster_arn, token)? {
                        let ids: Vec<String> = serde_json::from_str(&ids)?;
                        if previous != fingerprint {
                            let mut error = Error::new(
                                "ConflictException",
                                "The clientToken was used with different parameters",
                            );
                            error.details.insert("resourceIds".into(), json!(ids));
                            return Err(error);
                        }
                        let mut tasks = Vec::with_capacity(ids.len());
                        for id in ids {
                            let task = load_task(tx, ctx, cluster_arn, &id)?;
                            tasks.push(if task["lastStatus"] == "STOPPED" {
                                json!({"taskArn":id,"lastStatus":"STOPPED","desiredStatus":task["desiredStatus"]})
                            } else {
                                task
                            });
                        }
                        return Ok(json!({"tasks":tasks,"failures":[]}));
                    }
                }
                let strategy = capacity::resolve(tx, ctx, &cluster, input)?;
                let strategy = strategy.as_array().expect("validated strategy");
                let mut launch_request = input.clone();
                launch_request["capacityProviderStrategy"] = json!(strategy);
                if let Some(prepared) = prepared {
                    if prepared.cluster != cluster_arn || prepared.tasks.len() != count as usize {
                        return Err(invalid("The prepared task admission changed"));
                    }
                }
                let mut definition = if let Some(definition)=daemon {definition.clone()}else{definitions::load(tx, ctx, match prepared {
                    Some(p) => &p.definition,
                    None => required(input,"taskDefinition")?,
                })?};
                if definition["status"] != "ACTIVE"
                    && !(service
                        && matches!(
                            definition["status"].as_str(),
                            Some("INACTIVE" | "DELETE_IN_PROGRESS")
                        ))
                {
                    return Err(invalid("The task definition must be ACTIVE"));
                }
                if let Some(overrides) = input.get("overrides") {
                    for field in ["cpu", "memory"] {
                        if let Some(value) = overrides.get(field) {
                            definition[field] = value.clone();
                        }
                    }
                    // Validate the effective size without changing the stored revision.
                    definitions::validate(&mut definition)?;
                }
                if !self.logging_enabled()
                    && definition["containerDefinitions"]
                        .as_array()
                        .is_some_and(|containers| {
                            containers
                                .iter()
                                .any(|container| container.get("logConfiguration").is_some())
                        })
                {
                    return Err(Error::unsupported(
                        "ECS awslogs requires the logs module or service discovery",
                    ));
                }
                validate_run(tx, ctx, &launch_request, &definition)?;
                let mut external = BTreeSet::new();
                if action == "StartTask" {
                    for target in input["containerInstances"].as_array().expect("resolved instances") {
                        let id = target.as_str().expect("instance ARN");
                        let instance = instances::resource(tx, ctx, id)?;
                        if instance["attributes"].as_array().is_some_and(|attrs| attrs.iter().any(|a| a["name"] == "ecs.capability.external")) {
                            if definition["networkMode"] == "awsvpc" {
                                return Err(invalid("EXTERNAL does not support awsvpc"));
                            }
                            external.insert(id);
                        }
                    }
                }
                if let Some(local) = &self.local && count > external.len() as u64 {
                    local.validate(&definition, tx, count - external.len() as u64)?;
                }
                if daemon.is_none(){secrets::validate_sources(tx, &definition, self.discovery_enabled())?;}
                credentials::validate_source(tx, &definition, self.discovery_enabled())?;
                let mut express_probe = None;
                let mut service_balancers = json!([]);
                let mut balancer_source = json!("local");
                let mut balancer_token = Value::Null;
                let mut service_registries = json!([]);
                let mut registry_source = json!("local");
                if service {
                    let service_name = required(input, "group")?
                        .strip_prefix("service:")
                        .ok_or_else(|| invalid("Invalid service task group"))?;
                    let service_arn = format!(
                        "{}/{}",
                        cluster_arn.replacen(":cluster/", ":service/", 1),
                        service_name
                    );
                    let doc: Option<(String,String)> = tx
                        .query_row(
                            "SELECT document,internal FROM ecs_services WHERE arn=?1",
                            [&service_arn],
                            |r| Ok((r.get(0)?,r.get(1)?)),
                        )
                        .optional()?;
                    let (doc,private)=doc.ok_or_else(||invalid("Service no longer exists"))?;
                    let doc:Value=serde_json::from_str(&doc)?;
                    let private:Value=serde_json::from_str(&private)?;
                    balancer_source=json!(private["balancerSource"].as_str().unwrap_or("local"));
                    balancer_token=private["balancerToken"].clone();
                    service_balancers = traffic::task_bindings(&doc, &private, &input["startedBy"]);
                    service_registries = doc["serviceRegistries"].clone();
                    registry_source=json!(private["registrySource"].as_str().unwrap_or("local"));
                    if self.local.is_some() && private["express"].is_object()
                        && doc["deployments"][0]["id"] == input["startedBy"] {
                        let revision = deployments::revision_arn(&doc, &doc["deployments"][0])?;
                        let config = &private["express"]["revisions"][revision];
                        express_probe = Some(format!("http://127.0.0.1:{}{}",
                            config["primaryContainer"]["containerPort"], required(config, "healthCheckPath")?));
                    }
                    let admitted_deployment = if tasksets::external(&doc) {
                        doc["taskSets"].as_array().is_some_and(|sets| sets.iter().any(|set| {
                            set["id"] == input["startedBy"] && set["status"] != "DRAINING"
                                && set["computedDesiredCount"].as_u64().unwrap_or(0) > 0
                        }))
                    } else {
                        doc["deployments"][0]["id"] == input["startedBy"]
                            || (traffic::retain_source(&doc, &private)
                                && private["traffic"]["source"]["deployments"][0]["id"] == input["startedBy"])
                    };
                    if doc["status"] != "ACTIVE" || doc["desiredCount"] == 0 || !admitted_deployment
                    {
                        return Err(Error::new(
                            "ServiceNotActiveException",
                            "The service deployment changed",
                        ));
                    }
                }

                if self.local.is_some() && ((service_registries.as_array().is_some_and(|v| !v.is_empty()) && registry_source != "local")
                    || (service_balancers.as_array().is_some_and(|v| !v.is_empty()) && balancer_source != "local")) {
                    return Err(Error::unsupported("Local ECS remote load balancers and remote service discovery"));
                }
                let mut counts = vec![0; strategy.len()];
                if service {
                    for (index, provider) in strategy.iter().enumerate() {
                        counts[index] = tx.query_row("SELECT count(*) FROM ecs_tasks WHERE cluster=?1 AND json_extract(document,'$.startedBy')=?2 AND json_extract(document,'$.desiredStatus')='RUNNING' AND json_extract(document,'$.lastStatus')!='STOPPED' AND json_extract(document,'$.capacityProviderName')=?3 AND json_extract(internal,'$.serviceArn') IS NOT NULL",params![cluster_arn,required(input,"startedBy")?,required(provider,"capacityProvider")?],|r|r.get::<_,i64>(0))? as u64;
                    }
                }
                let mut tasks = vec![];
                for index in 0..count as usize {
                    if action == "StartTask" && input["containerInstances"].get(index).is_none() {
                        continue;
                    }
                    let id = prepared.map(|p| p.tasks[index].rsplit('/').next().expect("task ARN").to_owned())
                        .unwrap_or_else(|| uuid::Uuid::new_v4().simple().to_string());
                    let task_arn = arn(
                        ctx,
                        "task",
                        &format!("{}/{id}", required(&cluster, "clusterName")?),
                    );
                    let mut containers = vec![];
                    let mut names = vec![];
                    for (index, container) in definition["containerDefinitions"]
                        .as_array()
                        .expect("containers")
                        .iter()
                        .enumerate()
                    {
                        names.push(format!(
                            "aws-emulated-ecs-{}-{id}-{index}",
                            &self.owner[..12]
                        ));
                        containers.push(json!({"containerArn":arn(ctx,"container",&format!("{}/{}/{}",required(&cluster,"clusterName")?,id,uuid::Uuid::new_v4().simple())),"taskArn":task_arn,"name":container["name"],"image":container["image"],"cpu":container["cpu"].as_u64().unwrap_or(0).to_string(),"lastStatus":"PENDING","healthStatus":"UNKNOWN","networkBindings":[],"networkInterfaces":[]}));
                    }
                    for (index, container) in definition["containerDefinitions"]
                        .as_array()
                        .expect("containers")
                        .iter()
                        .enumerate()
                    {
                        let overrides = input["overrides"]["containerOverrides"]
                            .as_array()
                            .and_then(|v| v.iter().find(|v| v["name"] == container["name"]));
                        for field in ["cpu", "memory", "memoryReservation"] {
                            if let Some(value) = overrides
                                .and_then(|v| v.get(field))
                                .or_else(|| container.get(field))
                                .and_then(Value::as_u64)
                            {
                                containers[index][field] = json!(value.to_string());
                            }
                        }
                    }
                    let mut task = json!({"taskArn":task_arn,"clusterArn":cluster_arn,"taskDefinitionArn":definition["taskDefinitionArn"],"version":1,"createdAt":now(),"desiredStatus":"RUNNING","lastStatus":"PENDING","launchType":capacity::launch(tx, ctx, &launch_request)?,"healthStatus":"UNKNOWN","enableExecuteCommand":false,"group":input.get("group").cloned().unwrap_or(json!(format!("family:{}",required(&definition,"family")?))),"overrides":input.get("overrides").cloned().unwrap_or(json!({"containerOverrides":[]})),"containers":containers,"tags":input.get("tags").map(tags).transpose()?.unwrap_or(json!([]))});
                    if action == "StartTask" {
                        task["containerInstanceArn"] = input["containerInstances"][index].clone();
                    }
                    if !strategy.is_empty() {
                        let selected = capacity::choose(strategy, &counts);
                        counts[selected] += 1;
                        task["capacityProviderName"] =
                            strategy[selected]["capacityProvider"].clone();
                    }
                    for field in ["cpu", "memory"] {
                        if let Some(v) = definition.get(field) {
                            task[field] = v.clone();
                        }
                    }
                    if let Some(value) = input.get("startedBy") {
                        task["startedBy"] = value.clone();
                    }
                    if input["propagateTags"] == "TASK_DEFINITION" {
                        let mut inherited =
                            definition["tags"].as_array().cloned().unwrap_or_default();
                        for tag in task["tags"].as_array().expect("tags") {
                            inherited.retain(|v| v["key"] != tag["key"]);
                            inherited.push(tag.clone());
                        }
                        task["tags"] = tags(&json!(inherited))?;
                    }
                    if input["enableECSManagedTags"] == true {
                        let task_tags = task["tags"].as_array_mut().expect("tags");
                        task_tags.push(
                            json!({"key":"aws:ecs:clusterName","value":cluster["clusterName"]}),
                        );
                        // Only scheduler-owned tasks receive a service tag; a
                        // caller can choose any group on ordinary RunTask.
                        if let Some(service) = &service_arn {
                            let name = service.rsplit('/').next().expect("service ARN");
                            task_tags.push(json!({"key":"aws:ecs:serviceName","value":name}));
                        }
                    }
                    let mut internal = json!({"registrySource":registry_source,"balancerSource":balancer_source,"balancerToken":balancer_token,"definition":definition,"names":names,"cleaned":false,"loadBalancers":service_balancers,"serviceRegistries":service_registries});
                    if task["containerInstanceArn"].as_str().is_some_and(|id| external.contains(id)) {
                        task["launchType"] = json!("EXTERNAL");
                        internal["external"] = json!(true);
                    }
                    if let Some(reference) = input.get("referenceId") {
                        internal["referenceId"] = reference.clone();
                    }
                    internal["efsSource"] = if daemon.is_some(){json!("local")}else{json!(volumes::source(tx, &definition)?)};
                    internal["native"] = json!(self.docker.native());
                    internal["local"] = json!(self.local.is_some());
                    internal["agentToken"] = json!(format!("{}{}", uuid::Uuid::new_v4().simple(), uuid::Uuid::new_v4().simple()));
                    if let Some(service) = &service_arn {
                        internal["serviceArn"] = json!(service);
                        if let Some(url) = &express_probe {
                            internal["expressProbe"] = json!(url);
                            internal["balancerHealth"] = json!("UNKNOWN");
                        }
                    }
                    if definition["networkMode"] == "awsvpc" {
                        internal["network"] =
                            network::allocate(tx, ctx, input, &mut task, &self.owner, &definition, prepared)?;
                        dns::allocate(self, ctx, &mut internal)?;
                    }
                    if internal["external"] != true && definition.get("taskRoleArn").is_some() {
                        internal["credentials"] =
                            credentials::allocate(tx, ctx, &task, &internal, &self.owner, prepared)?;
                    }
                    if !ctx.endpoint.is_empty() {
                        internal["endpoint"] = json!(ctx.endpoint);
                    }
                    internal["launchType"] = task["launchType"].clone();
                    if task["launchType"] == "FARGATE" {
                        task["platformVersion"] = json!("1.4.0");
                        task["platformFamily"] = json!("Linux");
                    }
                    tx.execute("INSERT INTO ecs_tasks(account,region,cluster,arn,document,internal) VALUES (?1,?2,?3,?4,?5,?6)",params![ctx.account,ctx.region,cluster_arn,task_arn,task.to_string(),internal.to_string()])?;
                    tasks.push(task);
                }
                if let Some(token) = token {
                    let ids = tasks
                        .iter()
                        .map(|v| v["taskArn"].clone())
                        .collect::<Vec<_>>();
                    tx.execute("INSERT INTO ecs_requests(account,region,cluster,token,fingerprint,tasks,expires) VALUES (?1,?2,?3,?4,?5,?6,?7) ON CONFLICT(account,region,cluster,token) DO UPDATE SET fingerprint=excluded.fingerprint,tasks=excluded.tasks,expires=excluded.expires",params![ctx.account,ctx.region,cluster_arn,token,fingerprint,json!(ids).to_string(),now()+86400.0])?;
                }
                json!({"tasks":tasks,"failures":start.as_ref().map(|v|v.1.clone()).unwrap_or_default()})
            }
            "DescribeTasks" => {
                let include = includes(input, &["TAGS"])?;
                let mut tasks = vec![];
                let mut failures = vec![];
                for id in strings(&input["tasks"], 100)? {
                    match load_task(tx, ctx, cluster_arn, &id) {
                        Ok(mut task) => {
                            if !include.contains(&"TAGS") {
                                task.as_object_mut().expect("task").remove("tags");
                            }
                            tasks.push(task);
                        }
                        Err(error) if error.code == "InvalidParameterException" => {
                            failures.push(json!({"arn":id,"reason":"MISSING"}))
                        }
                        Err(error) => return Err(error),
                    }
                }
                json!({"tasks":tasks,"failures":failures})
            }
            "ListTasks" => {
                let desired = input.get("desiredStatus").map_or(Ok("RUNNING"), |v| {
                    v.as_str().ok_or_else(|| invalid("Invalid desiredStatus"))
                })?;
                if !matches!(desired, "RUNNING" | "PENDING" | "STOPPED") {
                    return Err(invalid("Invalid desiredStatus"));
                }
                let container_instance = input.get("containerInstance").map(|_| {
                    let reference = required(input, "containerInstance")?;
                    Ok::<_, Error>(if reference.starts_with("arn:") {
                        reference.to_owned()
                    } else {
                        arn(ctx, "container-instance", &format!("{}/{reference}", required(&cluster, "clusterName")?))
                    })
                }).transpose()?;
                let service_arn = input
                    .get("serviceName")
                    .map(|name| {
                        let name = name
                            .as_str()
                            .filter(|v| !v.is_empty())
                            .ok_or_else(|| invalid("Invalid serviceName"))?;
                        Ok::<_, Error>(format!(
                            "{}/{name}",
                            cluster_arn.replacen(":cluster/", ":service/", 1)
                        ))
                    })
                    .transpose()?;
                let mut stmt=tx.prepare("SELECT document FROM ecs_tasks WHERE account=?1 AND region=?2 AND cluster=?3 AND (?4 IS NULL OR json_extract(internal,'$.serviceArn')=?4) ORDER BY arn")?;
                let docs = stmt
                    .query_map(
                        params![ctx.account, ctx.region, cluster_arn, service_arn],
                        |r| r.get::<_, String>(0),
                    )?
                    .collect::<Result<Vec<_>, _>>()?;
                let mut values = vec![];
                for doc in docs {
                    let task: Value = serde_json::from_str(&doc)?;
                    if task["desiredStatus"] != desired
                        || container_instance.as_ref().is_some_and(|v| task["containerInstanceArn"] != *v)
                    {
                        continue;
                    }
                    if input
                        .get("startedBy")
                        .is_some_and(|v| task["startedBy"] != *v)
                        || input
                            .get("launchType")
                            .is_some_and(|v| task["launchType"] != *v)
                    {
                        continue;
                    }
                    if let Some(family) = input.get("family") {
                        let wanted = format!("{}:", family.as_str().ok_or_else(|| invalid("Invalid family"))?);
                        if !resource_name(ctx, "task-definition", required(&task,"taskDefinitionArn")?).is_some_and(|name|name.starts_with(&wanted)) {
                            continue;
                        }
                    }
                    values.push(task["taskArn"].clone());
                }
                page(ctx, action, input, "taskArns", values)?
            }
            "SubmitTaskStateChange" | "SubmitContainerStateChange" | "SubmitAttachmentStateChanges" => {
                state_changes::submit(tx, ctx, cluster_arn, action, input)?
            }
            "StopTask" => {
                let mut task = load_task(tx, ctx, cluster_arn, required(input, "task")?)?;
                if let Some(service_arn) = service_arn.as_ref() {
                    let saved: String = tx.query_row("SELECT internal FROM ecs_tasks WHERE arn=?1", [required(&task, "taskArn")?], |row| row.get(0))?;
                    let internal: Value = serde_json::from_str(&saved)?;
                    let (service, _) = services::load(tx, ctx, cluster_arn, service_arn)?;
                    // Protection may change after the scheduler commits its stop intent.
                    // Explicit deletion and failed-health replacement are not scale-in.
                    if service["status"] != "DRAINING"
                        && !matches!(input["reason"].as_str(), Some(health::FAILED | balancers::FAILED))
                        && protection::enabled(&internal, now())
                    {
                        return Ok(json!({"task":task}));
                    }
                }
                if task["desiredStatus"] != "STOPPED" {
                    task["desiredStatus"] = json!("STOPPED");
                    task["lastStatus"] = json!("STOPPING");
                    task["stoppingAt"] = json!(now());
                    task["stopCode"] = json!(if service {
                        "ServiceSchedulerInitiated"
                    } else {
                        "UserInitiated"
                    });
                    task["stoppedReason"] = input
                        .get("reason")
                        .cloned()
                        .unwrap_or(json!("Task stopped by user"));
                    discovery::remove(tx, &task)?;
                    save_task(tx, &task)?;
                }
                json!({"task":task})
            }
            _ => unreachable!(),
        };
        Ok(result)
    }
    pub(super) fn runtime_endpoint(&self, endpoint: &str) -> Result<String, Error> {
        let mut url = url::Url::parse(endpoint).map_err(|_| invalid("Invalid ECS endpoint"))?;
        if self.docker.native() && url.host_str().is_some_and(|host| host == "localhost" || host.parse::<std::net::IpAddr>().is_ok_and(|ip| ip.is_loopback() || ip.is_unspecified())) {
            url.set_host(Some("10.0.2.2")).map_err(|_| invalid("Invalid ECS endpoint"))?;
        }
        Ok(url.to_string().trim_end_matches('/').to_owned())
    }
    pub(super) async fn command(&self, args: &[String]) -> Result<Vec<u8>, Error> {
        Self::docker_command(&self.docker, args).await
    }
    async fn docker_command(docker: &crate::docker::Engine, args: &[String]) -> Result<Vec<u8>, Error> {
        // A configured stop grace can exceed the ordinary Docker request limit.
        // Leave time for the native grace period and force-kill cleanup to finish.
        let timeout = if args.first().is_some_and(|v| v == "stop") {
            args.get(2)
                .and_then(|v| v.parse::<u64>().ok())
                .map_or(120, |v| v.saturating_add(30).max(120))
        } else {
            120
        };
        let output = tokio::time::timeout(
            Duration::from_secs(timeout),
            docker.command(args)
                .kill_on_drop(true)
                .stdin(std::process::Stdio::null())
                .output(),
        )
        .await
        .map_err(|_| Error::new("DockerOperationTimedOut", "Docker operation timed out"))?
        .map_err(|e| Error::internal(format!("Cannot run Docker: {e}")))?;
        if !output.status.success() {
            return Err(Error::internal(format!(
                "Docker failed: {}",
                String::from_utf8_lossy(&output.stderr)
                    .chars()
                    .take(2048)
                    .collect::<String>()
            )));
        }
        Ok(output.stdout)
    }
    pub(super) async fn inspect(&self, name: &str, task: &str) -> Result<Option<Value>, Error> {
        let mut value = if self.docker.native() {
            let (status, data) = tokio::time::timeout(
                Duration::from_secs(120),
                crate::docker::request_engine(
                    &self.docker,
                    axum::http::Method::GET,
                    &format!("/containers/{name}/json"),
                    Vec::new(),
                ),
            )
            .await
            .map_err(|_| Error::new("DockerOperationTimedOut", "Container inspection timed out"))??;
            if status == axum::http::StatusCode::NOT_FOUND {
                return Ok(None);
            }
            if !status.is_success() {
                return Err(Error::internal(format!("Container inspection returned {status}")));
            }
            let value: Value = serde_json::from_slice(&data)?;
            value
        } else {
            let found = self
                .command(&[
                    "ps".into(),
                    "-aq".into(),
                    "--filter".into(),
                    format!("name=^/{name}$"),
                ])
                .await?;
            if found.is_empty() {
                return Ok(None);
            }
            let data = self.command(&["inspect".into(), name.into()]).await?;
            let mut values: Vec<Value> = serde_json::from_slice(&data)?;
            let value = values
                .pop()
                .ok_or_else(|| Error::internal("Missing Docker inspection"))?;
            value
        };
        if value["Config"]["Labels"]["aws-emulated.ecs.owner"] != self.owner
            || value["Config"]["Labels"]["aws-emulated.ecs.task"] != task
        {
            return Err(Error::new(
                "ContainerOwnershipConflict",
                "Docker container name belongs to another owner",
            ));
        }
        if let Some(native) = &self.native { native.publish(task, &mut value).await?; }
        Ok(Some(value))
    }
    pub async fn tick(&self) -> Result<(), Error> {
        instances::advance(&self.store)?;
        self.check_engine(&*self.store.lock()?)?;
        if let Some(local) = &self.local { return local.tick(self).await; }
        // Docker owns the accepted grace period. Observe its completion without
        // holding up other tasks or serializing unrelated container shutdowns.
        let finished = {
            let mut stops = self.stops.lock().await;
            let ids = stops
                .iter()
                .filter(|(_, request)| request.is_finished())
                .map(|(id, _)| id.clone())
                .collect::<Vec<_>>();
            ids.into_iter()
                .filter_map(|id| stops.remove(&id).map(|request| (id, request)))
                .collect::<Vec<_>>()
        };
        for (id, request) in finished {
            match request.await {
                Ok(Ok(())) => {}
                Ok(Err(error)) => {
                    tracing::warn!(%id,%error,"ECS container stop will retry if still running")
                }
                Err(error) => tracing::warn!(%id,%error,"ECS container stop worker failed"),
            }
        }
        #[cfg(feature = "discovery")]
        credentials::release_stopped(self).await?;
        #[cfg(feature = "discovery")]
        network::recover(self).await?;
        #[cfg(feature = "discovery")]
        {
            balancers::discovered::recover(self).await?;
            balancers::discovered::refresh(self).await?;
        }
        services::reconcile(self).await?;
        definitions::purge(&*self.store.lock()?)?;
        let rows = {
            let db = self.store.lock()?;
            let mut stmt=db.prepare("SELECT arn,document,internal FROM ecs_tasks WHERE json_extract(internal,'$.cleaned')=0 AND json_extract(internal,'$.external') IS NOT 1 ORDER BY arn")?;
            stmt.query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?
        };
        if let Some(native) = &self.native {
            if rows.is_empty() { native.stop_idle().await?; return Ok(()) }
            if !native.ensure().await? { return Ok(()) }
        }
        let mut networks = std::collections::BTreeMap::<String, Vec<(Value, Value)>>::new();
        for (arn, doc, internal) in rows {
            let task: Value = serde_json::from_str(&doc)?;
            let internal: Value = serde_json::from_str(&internal)?;
            // Tasks sharing a bridge also share DNS and credential helpers. Keep
            // their creation and final cleanup ordered, while unrelated networks
            // progress independently of slow image pulls and runtime operations.
            let network = internal["network"]["name"].as_str()
                .or_else(|| internal["credentials"]["network"]["name"].as_str())
                .unwrap_or(&arn).to_owned();
            networks.entry(network).or_default().push((task, internal));
        }
        futures_util::stream::iter(networks.into_values())
            .for_each_concurrent(4, |rows| async {
                for (task, internal) in rows {
                    let arn = task["taskArn"].as_str().unwrap_or_default().to_owned();
                    if let Err(error) = self.reconcile(task, internal).await {
                        tracing::warn!(%arn,%error,"ECS task reconciliation will retry");
                    }
                }
            }).await;
        Ok(())
    }
    async fn reconcile(&self, mut task: Value, mut internal: Value) -> Result<(), Error> {
        let arn = required(&task, "taskArn")?.to_owned();
        let names: Vec<String> = serde_json::from_value(internal["names"].clone())?;
        let pending = task["lastStatus"] == "PENDING";
        if balancers::configured(&internal)
            && !balancers::remote(&internal)
            && !cfg!(feature = "elbv2")
            && task["desiredStatus"] == "RUNNING"
        {
            return Err(Error::unsupported(
                "ECS load balancers require the ELBv2 module",
            ));
        }
        if internal["network"]["dns"] == true
            && self.native.is_none()
            && !cfg!(any(feature = "route53", feature = "discovery"))
            && task["desiredStatus"] == "RUNNING"
        {
            return Err(Error::unsupported(
                "ECS task DNS requires local or discovered Route 53",
            ));
        }
        if discovery::configured(&internal)
            && !discovery::remote(&internal)
            && !cfg!(feature = "servicediscovery")
            && task["desiredStatus"] == "RUNNING"
        {
            return Err(Error::unsupported(
                "ECS service discovery requires the Cloud Map module",
            ));
        }
        let definitions = internal["definition"]["containerDefinitions"]
            .as_array()
            .expect("containers");
        let mut secret_values = std::collections::BTreeMap::new();
        let mut secret_cache = std::collections::BTreeMap::new();
        if pending && task["desiredStatus"] == "RUNNING" {
            // Resolve every missing container's secrets before starting any application.
            // Existing native containers retain their startup values after recovery.
            for (name, container) in names.iter().zip(definitions) {
                if container["secrets"]
                    .as_array()
                    .is_some_and(|v| !v.is_empty())
                {
                    match self.inspect(name, &arn).await {
                        Ok(Some(_)) => continue,
                        Ok(None) => {}
                        Err(error) if error.code == "ContainerOwnershipConflict" => {
                            task["desiredStatus"] = json!("STOPPED");
                            task["stopCode"] = json!("TaskFailedToStart");
                            task["stoppedReason"] = json!(error.message);
                            break;
                        }
                        Err(error) => return Err(error),
                    }
                    match secrets::resolve(self, &task, container, &mut secret_cache).await {
                        Ok(values) => {
                            secret_values.insert(name.clone(), values);
                        }
                        Err(error)
                            if matches!(
                                error.code.as_str(),
                                "InternalError" | "TaskSecretModuleUnavailable"
                            ) =>
                        {
                            return Err(error);
                        }
                        Err(error) => {
                            task["desiredStatus"] = json!("STOPPED");
                            task["stopCode"] = json!("TaskFailedToStart");
                            task["stoppedReason"] = json!(error.message);
                            break;
                        }
                    }
                }
            }
        }
        if internal["network"].is_object() && task["desiredStatus"] == "RUNNING" {
            match network::prepare(self, &task, &internal).await {
                Ok(()) => task["attachments"][0]["status"] = json!("ATTACHED"),
                Err(error)
                    if matches!(
                        error.code.as_str(),
                        "TaskNetworkSetupFailed" | "TaskNetworkLost" | "ContainerOwnershipConflict"
                    ) =>
                {
                    task["desiredStatus"] = json!("STOPPED");
                    task["stopCode"] = json!(if pending {
                        "TaskFailedToStart"
                    } else {
                        "EssentialContainerExited"
                    });
                    task["stoppedReason"] = json!(error.message);
                }
                Err(error) => return Err(error),
            }
        }
        if internal["credentials"]["network"].is_object() && task["desiredStatus"] == "RUNNING" {
            match credentials::prepare(self, &task, &internal).await {
                Ok(Some(port)) => internal["credentials"]["proxyPort"] = json!(port),
                Ok(None) => {}
                Err(error)
                    if (pending
                        && !matches!(
                            error.code.as_str(),
                            "DockerOperationTimedOut" | "TaskCredentialStateUnavailable"
                        ))
                        || error.code == "TaskNetworkLost"
                        || error.code == "ContainerOwnershipConflict" =>
                {
                    task["desiredStatus"] = json!("STOPPED");
                    task["stopCode"] = json!(if pending {
                        "TaskFailedToStart"
                    } else {
                        "EssentialContainerExited"
                    });
                    task["stoppedReason"] = json!(error.message);
                }
                Err(error) => return Err(error),
            }
        }
        if pending && task["desiredStatus"] == "RUNNING" {
            match volumes::prepare(self, &task, &mut internal).await {
                Ok(()) => {}
                Err(error) if error.code == "TaskVolumeSetupFailed" => {
                    task["desiredStatus"] = json!("STOPPED");
                    task["stopCode"] = json!("TaskFailedToStart");
                    task["stoppedReason"] = json!(error.message);
                }
                Err(error) => return Err(error),
            }
        }
        if forward::configured(&internal) && task["desiredStatus"] == "RUNNING" {
            match forward::prepare(self, &task, &internal).await {
                Ok(()) => {}
                Err(error)
                    if (pending && error.code != "DockerOperationTimedOut")
                        || error.code == "ContainerOwnershipConflict" =>
                {
                    task["desiredStatus"] = json!("STOPPED");
                    task["stopCode"] = json!("TaskFailedToStart");
                    task["stoppedReason"] = json!(error.message);
                }
                Err(error) => return Err(error),
            }
        }
        let definitions = internal["definition"]["containerDefinitions"]
            .as_array().expect("containers");
        let order = dependencies::order(definitions)?;
        let mut states = vec![None; names.len()];
        for &index in &order {
            let name = &names[index];
            // Observe cancellation between slow Docker calls.
            {
                let db = self.store.lock()?;
                let latest: String =
                    db.query_row("SELECT document FROM ecs_tasks WHERE arn=?1", [&arn], |r| {
                        r.get(0)
                    })?;
                let latest: Value = serde_json::from_str(&latest)?;
                if latest["desiredStatus"] == "STOPPED" {
                    task = latest;
                }
            }
            let mut state = match self.inspect(name, &arn).await {
                Ok(value) => value,
                Err(error) if error.code == "ContainerOwnershipConflict" => {
                    task["desiredStatus"] = json!("STOPPED");
                    task["stopCode"] = json!("TaskFailedToStart");
                    task["stoppedReason"] = json!(error.message);
                    None
                }
                Err(error) => return Err(error),
            };
            if state.is_none()
                && (!pending || task["containers"][index].get("runtimeId").is_some())
                && task["desiredStatus"] == "RUNNING"
            {
                task["desiredStatus"] = json!("STOPPED");
                task["stopCode"] = json!("EssentialContainerExited");
                task["stoppedReason"] = json!("A local task container was removed");
            }
            states[index] = state.clone();
            if pending
                && task["desiredStatus"] == "RUNNING"
                && state
                    .as_ref()
                    .is_none_or(|v| v["State"]["Status"] == "created")
            {
                match dependencies::ready(index, definitions, &states) {
                    Ok(true) => {}
                    Ok(false) => continue,
                    Err(error) => {
                        task["desiredStatus"] = json!("STOPPED");
                        task["stopCode"] = json!("TaskFailedToStart");
                        task["stoppedReason"] = json!(error.message);
                    }
                }
            }
            if state.is_none() && pending && task["desiredStatus"] == "RUNNING" {
                if definitions[index]["secrets"]
                    .as_array()
                    .is_some_and(|v| !v.is_empty())
                    && !secret_values.contains_key(name)
                {
                    return Err(Error::internal(
                        "Container changed during ECS secret preparation",
                    ));
                }
                match self
                    .create_container(
                        name,
                        &arn,
                        &definitions[index],
                        &task["overrides"],
                        &internal,
                        secret_values
                            .get(name)
                            .map(Vec::as_slice)
                            .unwrap_or_default(),
                    )
                    .await
                {
                    Ok(_) => state = self.inspect(name, &arn).await?,
                    Err(mut error) => {
                        if secret_values.get(name).is_some_and(|v| !v.is_empty())
                            && error.code != "DockerOperationTimedOut"
                        {
                            error.message =
                                "Docker failed to create a container configured with secrets"
                                    .into();
                        }
                        // A recovered create may have raced a Docker request
                        // issued before the previous emulator process exited.
                        state = self.inspect(name, &arn).await?;
                        if state.is_none() {
                            if matches!(
                                error.code.as_str(),
                                "DockerOperationTimedOut" | "TaskImageModuleUnavailable" | "TaskImageStateUnavailable" | "ServiceDisabled"
                            ) {
                                return Err(error);
                            }
                            task["desiredStatus"] = json!("STOPPED");
                            task["stopCode"] = json!("TaskFailedToStart");
                            task["stoppedReason"] = json!(error.message);
                        }
                    }
                }
            }
            if self.store.lock()?.query_row("SELECT json_extract(document,'$.desiredStatus')='STOPPED' FROM ecs_tasks WHERE arn=?1",[&arn],|r|r.get::<_,bool>(0))? {
                task["desiredStatus"]=json!("STOPPED");
            }
            if let Some(value) = &state
                && value["State"]["Status"] == "created"
                && task["desiredStatus"] == "RUNNING"
                && let Err(error) =
                    logs::prepare(self, &task, &definitions[index], name, value).await
            {
                if matches!(
                    error.code.as_str(),
                    "InternalError" | "TaskLogDeliveryUnavailable" | "ServiceDisabled"
                ) {
                    return Err(error);
                }
                task["desiredStatus"] = json!("STOPPED");
                task["stopCode"] = json!("TaskFailedToStart");
                task["stoppedReason"] =
                    json!(format!("Cannot initialize awslogs: {}", error.message));
            }
            // Destination setup can wait on a separate Logs process. Honor a stop
            // accepted during that wait before starting the workload.
            if self.store.lock()?.query_row("SELECT json_extract(document,'$.desiredStatus')='STOPPED' FROM ecs_tasks WHERE arn=?1",[&arn],|r|r.get::<_,bool>(0))? {
                task["desiredStatus"]=json!("STOPPED");
            }
            if let Some(value) = &state
                && value["State"]["Status"] == "created"
                && task["desiredStatus"] == "RUNNING"
            {
                if let Some(native) = &self.native {
                    native.trust(name, &definitions[index], &internal, value).await?;
                }
                match self.command(&["start".into(), name.clone()]).await {
                    Ok(_) => state = self.inspect(name, &arn).await?,
                    Err(error) => {
                        task["desiredStatus"] = json!("STOPPED");
                        task["stopCode"] = json!("TaskFailedToStart");
                        task["stoppedReason"] = json!(error.message);
                    }
                }
            }
            if let Some(value) = &state
                && task["desiredStatus"] == "RUNNING"
                && restart::eligible(&definitions[index], value)
            {
                // Finish partial log lines before the same container starts a
                // new run. Native timestamps make retry after a crash safe.
                logs::sync(self, &task, &definitions[index], name, value, true).await?;
                if !self.store.lock()?.query_row("SELECT json_extract(document,'$.desiredStatus')='STOPPED' FROM ecs_tasks WHERE arn=?1", [&arn], |r| r.get::<_, bool>(0))? {
                    self.command(&["start".into(), name.clone()]).await?;
                    state = self.inspect(name, &arn).await?;
                }
            }
            if let Some(value) = &state
                && value["State"]["Status"] == "exited"
                && definitions[index]["essential"] == true
                && task["desiredStatus"] == "RUNNING"
            {
                task["desiredStatus"] = json!("STOPPED");
                task["stopCode"] = json!("EssentialContainerExited");
                task["stoppedReason"] = json!(format!(
                    "Essential container {} exited",
                    required(&definitions[index], "name")?
                ));
            }
            states[index] = state;
        }
        if task["desiredStatus"] == "STOPPED" {
            let mut db = self.store.lock()?;
            let tx = db.transaction()?;
            discovery::remove(&tx, &task)?;
            tx.commit()?;
        }
        if task["desiredStatus"] == "STOPPED"
            && states
                .iter()
                .flatten()
                .any(|v| v["State"]["Running"] == true)
        {
            // Applications may still need AWS credentials and private DNS to
            // flush work after SIGTERM, including across emulator restarts.
            // A failed helper must not prevent the configured stop deadline.
            if let Err(error) = credentials::prepare(self, &task, &internal).await {
                tracing::warn!(%arn,%error,"ECS shutdown credential helper will retry");
            }
            if self.dns_bind.is_some()
                && let Err(error) = dns::prepare(self, &internal).await
            {
                tracing::warn!(%arn,%error,"ECS shutdown DNS helper will retry");
            }
        }
        #[cfg(feature = "discovery")]
        let draining = balancers::discovered::drain(self, &task, &internal).await?;
        #[cfg(not(feature = "discovery"))]
        let draining = balancers::drain(self, &task, &internal)?;
        #[cfg(feature="discovery")]
        let registry_pending=discovery::discovered::release(self,&task,&internal).await?;
        #[cfg(not(feature="discovery"))]
        let registry_pending=discovery::remote(&internal) && discovery::configured(&internal) && task["desiredStatus"]=="STOPPED" && internal["registryReleased"]!=true;
        let draining=draining || registry_pending;
        let stopping = task["desiredStatus"] == "STOPPED" && !draining;
        for &index in order.iter().rev() {
            if stopping
                && states[index]
                    .as_ref()
                    .is_some_and(|v| v["State"]["Running"] == true)
                && dependencies::can_stop(index, definitions, &states)
            {
                let timeout = definitions[index]["stopTimeout"]
                    .as_u64()
                    .filter(|v| *v > 0)
                    .unwrap_or(30)
                    .to_string();
                // Use the inspected immutable ID so replacing a container
                // with the same name cannot redirect an accepted stop.
                let id = required(states[index].as_ref().expect("running"), "Id")?;
                self.stops
                    .lock()
                    .await
                    .entry(id.to_owned())
                    .or_insert_with(|| {
                        let docker = self.docker.clone();
                        let args = vec!["stop".into(), "-t".into(), timeout, id.to_owned()];
                        tokio::spawn(async move {
                            Self::docker_command(&docker, &args).await.map(|_| ())
                        })
                    });
            }
            let container = &mut task["containers"][index];
            if let Some(state) = &states[index] {
                container["healthStatus"] =
                    json!(health::container_status(&definitions[index], state));
                container["runtimeId"] = state["Id"].clone();
                if let Some(digest) =
                    state["Config"]["Labels"]["aws-emulated.ecs.image-digest"].as_str()
                {
                    container["imageDigest"] = json!(digest);
                }
                container["lastStatus"] = json!(if state["State"]["Running"] == true {
                    "RUNNING"
                } else if state["State"]["Status"] == "created" && !stopping {
                    "PENDING"
                } else {
                    "STOPPED"
                });
                if state["State"]["Status"] == "exited" {
                    container["exitCode"] = state["State"]["ExitCode"].clone();
                }
                let mut bindings = vec![];
                if let Some(ports) = state["NetworkSettings"]["Ports"].as_object() {
                    for (key, values) in ports {
                        let Some((port, protocol)) = key.split_once('/') else {
                            continue;
                        };
                        for binding in values.as_array().into_iter().flatten() {
                            bindings.push(json!({"bindIP":binding["HostIp"],"hostPort":binding["HostPort"].as_str().and_then(|v|v.parse::<u16>().ok()),"containerPort":port.parse::<u16>().ok(),"protocol":protocol}));
                        }
                    }
                }
                if internal["definition"]["networkMode"] == "host" {
                    for port in definitions[index]["portMappings"]
                        .as_array()
                        .expect("ports")
                    {
                        bindings.push(json!({"bindIP":"0.0.0.0","containerPort":port["containerPort"],"hostPort":port["hostPort"],"protocol":port["protocol"]}));
                    }
                }
                container["networkBindings"] = json!(bindings);
            } else if stopping {
                container["lastStatus"] = json!("STOPPED");
            }
        }
        task["healthStatus"] = json!(health::task_status(
            definitions,
            task["containers"].as_array().expect("containers")
        ));
        let waiting = states
            .iter()
            .any(|v| v.as_ref().is_none_or(|v| v["State"]["Status"] == "created"));
        if task.get("startedAt").is_none()
            && (!waiting || stopping)
            && let Some(started) = states
                .iter()
                .flatten()
                .filter_map(dependencies::started_at)
                .max_by(f64::total_cmp)
        {
            task["startedAt"] = json!(started);
        }
        let stopped = stopping
            && !states
                .iter()
                .flatten()
                .any(|v| v["State"]["Running"] == true);
        task["lastStatus"] = json!(if draining {
            "DEACTIVATING"
        } else if stopped {
            "STOPPED"
        } else if stopping {
            "STOPPING"
        } else if waiting {
            "PENDING"
        } else {
            "RUNNING"
        });
        if stopped {
            if task.get("stoppedAt").is_none() {
                task["stoppedAt"] = json!(now());
                task["executionStoppedAt"] = json!(now());
            }
        } else if !stopping && task.get("connectivityAt").is_none() {
            task["connectivity"] = json!("CONNECTED");
            task["connectivityAt"] = json!(now());
        }
        // StopTask wins over a concurrent observation of RUNNING.
        {
            let mut db = self.store.lock()?;
            let tx = db.transaction()?;
            let latest: String =
                tx.query_row("SELECT document FROM ecs_tasks WHERE arn=?1", [&arn], |r| {
                    r.get(0)
                })?;
            let latest: Value = serde_json::from_str(&latest)?;
            if latest["desiredStatus"] == "STOPPED" && task["desiredStatus"] != "STOPPED" {
                return Ok(());
            }
            task["tags"] = latest["tags"].clone();
            if latest["desiredStatus"] == "STOPPED"
                && matches!(
                    latest["stopCode"].as_str(),
                    Some("UserInitiated" | "ServiceSchedulerInitiated")
                )
            {
                for field in ["stopCode", "stoppedReason", "stoppingAt"] {
                    if let Some(value) = latest.get(field) {
                        task[field] = value.clone();
                    }
                }
            }
            balancers::register(&tx, &task, &internal)?;
            discovery::sync(&tx, &task, &internal)?;
            if task != latest {
                task["version"] = json!(latest["version"].as_u64().unwrap_or(0) + 1);
                save_task(&tx, &task)?;
            }
            tx.commit()?;
        }
        #[cfg(feature = "discovery")]
        if let Err(error)=balancers::discovered::register(self,&task,&internal).await {
            tracing::warn!(%arn,%error,"ECS target registration will retry");
        }
        #[cfg(feature="discovery")]
        if let Err(error)=discovery::discovered::sync(self,&task,&internal).await {
            tracing::warn!(%arn,%error,"ECS Cloud Map registration will retry");
        }
        for ((name, state), container) in names.iter().zip(&states).zip(definitions) {
            if let Some(value) = state
                && value["State"]["StartedAt"]
                    .as_str()
                    .is_some_and(|v| !v.starts_with("0001-"))
            {
                logs::sync(
                    self,
                    &task,
                    container,
                    name,
                    value,
                    stopped || value["State"]["Status"] == "exited",
                )
                .await?;
            }
        }
        if stopped {
            for (name, state) in names.iter().zip(&states) {
                if state.is_some() {
                    self.command(&["rm".into(), "-v".into(), name.clone()])
                        .await?;
                }
                logs::forget(self, name)?;
            }
            if forward::configured(&internal) {
                forward::cleanup(self, &task, &internal).await?;
            }
            volumes::cleanup(self, &task, &internal).await?;
            if internal["network"].is_object() {
                network::cleanup(self, &task, &internal["network"]).await?;
            }
            credentials::cleanup_bridge(self, &task, &internal).await?;
            images::cleanup(self, &task).await?;
            if let Some(native) = &self.native {
                native.release(&arn).await?;
                self.store.lock()?.execute("DELETE FROM ecs_native_sources WHERE task=?1", [&arn])?;
            }
            #[cfg(feature = "discovery")]
            network::release_discovered(self, &task, &internal["network"]).await?;
            let mut db = self.store.lock()?;
            let tx = db.transaction()?;
            if internal["network"].is_object() {
                network::release(&tx, &task, &internal["network"])?;
                tx.execute("UPDATE ecs_tasks SET document=json_set(document,'$.attachments[0].status','DELETED') WHERE arn=?1", [&arn])?;
            }
            tx.execute(
                "UPDATE ecs_tasks SET internal=json_set(internal,'$.cleaned',json('true')) WHERE arn=?1",
                params![arn],
            )?;
            definitions::purge(&tx)?;
            tx.commit()?;
        }
        Ok(())
    }
    async fn create_container(
        &self,
        name: &str,
        arn: &str,
        container: &Value,
        overrides: &Value,
        internal: &Value,
        secrets: &[(String, String)],
    ) -> Result<(), Error> {
        let definition = &internal["definition"];
        let network = &internal["network"];
        let network_mode = if network.is_object() {
            format!("container:{}", required(network, "anchor")?)
        } else if definition["networkMode"] == "bridge"
            && self.native.is_none()
            && internal["credentials"]["network"].is_object()
        {
            required(&internal["credentials"]["network"], "name")?.into()
        } else {
            required(definition, "networkMode")?.to_owned()
        };
        let mut config = json!({
            "Image":required(container,"image")?,
            "Labels":{}, "Env":[], "ExposedPorts":{},
            "HostConfig":{"NetworkMode":network_mode,"PortBindings":{},"ReadonlyRootfs":container["readonlyRootFilesystem"]==true}
        });
        volumes::mounts(container, internal, &mut config);
        if let Some(address) =
            internal["credentials"]["containerAddresses"][required(container, "name")?].as_str()
            && self.native.is_none()
        {
            config["NetworkingConfig"] =
                json!({"EndpointsConfig":{network_mode:{"IPAMConfig":{"LinkLocalIPs":[address]}}}});
        }
        if let Some(check) = container.get("healthCheck") {
            config["Healthcheck"] = health::docker(check);
            let command = check["command"].as_array().expect("validated health command");
            if self.docker.native() && command[0] == "CMD" && command.len() > 2 {
                // Podman's compatibility API joins Test and splits CMD on whitespace.
                // Its JSON argv input preserves arguments and keeps direct execution.
                config["Healthcheck"]["Test"] = json!([serde_json::to_string(&command[1..])?]);
            }
        }
        if self.logging_enabled() || container.get("logConfiguration").is_some() {
            let size = container["logConfiguration"]["options"]["max-buffer-size"]
                .as_str()
                .unwrap_or("10m");
            config["HostConfig"]["LogConfig"] = json!({"Type":if self.docker.native() { "json-file" } else { "local" },"Config":{"max-size":"1m","max-file":"2","mode":"non-blocking","max-buffer-size":size}});
        }
        let container_override = overrides["containerOverrides"]
            .as_array()
            .and_then(|v| v.iter().find(|v| v["name"] == container["name"]));
        // Shared task budgets are advisory locally. Applying the entire budget to
        // each container neither enforces the aggregate nor models init containers.
        let single_container = definition["containerDefinitions"]
            .as_array()
            .expect("containers")
            .len() == 1;
        let memory = container_override
            .and_then(|v| v["memory"].as_u64())
            .or_else(|| container["memory"].as_u64())
            .or_else(|| {
                definition["memory"]
                    .as_str()
                    .and_then(|v| v.parse().ok())
                    .filter(|_| single_container)
            });
        for (field, size) in [
            // Native development tasks keep their declared budgets in ECS, but
            // may use spare VM capacity without being killed by a hard limit.
            ("Memory", memory.filter(|_| !self.docker.native())),
            (
                "MemoryReservation",
                container_override
                    .and_then(|v| v["memoryReservation"].as_u64())
                    .or_else(|| container["memoryReservation"].as_u64()),
            ),
        ] {
            if let Some(size) = size {
                config["HostConfig"][field] = json!(
                    size.checked_mul(1024 * 1024)
                        .ok_or_else(|| invalid("Container memory is too large"))?
                );
            }
        }
        let cpu = container_override
            .and_then(|v| v["cpu"].as_u64())
            .or_else(|| container["cpu"].as_u64())
            .unwrap_or(0);
        config["HostConfig"]["CpuShares"] = json!(cpu.max(2));
        if let Some(cpu) = definition["cpu"]
            .as_str()
            .and_then(|v| v.parse::<u64>().ok())
            .filter(|_| single_container && !self.docker.native())
        {
            config["HostConfig"]["NanoCpus"] = json!(
                cpu.checked_mul(1_000_000_000)
                    .ok_or_else(|| invalid("Task CPU is too large"))?
                    / 1024
            );
        }
        for (field, key) in [
            ("user", "User"),
            ("workingDirectory", "WorkingDir"),
            ("hostname", "Hostname"),
        ] {
            if let Some(value) = container[field].as_str() {
                config[key] = json!(value);
            }
        }
        let mut environment = container["environment"]
            .as_array()
            .cloned()
            .unwrap_or_default();
        if let Some(extra) = container_override.and_then(|v| v["environment"].as_array()) {
            for env in extra {
                environment.retain(|v| v["name"] != env["name"]);
                environment.push(env.clone());
            }
        }
        for (name, value) in secrets {
            environment.retain(|v| v["name"] != *name);
            environment.push(json!({"name":name,"value":value}));
        }
        let mut defaults = vec![
            (
                "AWS_REGION",
                arn.split(':').nth(3).unwrap_or("us-east-1").to_owned(),
            ),
            (
                "AWS_DEFAULT_REGION",
                arn.split(':').nth(3).unwrap_or("us-east-1").to_owned(),
            ),
            (
                "AWS_EXECUTION_ENV",
                if internal["launchType"] == "FARGATE" {
                    "AWS_ECS_FARGATE"
                } else {
                    "AWS_ECS_EC2"
                }
                .to_owned(),
            ),
        ];
        if let Some(endpoint) = internal["endpoint"].as_str() {
            defaults.push(("AWS_ENDPOINT_URL", self.runtime_endpoint(endpoint)?));
        }
        if let (Some(token), Some(endpoint)) = (internal["agentToken"].as_str(), internal["endpoint"].as_str()) {
            let endpoint = if internal["credentials"].is_object() {
                if definition["networkMode"] == "host" && self.native.is_none() {
                    let port = internal["credentials"]["proxyPort"].as_u64()
                        .ok_or_else(|| Error::internal("Missing credential proxy port"))?;
                    format!("http://127.0.0.1:{port}")
                } else { "http://169.254.170.2".into() }
            } else {
                self.runtime_endpoint(endpoint)?
            };
            defaults.push(("ECS_AGENT_URI", format!("{endpoint}/api/{token}")));
        }
        let custom_credentials_endpoint = environment.iter().any(|v| {
            matches!(
                v["name"].as_str(),
                Some(
                    "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI" | "AWS_CONTAINER_CREDENTIALS_FULL_URI"
                )
            )
        });
        if internal["credentials"].is_object() {
            if !custom_credentials_endpoint {
                let path = format!(
                    "/v2/credentials/{}-{}",
                    required(&internal["credentials"], "id")?,
                    required(&internal["credentials"], "token")?
                );
                if definition["networkMode"] == "host" && self.native.is_none() {
                    let port = internal["credentials"]["proxyPort"]
                        .as_u64()
                        .ok_or_else(|| Error::internal("Missing credential proxy port"))?;
                    defaults.push((
                        "AWS_CONTAINER_CREDENTIALS_FULL_URI",
                        format!("http://127.0.0.1:{port}{path}"),
                    ));
                } else {
                    defaults.push(("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI", path));
                }
            }
        } else if !custom_credentials_endpoint {
            defaults.push((
                "AWS_ACCESS_KEY_ID",
                arn.split(':').nth(4).unwrap_or("000000000000").to_owned(),
            ));
            defaults.push(("AWS_SECRET_ACCESS_KEY", "test".into()));
        }
        #[cfg(feature = "discovery")]
        if !environment.iter().any(|v|v["name"] == "AWS_ENDPOINT_URL") {
            if let (Some(services), Some(endpoint)) = (&self.discovered, internal["endpoint"].as_str()) {
                for (key,value) in services.environment(&self.runtime_endpoint(endpoint)?)? {
                    if !environment.iter().any(|v|v["name"] == key) {
                        environment.push(json!({"name":key,"value":value}));
                    }
                }
            }
        }
        for (key, value) in defaults {
            if !environment.iter().any(|v| v["name"] == key) {
                environment.push(json!({"name":key,"value":value}));
            }
        }
        config["Env"] = json!(
            environment
                .iter()
                .map(|env| {
                    Ok(format!(
                        "{}={}",
                        required(env, "name")?,
                        env["value"]
                            .as_str()
                            .ok_or_else(|| invalid("Invalid environment override"))?
                    ))
                })
                .collect::<Result<Vec<_>, Error>>()?
        );
        if let Some(labels) = container["dockerLabels"].as_object() {
            for (key, value) in labels {
                config["Labels"][key] = json!(
                    value
                        .as_str()
                        .ok_or_else(|| invalid("Invalid Docker label"))?
                );
            }
        }
        config["Labels"]["aws-emulated.ecs.owner"] = json!(self.owner);
        config["Labels"]["aws-emulated.ecs.task"] = json!(arn);
        if self.docker.native()
            && matches!(definition["networkMode"].as_str(), Some("bridge" | "host"))
        {
            config["Labels"]["aws-emulated.ecs.ports"] = json!(container["portMappings"].to_string());
        }
        if definition["networkMode"] == "bridge" {
            for port in container["portMappings"].as_array().expect("ports") {
                let key = format!(
                    "{}/{}",
                    port["containerPort"].as_u64().unwrap_or(0),
                    required(port, "protocol")?
                );
                config["ExposedPorts"][&key] = json!({});
                config["HostConfig"]["PortBindings"][&key] = json!([{"HostIp":if self.docker.native() { "0.0.0.0" } else { "127.0.0.1" },"HostPort":port["hostPort"].as_u64().unwrap_or(0).to_string()}]);
            }
        }
        if let Some(entry) = container.get("entryPoint") {
            let entry = arguments(entry, 100)?;
            if !entry.is_empty() {
                config["Entrypoint"] = json!(entry);
            }
        }
        if let Some(command) = container_override
            .and_then(|v| v.get("command"))
            .or_else(|| container.get("command"))
        {
            config["Cmd"] = json!(arguments(command, 1000)?);
        }
        let platform = definition["runtimePlatform"]["cpuArchitecture"]
            .as_str()
            .map(|arch| {
                if arch == "ARM64" {
                    "linux/arm64"
                } else {
                    "linux/amd64"
                }
            });
        let local_image = images::pin(self, arn, container, internal).await?;
        if let Some(image) = &local_image {
            config["Image"] = json!(images::load(self, image).await?);
            config["Labels"]["aws-emulated.ecs.image-digest"] = image
                .get("SourceDigest")
                .unwrap_or(&image["Digest"])
                .clone();
        }
        let mut path = format!("/containers/create?name={name}");
        if let Some(platform) = platform {
            path.push_str(&format!("&platform={platform}"));
        }
        let mut pulled = false;
        loop {
            if self.native.is_some()
                && let Ok(bytes) = self.command(&["image".into(), "inspect".into(), required(&config, "Image")?.into()]).await
            {
                let image: Value = serde_json::from_slice(&bytes)?;
                native::trust::environment(&mut config, &image[0], internal).await?;
                for key in native::trust::VARIABLES {
                    let prefix = format!("{key}=");
                    if !config["Env"].as_array().into_iter().flatten()
                        .chain(image[0]["Config"]["Env"].as_array().into_iter().flatten())
                        .any(|v| v.as_str().is_some_and(|v| v.starts_with(&prefix)))
                    {
                        config["Env"].as_array_mut().expect("environment")
                            .push(json!(format!("{prefix}{}", native::trust::BUNDLE)));
                    }
                }
            }
            let (status, bytes) = tokio::time::timeout(
                Duration::from_secs(120),
                crate::docker::request_engine(
                    &self.docker,
                    axum::http::Method::POST,
                    &path,
                    serde_json::to_vec(&config)?,
                ),
            )
            .await
            .map_err(|_| Error::new("DockerOperationTimedOut", "Docker operation timed out"))??;
            if status.is_success() {
                return Ok(());
            }
            let response: Value = serde_json::from_slice(&bytes)?;
            let message = response["message"]
                .as_str()
                .unwrap_or("Container creation failed");
            if !pulled
                && local_image.is_none()
                && status == axum::http::StatusCode::NOT_FOUND
                && message.to_ascii_lowercase().starts_with("no such image:")
            {
                let mut args = vec!["pull".into()];
                if let Some(platform) = platform {
                    args.extend(["--platform".into(), platform.into()]);
                }
                args.push(required(container, "image")?.into());
                self.command(&args).await?;
                pulled = true;
                continue;
            }
            return Err(Error::internal(format!(
                "Docker failed: {}",
                message.chars().take(2048).collect::<String>()
            )));
        }
    }
}
pub(super) fn load_task(db: &Connection, ctx: &Context, cluster: &str, id: &str) -> Result<Value, Error> {
    let arn = if id.starts_with("arn:") {
        id.to_owned()
    } else {
        format!("{}/{}", cluster.replacen(":cluster/", ":task/", 1), id)
    };
    let current = (!id.starts_with("arn:")).then(||super::arn(ctx,"task",&format!("{}/{id}",cluster.rsplit('/').next().expect("cluster name"))));
    let saved:Option<String>=db.query_row("SELECT document FROM ecs_tasks WHERE account=?1 AND region=?2 AND cluster=?3 AND (arn=?4 OR arn=?5) ORDER BY arn=?4 DESC LIMIT 1",params![ctx.account,ctx.region,cluster,arn,current],|r|r.get(0)).optional()?;
    serde_json::from_str(&saved.ok_or_else(|| invalid("Task not found"))?).map_err(Into::into)
}
pub(super) fn save_task(db: &Connection, task: &Value) -> Result<(), Error> {
    if task["lastStatus"] == "STOPPED" {
        credentials::revoke(db, required(task, "taskArn")?)?;
    }
    db.execute(
        "UPDATE ecs_tasks SET document=?1 WHERE arn=?2",
        params![task.to_string(), required(task, "taskArn")?],
    )?;
    Ok(())
}
pub(super) fn validate_launch(db: &Connection, ctx: &Context, input: &Value, definition: &Value) -> Result<(), Error> {
    let launch = capacity::launch(db, ctx, input)?;
    if input
        .get("launchType")
        .is_some_and(|v| v.as_str().is_none())
    {
        return Err(invalid("Invalid launchType"));
    }
    if !matches!(launch, "EC2" | "FARGATE" | "MANAGED_INSTANCES") {
        return Err(Error::unsupported("ECS launch type"));
    }
    if launch == "MANAGED_INSTANCES" && !definition["compatibilities"].as_array().is_some_and(|v|v.iter().any(|v|v=="MANAGED_INSTANCES")) {return Err(invalid("Task definition is not compatible with MANAGED_INSTANCES"));}
    if launch == "FARGATE"
        && !definition["compatibilities"]
            .as_array()
            .is_some_and(|v| v.iter().any(|v| v == "FARGATE"))
    {
        return Err(invalid("Task definition is not compatible with FARGATE"));
    }
    if definition["networkMode"] == "awsvpc" {
        network::validate(input)?;
        if launch != "FARGATE"
            && input["networkConfiguration"]["awsvpcConfiguration"]["assignPublicIp"] == "ENABLED"
        {
            return Err(invalid("Automatic public IP assignment requires FARGATE"));
        }
    } else if input.get("networkConfiguration").is_some() {
        return Err(invalid("networkConfiguration requires awsvpc networking"));
    }
    if let Some(version) = input.get("platformVersion") {
        if launch != "FARGATE" {
            return Err(invalid("platformVersion requires FARGATE"));
        }
        if !matches!(version.as_str(), Some("LATEST" | "1.4.0")) {
            return Err(Error::unsupported("Fargate platform version"));
        }
    }
    for field in [
        "placementConstraints",
        "placementStrategy",
        "volumeConfigurations",
    ] {
        if input.get(field).is_some() {
            return Err(Error::unsupported(&format!("ECS RunTask {field}")));
        }
    }
    if input["enableExecuteCommand"] == true {
        return Err(Error::unsupported("ECS Exec"));
    }
    if input
        .get("propagateTags")
        .is_some_and(|v| !matches!(v.as_str(), Some("NONE" | "TASK_DEFINITION")))
    {
        return Err(invalid("Invalid propagateTags"));
    }
    if definition.get("taskRoleArn").is_some() {
        if definition["networkMode"] == "none" {
            return Err(Error::unsupported("ECS task roles require network access"));
        }
    }
    Ok(())
}

pub(super) fn validate_run(db: &Connection, ctx: &Context, input: &Value, definition: &Value) -> Result<(), Error> {
    validate_launch(db, ctx, input, definition)?;
    let launch = capacity::launch(db, ctx, input)?;
    for field in [
        "pidMode",
        "ipcMode",
        "proxyConfiguration",
        "ephemeralStorage",
    ] {
        if definition.get(field).is_some() {
            return Err(Error::unsupported(&format!(
                "ECS task execution with {field}"
            )));
        }
    }
    volumes::validate_run(definition)?;
    for container in definition["containerDefinitions"]
        .as_array()
        .expect("containers")
    {
        logs::validate(container, launch)?;
        secrets::validate(container)?;
        health::validate(container)?;
        dependencies::validate_timeouts(container)?;
        restart::validate(container)?;
        for field in [
            "environmentFiles",
            "repositoryCredentials",
            "links",
            "firelensConfiguration",
            "systemControls",
            "ulimits",
            "resourceRequirements",
            "credentialSpecs",
            "extraHosts",
            "dockerSecurityOptions",
            "dnsServers",
            "dnsSearchDomains",
        ] {
            if container
                .get(field)
                .is_some_and(|v| !v.as_array().is_some_and(Vec::is_empty))
            {
                return Err(Error::unsupported(&format!(
                    "ECS container execution with {field}"
                )));
            }
        }
        if let Some(parameters) = container.get("linuxParameters")
            && !parameters.as_object().is_some_and(|v| {
                v.iter()
                    .all(|(key, value)| key == "initProcessEnabled" && value == false)
            })
        {
            return Err(Error::unsupported("ECS container Linux parameters"));
        }
        for field in [
            "privileged",
            "interactive",
            "pseudoTerminal",
            "disableNetworking",
        ] {
            if container[field] == true {
                return Err(Error::unsupported(&format!("ECS container {field}")));
            }
        }
        if container["dockerLabels"]
            .as_object()
            .is_some_and(|v| v.keys().any(|k| k.starts_with("aws-emulated.ecs.")))
        {
            return Err(invalid("Docker ownership labels are reserved"));
        }
    }
    if let Some(overrides) = input.get("overrides") {
        if !overrides.is_object() {
            return Err(invalid("Invalid overrides"));
        }
        if overrides.to_string().chars().count() > 8192 {
            return Err(invalid("Overrides must not exceed 8192 characters"));
        }
        if overrides
            .as_object()
            .expect("object")
            .iter()
            .any(|(key, value)| match key.as_str() {
                "containerOverrides" | "cpu" | "memory" => false,
                "executionRoleArn" | "taskRoleArn" => {
                    !value.as_str().is_some_and(|v| v.trim().is_empty())
                }
                _ => true,
            })
        {
            return Err(Error::unsupported("ECS task-level overrides"));
        }
        if let Some(containers) = overrides.get("containerOverrides") {
            for container in containers
                .as_array()
                .ok_or_else(|| invalid("Invalid container overrides"))?
            {
                // ECS allows an empty override; a name is required only when
                // overriding container settings.
                if container.as_object().is_some_and(|v| v.is_empty()) {
                    continue;
                }
                for field in ["cpu", "memory", "memoryReservation"] {
                    if let Some(v) = container.get(field)
                        && !v.as_u64().is_some_and(|v| field == "cpu" || v > 0)
                    {
                        return Err(invalid("Invalid container resource override"));
                    }
                }
                if let Some(command) = container.get("command") {
                    arguments(command, 1000)?;
                }
                if let Some(environment) = container.get("environment") {
                    for variable in environment
                        .as_array()
                        .ok_or_else(|| invalid("Invalid environment override"))?
                    {
                        required(variable, "name")?;
                        if variable["value"].as_str().is_none() {
                            return Err(invalid("Environment overrides must be strings"));
                        }
                    }
                }
                let name = required(container, "name")?;
                if !definition["containerDefinitions"]
                    .as_array()
                    .expect("containers")
                    .iter()
                    .any(|v| v["name"] == name)
                {
                    return Err(invalid("Override container does not exist"));
                }
                if container
                    .as_object()
                    .ok_or_else(|| invalid("Invalid container override"))?
                    .keys()
                    .any(|k| {
                        !matches!(
                            k.as_str(),
                            "name"
                                | "command"
                                | "environment"
                                | "cpu"
                                | "memory"
                                | "memoryReservation"
                        )
                    })
                {
                    return Err(Error::unsupported("ECS container override field"));
                }
            }
        }
        let mut reserved_cpu = 0u64;
        let mut reserved_memory = 0u64;
        for container in definition["containerDefinitions"]
            .as_array()
            .expect("containers")
        {
            let custom = overrides["containerOverrides"]
                .as_array()
                .and_then(|items| items.iter().find(|v| v["name"] == container["name"]));
            let resource = |field: &str| {
                custom
                    .and_then(|v| v[field].as_u64())
                    .or_else(|| container[field].as_u64())
            };
            let hard = resource("memory");
            let soft = resource("memoryReservation");
            if let (Some(hard), Some(soft)) = (hard, soft)
                && soft > hard
            {
                return Err(invalid("memoryReservation cannot exceed memory"));
            }
            if let (Some(hard), Some(limit)) = (
                hard,
                definition["memory"]
                    .as_str()
                    .and_then(|v| v.parse::<u64>().ok()),
            ) && hard > limit
            {
                return Err(invalid("Container memory cannot exceed task memory"));
            }
            reserved_cpu = reserved_cpu
                .checked_add(resource("cpu").unwrap_or(0))
                .ok_or_else(|| invalid("Container CPU is too large"))?;
            reserved_memory = reserved_memory
                .checked_add(soft.or(hard).unwrap_or(0))
                .ok_or_else(|| invalid("Container memory is too large"))?;
        }
        for (field, total) in [("cpu", reserved_cpu), ("memory", reserved_memory)] {
            if definition[field]
                .as_str()
                .and_then(|v| v.parse::<u64>().ok())
                .is_some_and(|limit| total > limit)
            {
                return Err(invalid(format!(
                    "Container reservations exceed task {field}"
                )));
            }
        }
    }
    Ok(())
}

fn arguments(value: &Value, max: usize) -> Result<Vec<String>, Error> {
    value
        .as_array()
        .filter(|v| v.len() <= max)
        .ok_or_else(|| invalid("Invalid command arguments"))?
        .iter()
        .map(|v| {
            v.as_str()
                .map(str::to_owned)
                .ok_or_else(|| invalid("Command arguments must be strings"))
        })
        .collect()
}

impl Drop for Tasks {
    fn drop(&mut self) {
        for request in self.stops.get_mut().values() {
            request.abort();
        }
    }
}

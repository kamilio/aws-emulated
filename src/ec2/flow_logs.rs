//! Aggregate observed traffic in memory and deliver bounded batches to CloudWatch Logs.
use super::*;
use std::{
    collections::HashMap,
    net::{IpAddr, SocketAddr},
    sync::{
        Mutex, Weak,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
const DEFAULT_FORMAT: &str = "${version} ${account-id} ${interface-id} ${srcaddr} ${dstaddr} ${srcport} ${dstport} ${protocol} ${packets} ${bytes} ${start} ${end} ${action} ${log-status}";
const FIELDS: &[&str] = &[
    "version",
    "account-id",
    "interface-id",
    "srcaddr",
    "dstaddr",
    "srcport",
    "dstport",
    "protocol",
    "packets",
    "bytes",
    "start",
    "end",
    "action",
    "log-status",
    "vpc-id",
    "subnet-id",
    "region",
    "flow-direction",
    "type",
    "pkt-srcaddr",
    "pkt-dstaddr",
];
pub(super) fn handles(action: &str) -> bool {
    matches!(
        action,
        "CreateFlowLogs" | "DescribeFlowLogs" | "DeleteFlowLogs"
    )
}
pub(super) fn control(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    match action {
        "DescribeFlowLogs" => endpoints::page(
            selected(db, ctx, "flow-log", "FlowLogId", input)?,
            input,
            "flowLogSet",
        ),
        "DeleteFlowLogs" => {
            let ids = values(input, "FlowLogId");
            if ids.is_empty() {
                return Err(invalid("FlowLogId is required"));
            }
            let mut failed = vec![];
            for id in ids {
                match load(db, ctx, "flow-log", &id) {
                    Ok(_) => remove(db, ctx, "flow-log", &id)?,
                    Err(e) => failed
                        .push(json!({"resourceId":id,"error":{"code":e.code,"message":e.message}})),
                }
            }
            Ok(json!({"unsuccessful":failed}))
        }
        _ => {
            if !cfg!(any(feature = "logs", feature = "discovery")) {
                return Err(Error::unsupported(
                    "Flow Logs require CloudWatch Logs or discovery",
                ));
            }
            if input["LogDestinationType"]
                .as_str()
                .is_some_and(|v| v != "cloud-watch-logs")
            {
                return Err(Error::unsupported(
                    "Flow Logs currently deliver to CloudWatch Logs",
                ));
            }
            if input.as_object().into_iter().flatten().any(|(k, _)| {
                k.starts_with("DestinationOptions.") || k.starts_with("TagFieldSpecification.")
            }) || input.get("DeliverCrossAccountRole").is_some()
            {
                return Err(Error::unsupported(
                    "Flow Log destination options and cross-account delivery",
                ));
            }
            let traffic = required(input, "TrafficType")?;
            if !matches!(traffic, "ALL" | "ACCEPT" | "REJECT") {
                return Err(invalid("Invalid TrafficType"));
            }
            let kind = match required(input, "ResourceType")? {
                "VPC" => "vpc",
                "Subnet" => "subnet",
                "NetworkInterface" => "network-interface",
                _ => return Err(Error::unsupported("Flow Log resource type")),
            };
            let interval = input["MaxAggregationInterval"]
                .as_str()
                .unwrap_or("600")
                .parse::<u64>()
                .map_err(|_| invalid("Invalid MaxAggregationInterval"))?;
            if !matches!(interval, 60 | 600) {
                return Err(invalid("MaxAggregationInterval must be 60 or 600"));
            }
            let prefix = format!(
                "arn:{}:logs:{}:{}:log-group:",
                ctx.partition(),
                ctx.region,
                ctx.account
            );
            let group = match (
                input["LogGroupName"].as_str(),
                input["LogDestination"].as_str(),
            ) {
                (Some(_), Some(_)) => {
                    return Err(invalid("Specify LogGroupName or LogDestination"));
                }
                (Some(g), None) => g,
                (None, Some(arn)) => arn
                    .strip_prefix(&prefix)
                    .map(|v| v.strip_suffix(":*").unwrap_or(v))
                    .filter(|v| !v.contains(':'))
                    .ok_or_else(|| {
                        invalid("LogDestination must be a log group in this account and region")
                    })?,
                _ => return Err(invalid("LogGroupName or LogDestination is required")),
            };
            if group.is_empty()
                || group.len() > 512
                || !group
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"_-.#/".contains(&b))
            {
                return Err(invalid("Invalid log group name"));
            }
            let role = required(input, "DeliverLogsPermissionArn")?;
            if !role.starts_with(&format!(
                "arn:{}:iam::{}:role/",
                ctx.partition(),
                ctx.account
            )) {
                return Err(invalid("Delivery role must be in this account"));
            }
            let format = input["LogFormat"].as_str().unwrap_or(DEFAULT_FORMAT);
            if format.is_empty() || format.len() > 1024 {
                return Err(invalid("Invalid LogFormat"));
            }
            for field in format.split_whitespace() {
                if !field
                    .strip_prefix("${")
                    .and_then(|v| v.strip_suffix('}'))
                    .is_some_and(|v| FIELDS.contains(&v))
                {
                    return Err(Error::unsupported("Flow Log format field"));
                }
            }
            let ids = values(input, "ResourceId");
            if ids.is_empty() {
                return Err(invalid("ResourceId is required"));
            }
            if let Some(token) = input["ClientToken"].as_str() {
                let prior:Option<(String,String)>=db.query_row("SELECT document,attributes FROM ec2_resources WHERE account=?1 AND region=?2 AND kind='flow-log-request' AND id=?3",params![ctx.account,ctx.region,token],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
                if let Some((result, request)) = prior {
                    if serde_json::from_str::<Value>(&request)? != *input {
                        return Err(Error::new(
                            "IdempotentParameterMismatch",
                            "ClientToken was used with different parameters",
                        ));
                    }
                    return Ok(serde_json::from_str(&result)?);
                }
            }
            let mut created = vec![];
            let mut failed = vec![];
            for resource in ids {
                if let Err(e) = load(db, ctx, kind, &resource) {
                    failed.push(
                        json!({"resourceId":resource,"error":{"code":e.code,"message":e.message}}),
                    );
                    continue;
                }
                let id = new_id("fl");
                let doc = json!({"flowLogId":id,"resourceId":resource,"trafficType":traffic,"logGroupName":group,"logDestination":format!("{prefix}{group}"),"logDestinationType":"cloud-watch-logs","deliverLogsPermissionArn":role,"flowLogStatus":"ACTIVE","deliverLogsStatus":"SUCCESS","creationTime":chrono::Utc::now().to_rfc3339(),"logFormat":format,"maxAggregationInterval":interval,"tagSet":tags(input,"vpc-flow-log")?});
                save(db, ctx, "flow-log", &id, &doc)?;
                created.push(id);
            }
            let result = json!({"flowLogIdSet":created,"unsuccessful":failed,"clientToken":input["ClientToken"]});
            if let Some(token) = input["ClientToken"].as_str() {
                save(db, ctx, "flow-log-request", token, &result)?;
                db.execute("UPDATE ec2_resources SET attributes=?1 WHERE account=?2 AND region=?3 AND kind='flow-log-request' AND id=?4",params![input.to_string(),ctx.account,ctx.region,token])?;
            }
            Ok(result)
        }
    }
}
#[derive(Clone, Hash, PartialEq, Eq)]
pub(crate) struct Flow {
    pub account: String,
    pub region: String,
    pub vpc: String,
    pub subnet: String,
    pub interface: String,
    pub source: IpAddr,
    pub destination: IpAddr,
    pub source_port: u16,
    pub destination_port: u16,
    pub protocol: u8,
    pub accepted: bool,
    pub egress: bool,
}
impl Flow {
    pub fn tcp(ctx: &Context, eni: &Value, peer: SocketAddr, port: u16, accepted: bool) -> Self {
        Self {
            account: ctx.account.clone(),
            region: ctx.region.clone(),
            vpc: text(eni, "vpcId").into(),
            subnet: text(eni, "subnetId").into(),
            interface: text(eni, "networkInterfaceId").into(),
            source: peer.ip(),
            destination: text(eni, "privateIpAddress").parse().expect("ENI IP"),
            source_port: peer.port(),
            destination_port: port,
            protocol: 6,
            accepted,
            egress: false,
        }
    }
    pub fn reverse(&self) -> Self {
        Self {
            source: self.destination,
            destination: self.source,
            source_port: self.destination_port,
            destination_port: self.source_port,
            egress: !self.egress,
            ..self.clone()
        }
    }
}
#[derive(Default)]
struct State {
    configs: Vec<(Context, Value)>,
    flows: HashMap<(String, Flow), Aggregate>,
    skipped: HashMap<String, u64>,
}
struct Aggregate {
    start: i64,
    end: i64,
    bytes: u64,
    packets: u64,
}
#[derive(Default)]
pub(crate) struct Recorder {
    enabled: AtomicBool,
    state: Mutex<State>,
}
impl Recorder {
    pub fn enabled(&self) -> bool {
        self.enabled.load(Ordering::Relaxed)
    }
    pub fn record(&self, flow: Flow, bytes: u64, packets: u64) {
        if !self.enabled() {
            return;
        }
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let now = chrono::Utc::now().timestamp();
        for index in 0..state.configs.len() {
            let (ctx, config) = &state.configs[index];
            if ctx.account != flow.account
                || ctx.region != flow.region
                || ![&flow.vpc, &flow.subnet, &flow.interface]
                    .iter()
                    .any(|id| config["resourceId"] == id.as_str())
                || (config["trafficType"] != "ALL"
                    && (config["trafficType"] == "ACCEPT") != flow.accepted)
            {
                continue;
            }
            let id = text(config, "flowLogId").to_owned();
            let key = (id.clone(), flow.clone());
            if state.flows.len() >= 65536 && !state.flows.contains_key(&key) {
                *state.skipped.entry(id).or_default() += 1;
                continue;
            }
            let a = state.flows.entry(key).or_insert(Aggregate {
                start: now,
                end: now,
                bytes: 0,
                packets: 0,
            });
            a.end = now;
            a.bytes = a.bytes.saturating_add(bytes);
            a.packets = a.packets.saturating_add(packets);
        }
    }
    pub fn refresh(&self, app: &App) -> Result<(), Error> {
        let db = app.store.lock()?;
        let mut query =
            db.prepare("SELECT account,region,document FROM ec2_resources WHERE kind='flow-log'")?;
        let rows = query
            .query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        let configs = rows
            .into_iter()
            .map(|(account, region, doc)| {
                Ok((
                    Context {
                        account,
                        region,
                        endpoint: app.endpoint.clone(),
                        identity: None,
                        access_key: String::new(),
                    },
                    serde_json::from_str(&doc)?,
                ))
            })
            .collect::<Result<Vec<_>, Error>>()?;
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let live = configs
            .iter()
            .map(|(_, d)| text(d, "flowLogId"))
            .collect::<std::collections::HashSet<_>>();
        state.flows.retain(|(id, _), _| live.contains(id.as_str()));
        state.skipped.retain(|id, _| live.contains(id.as_str()));
        self.enabled.store(!configs.is_empty(), Ordering::Relaxed);
        state.configs = configs;
        Ok(())
    }
    fn flush(&self, app: &App, force: bool) -> Result<(), Error> {
        let now = chrono::Utc::now().timestamp();
        // Same lock order as refresh: store then aggregation, never the reverse.
        let mut db = app.store.lock()?;
        let tx = db.transaction()?;
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut delivered = vec![];
        for (ctx, config) in &state.configs {
            let id = text(config, "flowLogId");
            let interval = config["maxAggregationInterval"].as_i64().unwrap_or(600);
            let mut streams: BTreeMap<String, Vec<Value>> = BTreeMap::new();
            for ((log, flow), a) in &state.flows {
                if log != id || !force && now < a.start + interval {
                    continue;
                }
                let message = format_record(text(config, "logFormat"), flow, a);
                streams
                    .entry(flow.interface.clone())
                    .or_default()
                    .push(json!({"timestamp":a.end*1000,"message":message}));
                delivered.push((log.clone(), flow.clone()));
            }
            for (stream, events) in streams {
                for batch in events.chunks(100) {
                    aws_mock::native_logs::write(
                        &tx,
                        ctx,
                        text(config, "logGroupName"),
                        &format!("{id}/{stream}"),
                        batch,
                        app.services.is_some(),
                    )?;
                }
            }
        }
        // A full queue is reported explicitly rather than silently pretending all traffic was logged.
        for (id, count) in &state.skipped {
            if *count > 0 {
                if let Some((ctx, config)) =
                    state.configs.iter().find(|(_, d)| d["flowLogId"] == *id)
                {
                    aws_mock::native_logs::write(
                        &tx,
                        ctx,
                        text(config, "logGroupName"),
                        &format!("{id}/delivery"),
                        &[
                            json!({"timestamp":now*1000,"message":format!("2 {} - - - - - - - - {now} {now} - SKIPDATA",ctx.account)}),
                        ],
                        app.services.is_some(),
                    )?;
                }
            }
        }
        tx.commit()?;
        for key in delivered {
            state.flows.remove(&key);
        }
        state.skipped.clear();
        Ok(())
    }
}
fn format_record(format: &str, f: &Flow, a: &Aggregate) -> String {
    format
        .split_whitespace()
        .map(|field| match &field[2..field.len() - 1] {
            "version" => if format == DEFAULT_FORMAT { "2" } else { "5" }.into(),
            "account-id" => f.account.clone(),
            "region" => f.region.clone(),
            "vpc-id" => f.vpc.clone(),
            "subnet-id" => f.subnet.clone(),
            "interface-id" => f.interface.clone(),
            "srcaddr" | "pkt-srcaddr" => f.source.to_string(),
            "dstaddr" | "pkt-dstaddr" => f.destination.to_string(),
            "srcport" => f.source_port.to_string(),
            "dstport" => f.destination_port.to_string(),
            "protocol" => f.protocol.to_string(),
            "packets" => a.packets.to_string(),
            "bytes" => a.bytes.to_string(),
            "start" => a.start.to_string(),
            "end" => a.end.to_string(),
            "action" => if f.accepted { "ACCEPT" } else { "REJECT" }.into(),
            "log-status" => "OK".into(),
            "flow-direction" => if f.egress { "egress" } else { "ingress" }.into(),
            "type" => if f.source.is_ipv4() { "IPv4" } else { "IPv6" }.into(),
            _ => "-".into(),
        })
        .collect::<Vec<String>>()
        .join(" ")
}
pub(crate) async fn monitor(app: Weak<App>) {
    let mut interval = tokio::time::interval(Duration::from_secs(1));
    loop {
        interval.tick().await;
        let Some(app) = app.upgrade() else { return };
        let recorder = app.instances.network.flow_logs();
        if let Err(error) = recorder
            .refresh(&app)
            .and_then(|_| recorder.flush(&app, false))
        {
            tracing::warn!(%error,"VPC Flow Log delivery will retry");
        }
    }
}
pub(crate) fn shutdown(app: &App) {
    if let Err(error) = app.instances.network.flow_logs().flush(app, true) {
        tracing::warn!(%error,"VPC Flow Log shutdown delivery failed");
    }
}

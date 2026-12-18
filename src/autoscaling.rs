mod alarms;
mod catalog;
mod configurations;
mod launch_request;
mod lifecycle;
mod notifications;
mod metrics;
mod membership;
mod policies;
mod refreshes;
pub(crate) mod role;
mod runtime;
mod schedules;
mod target_catalog;
mod targets;
mod warm_pool;
pub(crate) use alarms::monitor as monitor_alarm_cleanup;
pub(crate) use runtime::{monitor, recover};

use crate::App;
#[cfg(feature = "ec2")]
use crate::ec2;
use aws_mock::{Context, Error};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

fn invalid(message: impl Into<String>) -> Error {
    Error::new("ValidationError", message)
}
fn text<'a>(value: &'a Value, key: &str) -> &'a str {
    value[key].as_str().unwrap_or_default()
}
fn required<'a>(value: &'a Value, key: &str) -> Result<&'a str, Error> {
    value[key]
        .as_str()
        .filter(|v| !v.is_empty())
        .ok_or_else(|| invalid(format!("{key} is required")))
}
fn boolean(input: &Value, key: &str, default: bool) -> Result<bool, Error> {
    match input[key].as_str() {
        None => Ok(default),
        Some("true") => Ok(true),
        Some("false") => Ok(false),
        _ => Err(invalid(format!("Invalid {key}"))),
    }
}
fn integer(input: &Value, key: &str, default: i64, min: i64) -> Result<i64, Error> {
    let value = input[key]
        .as_str()
        .map(str::parse::<i64>)
        .transpose()
        .map_err(|_| invalid(format!("Invalid {key}")))?
        .unwrap_or(default);
    if value < min {
        return Err(invalid(format!("Invalid {key}")));
    }
    Ok(value)
}
fn members(input: &Value, prefix: &str) -> Vec<Value> {
    let mut rows = BTreeMap::<usize, Value>::new();
    for (key, value) in input.as_object().into_iter().flatten() {
        if let Some(tail) = key.strip_prefix(&format!("{prefix}.member.")) {
            let (index, field) = tail.split_once('.').unwrap_or((tail, ""));
            if let Ok(index) = index.parse::<usize>() {
                if field.is_empty() {
                    rows.insert(index, value.clone());
                } else {
                    rows.entry(index).or_insert_with(|| json!({}))[field] = value.clone();
                }
            }
        }
    }
    rows.into_values().collect()
}
fn strings(input: &Value, prefix: &str) -> Vec<String> {
    members(input, prefix)
        .into_iter()
        .filter_map(|v| v.as_str().map(str::to_owned))
        .collect()
}
fn load(db: &Connection, ctx: &Context, name: &str) -> Result<(Value, Value), Error> {
    let row:Option<(String,String)>=db.query_row("SELECT document,internal FROM autoscaling_groups WHERE account=?1 AND region=?2 AND name=?3",params![ctx.account,ctx.region,name],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    let (doc, internal) = row.ok_or_else(|| invalid("Auto Scaling group does not exist"))?;
    Ok((
        serde_json::from_str(&doc)?,
        serde_json::from_str(&internal)?,
    ))
}
fn save(db: &Connection, ctx: &Context, group: &Value, internal: &Value) -> Result<(), Error> {
    db.execute("INSERT INTO autoscaling_groups(account,region,name,document,internal) VALUES(?1,?2,?3,?4,?5) ON CONFLICT(account,region,name) DO UPDATE SET document=excluded.document,internal=excluded.internal",params![ctx.account,ctx.region,required(group,"AutoScalingGroupName")?,group.to_string(),internal.to_string()])?;
    Ok(())
}
fn groups(db: &Connection, ctx: &Context) -> Result<Vec<Value>, Error> {
    let mut statement = db.prepare(
        "SELECT document FROM autoscaling_groups WHERE account=?1 AND region=?2 ORDER BY name",
    )?;
    let rows = statement
        .query_map(params![ctx.account, ctx.region], |r| r.get::<_, String>(0))?
        .collect::<Result<Vec<_>, _>>()?;
    rows.iter()
        .map(|r| serde_json::from_str(r).map_err(Into::into))
        .collect()
}
fn paginate(
    ctx: &Context,
    action: &str,
    input: &Value,
    key: &str,
    rows: Vec<Value>,
) -> Result<Value, Error> {
    let limit = input["MaxRecords"]
        .as_str()
        .map(str::parse::<i64>)
        .transpose()
        .map_err(|_| Error::new("MalformedInput", "MaxRecords must be an integer"))?
        .unwrap_or(50);
    if !(1..=100).contains(&limit) {
        return Err(invalid("MaxRecords must be between 1 and 100"));
    }
    let limit = limit as usize;
    let mut selection = input.clone();
    selection
        .as_object_mut()
        .expect("request")
        .remove("NextToken");
    selection
        .as_object_mut()
        .expect("request")
        .remove("MaxRecords");
    let scope = json!([ctx.account, ctx.region, action, selection]);
    let offset = if let Some(token) = input["NextToken"].as_str() {
        let bytes = URL_SAFE_NO_PAD
            .decode(token)
            .map_err(|_| invalid("Invalid NextToken"))?;
        let cursor: Value =
            serde_json::from_slice(&bytes).map_err(|_| invalid("Invalid NextToken"))?;
        if cursor["scope"] != scope {
            return Err(invalid("Invalid NextToken"));
        }
        if action == "DescribeTags" && cursor.get("after").is_some() {
            let Some([group, key]) = cursor["after"].as_array().map(Vec::as_slice) else {
                return Err(invalid("Invalid NextToken"));
            };
            let group = group.as_str().ok_or_else(|| invalid("Invalid NextToken"))?;
            let key = key.as_str().ok_or_else(|| invalid("Invalid NextToken"))?;
            rows.partition_point(|tag| (text(tag, "ResourceId"), text(tag, "Key")) <= (group, key))
        } else {
            // Keep accepting tokens issued before tag pagination used a stable cursor.
            cursor["offset"]
                .as_u64()
                .and_then(|v| usize::try_from(v).ok())
                .ok_or_else(|| invalid("Invalid NextToken"))?
        }
    } else {
        0
    };
    if offset > rows.len() {
        return Err(invalid("Invalid NextToken"));
    }
    let end = offset.saturating_add(limit).min(rows.len());
    let mut result = json!({key:rows[offset..end]});
    if end < rows.len() {
        let cursor = if action == "DescribeTags" {
            json!({"scope":scope,"after":[rows[end - 1]["ResourceId"], rows[end - 1]["Key"]]})
        } else {
            json!({"scope":scope,"offset":end})
        };
        result["NextToken"] = json!(URL_SAFE_NO_PAD.encode(cursor.to_string()));
    }
    Ok(result)
}
fn tag(input: &Value, name: &str) -> Result<Value, Error> {
    let key = required(input, "Key")?;
    if key.len() > 128
        || key.to_ascii_lowercase().starts_with("aws:")
        || text(input, "Value").len() > 256
    {
        return Err(invalid("Invalid tag"));
    }
    Ok(
        json!({"ResourceId":name,"ResourceType":"auto-scaling-group","Key":key,"Value":text(input,"Value"),"PropagateAtLaunch":boolean(input,"PropagateAtLaunch",false)?}),
    )
}
fn configure(
    db: &Connection,
    ctx: &Context,
    group: &mut Value,
    input: &Value,
    create: bool,
    checked: &Value,
) -> Result<(), Error> {
    for (key, value) in input.as_object().expect("request") {
        if !create && key.starts_with("LifecycleHookSpecificationList.") {
            return Err(Error::unsupported(
                "Use PutLifecycleHook to update lifecycle hooks",
            ));
        }
        if [
            "MixedInstancesPolicy.",
            "InstanceId",
            "LoadBalancerNames.",
            "TrafficSources.",
            "InstanceMaintenancePolicy.",
            "AvailabilityZoneImpairmentPolicy.",
            "CapacityReservationSpecification.",
            "InstanceLifecyclePolicy.",
            "Operator.",
        ]
        .iter()
        .any(|prefix| key.starts_with(prefix))
            && value != ""
        {
            return Err(Error::unsupported(key));
        }
    }
    if create || input.get("HealthCheckType").is_some() {
        let health = input["HealthCheckType"].as_str().unwrap_or("EC2");
        if !matches!(health, "EC2" | "ELB") {
            return Err(Error::unsupported("HealthCheckType"));
        }
        group["HealthCheckType"] = json!(health);
    }
    let strategy = "AvailabilityZoneDistribution.CapacityDistributionStrategy";
    if input[strategy]
        .as_str()
        .is_some_and(|value| value != "balanced-best-effort")
    {
        return Err(Error::unsupported(strategy));
    }
    group["AvailabilityZoneDistribution"] =
        json!({"CapacityDistributionStrategy":"balanced-best-effort"});
    for (key, expected) in [
        ("DesiredCapacityType", "units"),
        ("DeletionProtection", "none"),
    ] {
        if input[key].as_str().is_some_and(|v| v != expected) {
            return Err(Error::unsupported(key));
        }
        if input.get(key).is_some() {
            group[key] = json!(expected);
        }
    }
    if boolean(input, "CapacityRebalance", false)?
        || input["MaxInstanceLifetime"]
            .as_str()
            .is_some_and(|v| v != "0")
        || input["PlacementGroup"]
            .as_str()
            .is_some_and(|v| !v.is_empty())
    {
        return Err(Error::unsupported(
            "Capacity rebalance, maximum lifetime and placement groups",
        ));
    }
    for (key, default, min) in [
        ("MinSize", 0, 0),
        ("MaxSize", 0, 0),
        ("DefaultCooldown", 300, 0),
        ("HealthCheckGracePeriod", 0, 0),
    ] {
        if create && matches!(key, "MinSize" | "MaxSize") {
            required(input, key)?;
        }
        if create || input.get(key).is_some() {
            group[key] = json!(integer(input, key, default, min)?);
        }
    }
    if input.get("DefaultInstanceWarmup").is_some() {
        let warmup = integer(input, "DefaultInstanceWarmup", -1, -1)?;
        if warmup == -1 {
            group
                .as_object_mut()
                .expect("group")
                .remove("DefaultInstanceWarmup");
        } else {
            group["DefaultInstanceWarmup"] = json!(warmup);
        }
    }
    let min = group["MinSize"].as_i64().expect("minimum");
    let max = group["MaxSize"].as_i64().expect("maximum");
    if min > max {
        return Err(invalid("MinSize exceeds MaxSize"));
    }
    let previous = group["DesiredCapacity"].as_i64().unwrap_or(min);
    let desired = if input.get("DesiredCapacity").is_some() {
        integer(input, "DesiredCapacity", min, 0)?
    } else {
        previous.clamp(min, max)
    };
    if !(min..=max).contains(&desired) {
        return Err(invalid(
            "DesiredCapacity must be between MinSize and MaxSize",
        ));
    }
    group["DesiredCapacity"] = json!(desired);
    if create || input.get("NewInstancesProtectedFromScaleIn").is_some() {
        group["NewInstancesProtectedFromScaleIn"] =
            json!(boolean(input, "NewInstancesProtectedFromScaleIn", false)?);
    }
    let policies = strings(input, "TerminationPolicies");
    if !policies.is_empty() {
        if policies
            .iter()
            .any(|p| !matches!(p.as_str(), "Default" | "OldestInstance" | "NewestInstance"))
        {
            return Err(Error::unsupported("Termination policy"));
        }
        group["TerminationPolicies"] = json!(policies);
    }
    // The EKS owner validates and owns the immutable launch/network settings.
    // protect_managed permits only capacity, cooldown, protection and termination changes.
    if checked["internal"]["eks"].is_object() {
        return Ok(());
    }
    if let Some(name) = input.get("LaunchConfigurationName") {
        group.as_object_mut().expect("group").remove("LaunchTemplate");
        group["LaunchConfigurationName"] = name.clone();
    }
    let mut template = json!({});
    for field in ["LaunchTemplateId", "LaunchTemplateName", "Version"] {
        if let Some(value) = input.get(format!("LaunchTemplate.{field}")) {
            template[field] = value.clone();
        }
    }
    if !template.as_object().expect("template").is_empty() {
        if input.get("LaunchConfigurationName").is_some() {
            return Err(invalid("Specify either a launch configuration or a launch template"));
        }
        group.as_object_mut().expect("group").remove("LaunchConfigurationName");
        if template.get("LaunchTemplateId").is_some()
            && template.get("LaunchTemplateName").is_some()
        {
            return Err(invalid("Specify one launch template ID or name"));
        }
        if template.get("Version").is_none() {
            template["Version"] = json!("$Default");
        }
        group["LaunchTemplate"] = template;
    }
    let (data, selected) = catalog::template(db, ctx, group, checked)?;
    let managed_image = catalog::managed_image(db, ctx, &data, checked)?;
    if managed_image && !db.query_row("SELECT EXISTS(SELECT 1 FROM autoscaling_groups WHERE account=?1 AND region=?2 AND name=?3 AND json_extract(internal,'$.eks') IS NOT NULL)",params![ctx.account,ctx.region,group["AutoScalingGroupName"].as_str()],|r|r.get::<_,bool>(0))? {
        return Err(Error::unsupported("Managed EKS images cannot launch ordinary Auto Scaling instances"));
    }
    if selected.is_object() {
        group["LaunchTemplate"]["LaunchTemplateId"] = selected["launchTemplateId"].clone();
        group["LaunchTemplate"]["LaunchTemplateName"] = selected["launchTemplateName"].clone();
    }
    if let Some(subnets) = input["VPCZoneIdentifier"].as_str() {
        group["VPCZoneIdentifier"] = json!(
            subnets
                .split(',')
                .map(str::trim)
                .collect::<Vec<_>>()
                .join(",")
        );
    }
    if group.get("VPCZoneIdentifier").is_none() {
        group["VPCZoneIdentifier"] = data["NetworkInterface.1.SubnetId"].clone();
    }
    let subnets = required(group, "VPCZoneIdentifier")?
        .split(',')
        .map(str::trim)
        .collect::<BTreeSet<_>>();
    let mut zones = BTreeSet::new();
    let mut vpc = None;
    for id in subnets {
        let subnet = catalog::resource(db, ctx, "subnet", id, checked).map_err(|error| {
            if error.code == "InvalidSubnetID.NotFound" {
                invalid(format!("Subnet {id} does not exist"))
            } else {
                error
            }
        })?;
        if vpc.as_ref().is_some_and(|v| v != &subnet["vpcId"]) {
            return Err(invalid("Subnets must belong to one VPC"));
        }
        vpc = Some(subnet["vpcId"].clone());
        zones.insert(text(&subnet, "availabilityZone").to_owned());
    }
    let requested_zones = strings(input, "AvailabilityZones");
    if !requested_zones.is_empty()
        && requested_zones.iter().collect::<BTreeSet<_>>() != zones.iter().collect::<BTreeSet<_>>()
    {
        return Err(invalid(
            "AvailabilityZones differ from the selected subnets",
        ));
    }
    group["AvailabilityZones"] = json!(zones);
    let target_groups = strings(input, "TargetGroupARNs");
    if !target_groups.is_empty() {
        targets::validate(db, ctx, group, &target_groups, checked)?;
        group["TargetGroupARNs"] = json!(target_groups.into_iter().collect::<BTreeSet<_>>());
    }
    if let Some(role) = input.get("ServiceLinkedRoleARN") {
        group["ServiceLinkedRoleARN"] = role.clone();
    }
    if let Some(context) = input.get("Context") {
        group["Context"] = context.clone();
    }
    Ok(())
}

fn protect_managed(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<(), Error> {
    if action.starts_with("Describe") {
        return Ok(());
    }
    for group in groups(db, ctx)? {
        let name = required(&group, "AutoScalingGroupName")?;
        let (_, attrs) = load(db, ctx, name)?;
        if attrs.get("eks").is_none() {
            continue;
        }
        let selected = input["AutoScalingGroupName"] == name
            || members(input, "Tags")
                .iter()
                .any(|v| v["ResourceId"] == name)
            || group["Instances"]
                .as_array()
                .into_iter()
                .flatten()
                .any(|v| v["InstanceId"] == input["InstanceId"]);
        if !selected {
            continue;
        }
        if !cfg!(feature = "eks") && attrs["eks"]["remote"] != true {
            return Err(Error::unsupported("EKS worker runtime is not enabled"));
        }
        if !matches!(
            action,
            "UpdateAutoScalingGroup"
                | "SetDesiredCapacity"
                | "DeleteAutoScalingGroup"
                | "SuspendProcesses"
                | "ResumeProcesses"
                | "SetInstanceProtection"
                | "SetInstanceHealth"
                | "CreateOrUpdateTags"
                | "DeleteTags"
        ) {
            return Err(Error::unsupported(
                "This Auto Scaling operation is unavailable for managed EKS workers",
            ));
        }
        if action == "UpdateAutoScalingGroup" {
            for key in input.as_object().expect("request").keys() {
                if !matches!(
                    key.as_str(),
                    "Action"
                        | "Version"
                        | "AutoScalingGroupName"
                        | "MinSize"
                        | "MaxSize"
                        | "DesiredCapacity"
                        | "DefaultCooldown"
                        | "NewInstancesProtectedFromScaleIn"
                ) && !key.starts_with("TerminationPolicies.member.")
                {
                    return Err(Error::unsupported(
                        "Managed EKS launch configuration changes",
                    ));
                }
            }
            if integer(input, "MaxSize", group["MaxSize"].as_i64().unwrap_or(0), 1)? > 1000 {
                return Err(invalid("Managed EKS groups support at most 1000 workers"));
            }
        }
        if attrs.get("eksTask").is_some() {
            let mut error = Error::new(
                "ResourceContention",
                "An EKS scaling handoff is in progress; retry after its owner completes recovery",
            );
            error.status = axum::http::StatusCode::INTERNAL_SERVER_ERROR;
            return Err(error);
        }
    }
    Ok(())
}

pub(crate) async fn handle(
    app: &App,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    // ELBv2 traffic sources share the target catalog, lock and reconciliation path.
    let normalized;
    let (action, input) = if matches!(action, "AttachTrafficSources" | "DetachTrafficSources")
        || (action == "CreateAutoScalingGroup"
            && input
                .as_object()
                .is_some_and(|m| m.keys().any(|k| k.starts_with("TrafficSources."))))
    {
        let sources = members(input, "TrafficSources");
        if sources.is_empty() || (action != "CreateAutoScalingGroup" && sources.len() > 10) {
            return Err(invalid("Specify one to ten traffic sources"));
        }
        let mut request = input.clone();
        request
            .as_object_mut()
            .unwrap()
            .retain(|k, _| !k.starts_with("TrafficSources."));
        let existing = strings(input, "TargetGroupARNs").len();
        for (i, source) in sources.iter().enumerate() {
            let id = required(source, "Identifier")?;
            match text(source, "Type") {
                "elb" | "vpc-lattice" => {
                    return Err(Error::unsupported(
                        "Only ELBv2 traffic sources are supported",
                    ))
                }
                "" if id.contains(":vpc-lattice:") => {
                    return Err(Error::unsupported("VPC Lattice traffic sources"))
                }
                "elbv2" | ""
                    if id.contains(":elasticloadbalancing:") && id.contains(":targetgroup/") => {}
                _ => return Err(invalid("Invalid traffic source type or identifier")),
            }
            request[format!("TargetGroupARNs.member.{}", existing + i + 1)] = json!(id);
        }
        normalized = request;
        (
            match action {
                "AttachTrafficSources" => "AttachLoadBalancerTargetGroups",
                "DetachTrafficSources" => "DetachLoadBalancerTargetGroups",
                _ => action,
            },
            &normalized,
        )
    } else {
        (action, input)
    };
    let _targets = if matches!(
        action,
        "CreateAutoScalingGroup"
            | "UpdateAutoScalingGroup"
            | "AttachLoadBalancerTargetGroups"
            | "DetachLoadBalancerTargetGroups"
            | "EnterStandby"
            | "ExitStandby"
            | "DetachInstances"
            | "AttachInstances"
    ) {
        Some(app.store.autoscaling_targets.lock().await)
    } else {
        None
    };
    let lookup = if action == "DescribeTrafficSources" {
        "DescribeLoadBalancerTargetGroups"
    } else {
        action
    };
    let mut checked = catalog::prepare(app, ctx, lookup, input).await?;
    target_catalog::prepare(app, ctx, action, input, &mut checked).await?;
    role::prepare(app, ctx, action, input, &mut checked).await?;
    let result = handle_checked(app, ctx, action, input, &checked)?;
    if let Some(token) = result["_AlarmUpdate"].as_str() {
        alarms::update(app, ctx, token).await
    } else if action == "DescribePolicies" {
        alarms::describe(app, ctx, result).await
    } else {
        Ok(result)
    }
}
fn new_group(
    db: &Connection,
    ctx: &Context,
    input: &Value,
    checked: &Value,
) -> Result<Value, Error> {
    let name = required(input, "AutoScalingGroupName")?;
    if name.len() > 255 || name.chars().any(char::is_control) || name.starts_with("arn:") {
        return Err(invalid("Invalid AutoScalingGroupName"));
    }
    if db.query_row("SELECT EXISTS(SELECT 1 FROM autoscaling_groups WHERE account=?1 AND region=?2 AND name=?3)",params![ctx.account,ctx.region,name],|r|r.get::<_,bool>(0))? {
        return Err(Error::new(
            "AlreadyExists",
            "Auto Scaling group already exists",
        ));
    }
    let mut group = json!({"AutoScalingGroupName":name,"AutoScalingGroupARN":checked["current"]["AutoScalingGroupARN"],"CreatedTime":chrono::Utc::now().to_rfc3339(),"Instances":[],"SuspendedProcesses":[],"EnabledMetrics":[],"LoadBalancerNames":[],"TargetGroupARNs":[],"TerminationPolicies":["Default"],"Tags":[],"CapacityRebalance":false,"ServiceLinkedRoleARN":format!("arn:{}:iam::{}:role/aws-service-role/autoscaling.amazonaws.com/AWSServiceRoleForAutoScaling",ctx.partition(),ctx.account)});
    configure(db, ctx, &mut group, input, true, checked)?;
    group["Tags"] = json!(
        members(input, "Tags")
            .iter()
            .map(|v| tag(v, name))
            .collect::<Result<Vec<_>, _>>()?
    );
    Ok(group)
}

fn launch_before_terminate(db: &Connection, ctx: &Context) -> Result<bool, Error> {
    let value: Option<String> = db.query_row(
        "SELECT value FROM autoscaling_account_settings WHERE account=?1 AND region=?2 AND name='launchBeforeTerminate'",
        params![ctx.account, ctx.region], |r| r.get(0),
    ).optional()?;
    Ok(value.as_deref() == Some("enabled"))
}

fn handle_checked(
    app: &App,
    ctx: &Context,
    action: &str,
    input: &Value,
    checked: &Value,
) -> Result<Value, Error> {
    let mut db = app.store.lock()?;
    let tx = db.transaction()?;
    if !matches!(
        action,
        "CreateAutoScalingGroup" | "DescribeLoadBalancerTargetGroups" | "DescribeTrafficSources"
    ) && !catalog::unchanged(&tx, ctx, checked)?
    {
        let mut error = Error::new(
            "ResourceContention",
            "Auto Scaling group changed during dependency lookup; retry the request",
        );
        error.status = axum::http::StatusCode::INTERNAL_SERVER_ERROR;
        return Err(error);
    }
    protect_managed(&tx, ctx, action, input)?;
    if action == "StartInstanceRefresh" {
        let (group, _) = load(&tx, ctx, required(input, "AutoScalingGroupName")?)?;
        if group["WarmPoolConfiguration"].is_object() {
            return Err(Error::unsupported("Instance refresh with a warm pool"));
        }
    }
    let result = match action {
        "PutWarmPool" | "DescribeWarmPool" | "DeleteWarmPool" => warm_pool::handle(&tx,ctx,action,input)?,
        "TerminateInstanceInAutoScalingGroup" => membership::terminate(&tx, ctx, input)?,
        "EnterStandby" | "ExitStandby" | "DetachInstances" | "AttachInstances" => membership::handle(&tx,ctx,action,input)?,
        "PutNotificationConfiguration" | "DeleteNotificationConfiguration" | "DescribeNotificationConfigurations" | "DescribeAutoScalingNotificationTypes" => notifications::handle(&tx,ctx,action,input)?,
        "PutLifecycleHook"
        | "DeleteLifecycleHook"
        | "DescribeLifecycleHooks"
        | "DescribeLifecycleHookTypes"
        | "CompleteLifecycleAction"
        | "RecordLifecycleActionHeartbeat" => lifecycle::handle(&tx, ctx, action, input)?,
        "CreateLaunchConfiguration" | "DescribeLaunchConfigurations" | "DeleteLaunchConfiguration" =>
            configurations::handle(&tx, ctx, action, input)?,
        "DescribeAccountLimits" => {
            let count: i64 = tx.query_row(
                "SELECT count(*) FROM autoscaling_groups WHERE account=?1 AND region=?2",
                params![ctx.account, ctx.region],
                |r| r.get(0),
            )?;
            json!({"MaxNumberOfAutoScalingGroups":500,"MaxNumberOfLaunchConfigurations":200,"NumberOfAutoScalingGroups":count,"NumberOfLaunchConfigurations":configurations::count(&tx,ctx)?})
        }
        "DescribeAccountSettings" | "PutAccountSetting" => {
            if input.get("Name").is_some() && text(input, "Name") != "launchBeforeTerminate" {
                return Err(invalid("Unknown account setting"));
            }
            if action == "PutAccountSetting" {
                required(input, "Name")?;
                let value = required(input, "Value")?;
                if !matches!(value, "enabled" | "disabled") {
                    return Err(invalid("launchBeforeTerminate must be enabled or disabled"));
                }
                tx.execute("INSERT INTO autoscaling_account_settings(account,region,name,value) VALUES(?1,?2,'launchBeforeTerminate',?3) ON CONFLICT(account,region,name) DO UPDATE SET value=excluded.value",params![ctx.account,ctx.region,value])?;
                json!({})
            } else {
                paginate(
                    ctx,
                    action,
                    input,
                    "Settings",
                    vec![
                        json!({"Name":"launchBeforeTerminate","Value":if launch_before_terminate(&tx,ctx)? {"enabled"} else {"disabled"},"EnforcementType":"none"}),
                    ],
                )?
            }
        }
        "StartInstanceRefresh" | "DescribeInstanceRefreshes" | "CancelInstanceRefresh" | "RollbackInstanceRefresh" => {
            refreshes::handle(&tx, ctx, action, input, checked)?
        }
        "PutScalingPolicy" | "DescribePolicies" | "DeletePolicy" | "ExecutePolicy" => {
            policies::handle(
                &tx,
                ctx,
                action,
                input,
                app.services
                    .as_ref()
                    .is_some_and(|s| s.endpoint("cloudwatch").is_ok()),
            )?
        }
        "DescribeMetricCollectionTypes"
        | "EnableMetricsCollection"
        | "DisableMetricsCollection" => metrics::handle(&tx, ctx, action, input)?,
        "DescribeAdjustmentTypes" => {
            json!({"AdjustmentTypes":[{"AdjustmentType":"ChangeInCapacity"},{"AdjustmentType":"ExactCapacity"},{"AdjustmentType":"PercentChangeInCapacity"}]})
        }
        "PutScheduledUpdateGroupAction"
        | "DeleteScheduledAction"
        | "DescribeScheduledActions"
        | "BatchPutScheduledUpdateGroupAction"
        | "BatchDeleteScheduledAction" => schedules::handle(&tx, ctx, action, input)?,
        "CreateAutoScalingGroup" => {
            let group = new_group(&tx, ctx, input, checked)?;
            role::local(&tx, ctx, &group, checked)?;
            let mut internal = json!({"memberTimes":{},"nextAttempt":0,"createdWithTargets":group["TargetGroupARNs"],"ec2Generation":checked["generation"],"ec2Owner":if checked["remote"]==true {json!("remote")} else {Value::Null}});
            target_catalog::bind(&mut internal, checked);
            lifecycle::create(&tx, ctx, &group, &mut internal, input)?;
            save(&tx, ctx, &group, &internal)?;
            role::bind(&tx, ctx, &group, checked)?;
            json!({})
        }
        "DescribeAutoScalingGroups" => {
            let names = strings(input, "AutoScalingGroupNames");
            let mut rows = groups(&tx, ctx)?;
            if !names.is_empty() {
                rows.retain(|g| names.iter().any(|n| g["AutoScalingGroupName"] == *n));
            }
            for filter in members(input, "Filters") {
                let name = required(&filter, "Name")?;
                let values = strings(&filter, "Values");
                if !matches!(name, "tag-key" | "tag-value") && !name.starts_with("tag:") {
                    return Err(Error::unsupported("Auto Scaling group filter"));
                }
                rows.retain(|g| {
                    g["Tags"].as_array().into_iter().flatten().any(|t| {
                        if name == "tag-key" {
                            values.iter().any(|v| t["Key"] == *v)
                        } else if name == "tag-value" {
                            values.iter().any(|v| t["Value"] == *v)
                        } else {
                            t["Key"] == name[4..] && values.iter().any(|v| t["Value"] == *v)
                        }
                    })
                });
            }
            if !boolean(input, "IncludeInstances", true)? {
                for row in &mut rows {
                    row.as_object_mut().expect("group").remove("Instances");
                }
            }
            for row in &mut rows {
                row["TrafficSources"] = Value::Array(
                    targets::ids(&row["TargetGroupARNs"])
                        .into_iter()
                        .map(|arn| json!({"Identifier":arn,"Type":"elbv2"}))
                        .collect(),
                );
            }
            paginate(ctx, action, input, "AutoScalingGroups", rows)?
        }
        "UpdateAutoScalingGroup"
        | "SetDesiredCapacity"
        | "DeleteAutoScalingGroup"
        | "SuspendProcesses"
        | "ResumeProcesses"
        | "SetInstanceProtection" => {
            let name = required(input, "AutoScalingGroupName")?;
            let (mut group, mut internal) = load(&tx, ctx, name)?;
            if internal["deleting"] == true {
                return Err(Error::new(
                    "ResourceContention",
                    "Group deletion is in progress",
                ));
            }
            let previous_capacity = group["DesiredCapacity"].clone();
            match action {
                "UpdateAutoScalingGroup" => {
                    refreshes::validate_update(&tx, ctx, name, input)?;
                    configure(&tx, ctx, &mut group, input, false, checked)?;
                    role::local(&tx, ctx, &group, checked)?;
                    role::bind(&tx, ctx, &group, checked)?;
                    target_catalog::bind(&mut internal, checked);
                }
                "SetDesiredCapacity" => {
                    required(input, "DesiredCapacity")?;
                    let desired = integer(input, "DesiredCapacity", 0, 0)?;
                    if desired < group["MinSize"].as_i64().expect("minimum")
                        || desired > group["MaxSize"].as_i64().expect("maximum")
                    {
                        return Err(invalid("DesiredCapacity is outside group limits"));
                    }
                    group["DesiredCapacity"] = json!(desired);
                    if boolean(input, "HonorCooldown", false)? {
                        internal["nextAttempt"] = json!(
                            internal["lastScale"].as_i64().unwrap_or(0)
                                + group["DefaultCooldown"].as_i64().unwrap_or(300)
                        );
                    }
                }
                "DeleteAutoScalingGroup" => {
                    if !boolean(input, "ForceDelete", false)?
                        && (group["Instances"].as_array().is_some_and(|v| !v.is_empty())
                            || internal["warm"].as_array().is_some_and(|v| !v.is_empty())
                            || internal.get("task").is_some())
                    {
                        return Err(Error::new(
                            "ResourceInUse",
                            "Group still has instances or a scaling activity",
                        ));
                    }
                    policies::delete_for_group(&tx, ctx, name)?;
                    warm_pool::cancel_actions(&tx, ctx, &mut group, &mut internal)?;
                    internal["deleting"] = json!(true);
                    group["Status"] = json!("Delete in progress");
                    group["DesiredCapacity"] = json!(0);
                    internal["nextAttempt"] = json!(0);
                }
                "SuspendProcesses" | "ResumeProcesses" => {
                    let mut processes = strings(input, "ScalingProcesses");
                    if processes.is_empty() {
                        processes = vec![
                            "Launch".into(),
                            "Terminate".into(),
                            "ReplaceUnhealthy".into(),
                            "InstanceRefresh".into(),
                            "ScheduledActions".into(),
                            "AlarmNotification".into(),
                        ];
                    }
                    if processes.iter().any(|p| {
                        !matches!(
                            p.as_str(),
                            "Launch"
                                | "Terminate"
                                | "ReplaceUnhealthy"
                                | "InstanceRefresh"
                                | "ScheduledActions"
                                | "AlarmNotification"
                        )
                    }) {
                        return Err(Error::unsupported("Scaling process"));
                    }
                    let suspended = group["SuspendedProcesses"]
                        .as_array_mut()
                        .expect("processes");
                    suspended.retain(|p| !processes.iter().any(|name| p["ProcessName"] == *name));
                    if action == "SuspendProcesses" {
                        suspended.extend(
                            processes.into_iter().map(
                                |p| json!({"ProcessName":p,"SuspensionReason":"User suspended"}),
                            ),
                        );
                    }
                }
                "SetInstanceProtection" => {
                    let ids = strings(input, "InstanceIds");
                    if ids.is_empty() {
                        return Err(invalid("InstanceIds is required"));
                    }
                    for id in &ids {
                        if !group["Instances"]
                            .as_array()
                            .expect("instances")
                            .iter()
                            .any(|i| i["InstanceId"] == *id)
                        {
                            return Err(invalid("Instance does not belong to this group"));
                        }
                    }
                    let protected = boolean(input, "ProtectedFromScaleIn", false)?;
                    for instance in group["Instances"].as_array_mut().expect("instances") {
                        if ids.iter().any(|id| instance["InstanceId"] == *id) {
                            instance["ProtectedFromScaleIn"] = json!(protected);
                        }
                    }
                }
                _ => unreachable!(),
            }
            if group["DesiredCapacity"] != previous_capacity {
                internal
                    .as_object_mut()
                    .expect("internal")
                    .remove("stepLaunches");
                internal
                    .as_object_mut()
                    .expect("internal")
                    .remove("stepDecision");
            }
            save(&tx, ctx, &group, &internal)?;
            json!({})
        }
        "AttachLoadBalancerTargetGroups"
        | "DetachLoadBalancerTargetGroups"
        | "DescribeLoadBalancerTargetGroups"
        | "DescribeTrafficSources" => {
            let name = required(input, "AutoScalingGroupName")?;
            let (mut group, mut internal) = if action.starts_with("Describe") {
                (checked["current"].clone(), checked["internal"].clone())
            } else {
                load(&tx, ctx, name)?
            };
            if !cfg!(feature = "elbv2") && !target_catalog::remote(&tx, &internal)? {
                return Err(Error::unsupported(
                    "Restore the local ELB module to use saved target groups",
                ));
            }
            if action == "DescribeTrafficSources" {
                let rows = match text(input, "TrafficSourceType") {
                    "elb" | "vpc-lattice" => vec![],
                    "" | "elbv2" => targets::describe(&tx, ctx, &group, &internal, checked)?
                        .into_iter().map(|t| {
                            let id = &t["LoadBalancerTargetGroupARN"];
                            json!({"Identifier":id,"TrafficSource":id,"State":t["State"],"Type":"elbv2"})
                        }).collect(),
                    _ => return Err(invalid("Invalid traffic source type")),
                };
                paginate(ctx, action, input, "TrafficSources", rows)?
            } else if action == "DescribeLoadBalancerTargetGroups" {
                paginate(
                    ctx,
                    action,
                    input,
                    "LoadBalancerTargetGroups",
                    targets::describe(&tx, ctx, &group, &internal, checked)?,
                )?
            } else {
                if internal["deleting"] == true {
                    return Err(Error::new(
                        "ResourceContention",
                        "Group deletion is in progress",
                    ));
                }
                let arns = strings(input, "TargetGroupARNs");
                if arns.is_empty() || arns.len() > 10 {
                    return Err(invalid("Specify one to ten target groups"));
                }
                let mut existing = group["TargetGroupARNs"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|v| v.as_str().map(str::to_owned))
                    .collect::<BTreeSet<_>>();
                if action == "AttachLoadBalancerTargetGroups" {
                    targets::validate(&tx, ctx, &group, &arns, checked)?;
                    existing.extend(arns);
                } else {
                    for arn in arns {
                        existing.remove(&arn);
                    }
                }
                group["TargetGroupARNs"] = json!(existing);
                target_catalog::bind(&mut internal, checked);
                targets::reconcile(&tx, ctx, &group, &mut internal, checked)?;
                save(&tx, ctx, &group, &internal)?;
                json!({})
            }
        }
        "DescribeTags" => {
            let mut filters = Vec::new();
            for filter in members(input, "Filters") {
                let field = match required(&filter, "Name")?.to_lowercase().as_str() {
                    "auto-scaling-group" => "ResourceId",
                    "key" => "Key",
                    "value" => "Value",
                    "propagate-at-launch" => "PropagateAtLaunch",
                    _ => return Err(invalid("Invalid tag filter name")),
                };
                if !filter
                    .as_object()
                    .expect("filter")
                    .keys()
                    .any(|key| key == "Values" || key.starts_with("Values.member."))
                {
                    return Err(invalid("Tag filters require Values"));
                }
                let mut values = strings(&filter, "Values");
                if field == "PropagateAtLaunch" {
                    for value in &mut values {
                        *value = value.trim().to_lowercase();
                        if !matches!(value.as_str(), "true" | "false") {
                            return Err(invalid("Boolean parameter can only be true or false"));
                        }
                    }
                }
                filters.push((field, values));
            }
            let mut tags = Vec::new();
            for group in groups(&tx, ctx)? {
                for tag in group["Tags"].as_array().into_iter().flatten() {
                    if filters.iter().all(|(field, values)| {
                        let value = if *field == "PropagateAtLaunch" {
                            if tag[*field] == true { "true" } else { "false" }
                        } else {
                            text(tag, field)
                        };
                        values.is_empty() || values.iter().any(|candidate| candidate == value)
                    }) {
                        tags.push(tag.clone());
                    }
                }
            }
            tags.sort_by(|a, b| {
                (text(a, "ResourceId"), text(a, "Key"))
                    .cmp(&(text(b, "ResourceId"), text(b, "Key")))
            });
            paginate(ctx, action, input, "Tags", tags)?
        }
        "CreateOrUpdateTags" | "DeleteTags" => {
            for change in members(input, "Tags") {
                if change["ResourceType"] != "auto-scaling-group" {
                    return Err(invalid("ResourceType must be auto-scaling-group"));
                }
                let name = required(&change, "ResourceId")?;
                let (mut group, internal) = load(&tx, ctx, name)?;
                let value = tag(&change, name)?;
                let tags = group["Tags"].as_array_mut().expect("tags");
                tags.retain(|v| v["Key"] != value["Key"]);
                if action == "CreateOrUpdateTags" {
                    tags.push(value);
                }
                save(&tx, ctx, &group, &internal)?;
            }
            json!({})
        }
        "DescribeAutoScalingInstances" => {
            let ids = strings(input, "InstanceIds");
            let mut instances = vec![];
            for group in groups(&tx, ctx)? {
                for mut instance in group["Instances"].as_array().into_iter().flatten().cloned() {
                    if ids.is_empty() || ids.iter().any(|id| instance["InstanceId"] == *id) {
                        instance["AutoScalingGroupName"] = group["AutoScalingGroupName"].clone();
                        instances.push(instance);
                    }
                }
            }
            paginate(ctx, action, input, "AutoScalingInstances", instances)?
        }
        "DescribeScalingActivities" => {
            let mut statement=tx.prepare("SELECT group_name,document FROM autoscaling_activities WHERE account=?1 AND region=?2 ORDER BY rowid DESC")?;
            let rows = statement
                .query_map(params![ctx.account, ctx.region], |r| {
                    Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
                })?
                .collect::<Result<Vec<_>, _>>()?;
            let ids = strings(input, "ActivityIds");
            let include_deleted = boolean(input, "IncludeDeletedGroups", false)?;
            let mut activities = vec![];
            for (name, raw) in rows {
                let activity: Value = serde_json::from_str(&raw)?;
                if input["AutoScalingGroupName"]
                    .as_str()
                    .is_none_or(|n| n == name)
                    && (include_deleted || load(&tx, ctx, &name).is_ok())
                    && (ids.is_empty() || ids.iter().any(|id| activity["ActivityId"] == *id))
                {
                    activities.push(activity);
                }
            }
            paginate(ctx, action, input, "Activities", activities)?
        }
        "SetInstanceHealth" => {
            let id = required(input, "InstanceId")?;
            let health = required(input, "HealthStatus")?;
            if !matches!(health, "Healthy" | "Unhealthy") {
                return Err(invalid("Invalid HealthStatus"));
            }
            let mut found = false;
            for mut group in groups(&tx, ctx)? {
                if let Some(instance) = group["Instances"]
                    .as_array_mut()
                    .expect("instances")
                    .iter_mut()
                    .find(|i| i["InstanceId"] == id)
                {
                    instance["HealthStatus"] = json!(health);
                    let (_, mut internal) = load(&tx, ctx, text(&group, "AutoScalingGroupName"))?;
                    let respect_grace = boolean(input, "ShouldRespectGracePeriod", true)?;
                    if !internal["bypassGrace"].is_object() {
                        internal["bypassGrace"] = json!({});
                    }
                    internal["bypassGrace"][id] = json!(health == "Unhealthy" && !respect_grace);
                    save(&tx, ctx, &group, &internal)?;
                    found = true;
                    break;
                }
            }
            if !found {
                return Err(invalid("Instance is not part of an Auto Scaling group"));
            }
            json!({})
        }
        "DescribeScalingProcessTypes" => {
            json!({"Processes":[{"ProcessName":"Launch"},{"ProcessName":"Terminate"},{"ProcessName":"ReplaceUnhealthy"},{"ProcessName":"InstanceRefresh"},{"ProcessName":"ScheduledActions"},{"ProcessName":"AlarmNotification"}]})
        }
        "DescribeTerminationPolicyTypes" => {
            json!({"TerminationPolicyTypes":["Default","OldestInstance","NewestInstance"]})
        }
        _ => return Err(Error::unsupported(action)),
    };
    tx.commit()?;
    Ok(result)
}

/// Authoritative membership for native guest metrics, scoped to a group incarnation.
pub(crate) fn instance_metric_state(
    store: &aws_mock::Store,
    ctx: &Context,
    input: &Value,
) -> Result<Value, Error> {
    let owner = required(input, "AutoScalingGroupARN")?;
    let id = required(input, "InstanceId")?;
    let db = store.lock()?;
    let row: Option<(String,String)> = db.query_row(
        "SELECT document,internal FROM autoscaling_groups WHERE account=?1 AND region=?2 AND json_extract(document,'$.AutoScalingGroupARN')=?3",
        params![ctx.account,ctx.region,owner], |r| Ok((r.get(0)?,r.get(1)?)),
    ).optional()?;
    let mut result = json!({"AutoScalingGroupARN":owner,"InstanceId":id,"Eligible":false});
    if let Some((document, internal)) = row {
        let group: Value = serde_json::from_str(&document)?;
        let internal: Value = serde_json::from_str(&internal)?;
        if internal["deleting"] != true
            && group["Instances"]
                .as_array()
                .into_iter()
                .flatten()
                .any(|m| m["InstanceId"] == id && m["LifecycleState"] == "InService")
        {
            result["Eligible"] = json!(true);
            result["AutoScalingGroupName"] = group["AutoScalingGroupName"].clone();
            result["WarmupUntil"] = json!(
                internal["memberWarmups"][id]
                    .as_i64()
                    .or_else(|| {
                        Some(
                            internal["memberTimes"][id]
                                .as_i64()?
                                .saturating_add(group["DefaultInstanceWarmup"].as_i64()?),
                        )
                    })
                    .unwrap_or(0)
            );
        }
    }
    Ok(result)
}

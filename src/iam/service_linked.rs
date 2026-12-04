use super::*;

const DELETION: &str = "ServiceLinkedRoleDeletion";

fn invalid(message: impl Into<String>) -> Error {
    iam_error("InvalidInput", message, StatusCode::BAD_REQUEST)
}

pub(super) fn service(name: &str) -> Result<(&'static str, &'static str), Error> {
    match name {
        "autoscaling.amazonaws.com" => Ok((
            "AWSServiceRoleForAutoScaling",
            "AutoScalingServiceRolePolicy",
        )),
        "ecs.application-autoscaling.amazonaws.com" => Ok((
            "AWSServiceRoleForApplicationAutoScaling_ECSService",
            "AWSApplicationAutoscalingECSServicePolicy",
        )),
        "kafka.application-autoscaling.amazonaws.com" => Ok((
            "AWSServiceRoleForApplicationAutoScaling_KafkaCluster",
            "AWSApplicationAutoscalingKafkaClusterPolicy",
        )),
        "ecs.amazonaws.com" => Ok(("AWSServiceRoleForECS", "AmazonECSServiceRolePolicy")),
        "elasticloadbalancing.amazonaws.com" => Ok((
            "AWSServiceRoleForElasticLoadBalancing",
            "AWSElasticLoadBalancingServiceRolePolicy",
        )),
        "rds.amazonaws.com" => Ok(("AWSServiceRoleForRDS", "AmazonRDSServiceRolePolicy")),
        "kafka.amazonaws.com" => Ok(("AWSServiceRoleForKafka", "KafkaServiceRolePolicy")),
        "elasticache.amazonaws.com" => Ok((
            "AWSServiceRoleForElastiCache",
            "ElastiCacheServiceRolePolicy",
        )),
        _ => Err(invalid("This service-linked role is not supported")),
    }
}

/// Ensure a service's default role exists, or validate an explicitly selected role.
/// Call within the service's creation/update transaction when IAM is enabled.
pub fn ensure_service_linked_role(
    db: &Connection,
    ctx: &Context,
    principal: &str,
    selected: Option<&str>,
) -> Result<(), Error> {
    let (base, _) = service(principal)?;
    let prefix = format!(
        "arn:{}:iam::{}:role/aws-service-role/{principal}/",
        ctx.partition(),
        ctx.account
    );
    let default = format!("{prefix}{base}");
    let selected = selected.unwrap_or(&default);
    let name = selected
        .strip_prefix(&prefix)
        .filter(|name| {
            *name == base
                || (principal == "autoscaling.amazonaws.com"
                    && name.starts_with(&format!("{base}_"))
                    && !name.contains('/'))
        })
        .ok_or_else(|| {
            invalid("Expected a service-linked role for this service, account and partition")
        })?;
    if let Some(role) = find(db, ctx, "Role", name)? {
        if role["ServiceLinkedRole"] != principal || role["Arn"] != selected {
            return Err(invalid("The role name is occupied by a different IAM role"));
        }
    } else if selected == default {
        handle(
            db,
            ctx,
            "CreateServiceLinkedRole",
            &json!({"AWSServiceName":principal}),
        )?;
    } else {
        return Err(invalid("The selected service-linked role does not exist"));
    }
    Ok(())
}

pub(super) fn guard(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<(), Error> {
    if !matches!(
        action,
        "DeleteRole"
            | "UpdateRole"
            | "UpdateRoleDescription"
            | "UpdateAssumeRolePolicy"
            | "AttachRolePolicy"
            | "DetachRolePolicy"
            | "PutRolePolicy"
            | "DeleteRolePolicy"
            | "PutRolePermissionsBoundary"
            | "DeleteRolePermissionsBoundary"
            | "AddRoleToInstanceProfile"
    ) {
        return Ok(());
    }
    let Some(name) = string(input, "RoleName") else {
        return Ok(());
    };
    let role = load(db, ctx, "Role", name)?;
    if role.get("ServiceLinkedRole").is_none() {
        return Ok(());
    }
    if matches!(action, "UpdateRole" | "UpdateRoleDescription")
        && input.get("MaxSessionDuration").is_none()
    {
        description(input)?;
        return Ok(());
    }
    Err(iam_error(
        "UnmodifiableEntity",
        "Service-linked role permissions and trust are managed by the service; use DeleteServiceLinkedRole to delete it",
        StatusCode::BAD_REQUEST,
    ))
}

fn description(input: &Value) -> Result<(), Error> {
    if string(input, "Description").is_some_and(|s| s.chars().count() > 1000 || s.contains('\0')) {
        return Err(invalid(
            "Role description must contain at most 1000 characters without NUL",
        ));
    }
    Ok(())
}

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if action == "CreateServiceLinkedRole" {
        let principal = required(input, "AWSServiceName")?;
        let (base, policy_name) = service(principal)?;
        let name = if let Some(suffix) = string(input, "CustomSuffix") {
            if principal != "autoscaling.amazonaws.com" {
                return Err(invalid(
                    "Custom suffixes are supported only for Auto Scaling service-linked roles",
                ));
            }
            valid_name(suffix, 64).map_err(|e| invalid(e.message))?;
            format!("{base}_{suffix}")
        } else {
            base.to_owned()
        };
        valid_name(&name, 64).map_err(|e| invalid(e.message))?;
        description(input)?;
        if find(db, ctx, "Role", &name)?.is_some() {
            return Err(invalid("The service-linked role name is already in use"));
        }
        let policy_arn = format!(
            "arn:{}:iam::aws:policy/aws-service-role/{policy_name}",
            ctx.partition()
        );
        policy(db, ctx, &policy_arn)?;
        let path = format!("/aws-service-role/{principal}/");
        let trust = json!({"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":principal},"Action":"sts:AssumeRole"}]}).to_string();
        let mut role = json!({"RoleName":name,"RoleId":identifier("AROA"),"Path":path,"Arn":format!("arn:{}:iam::{}:role{path}{name}",ctx.partition(),ctx.account),"CreateDate":now(),"Tags":[],"InlinePolicies":{},"AttachedPolicies":[policy_arn],"AssumeRolePolicyDocument":trust,"MaxSessionDuration":3600,"ServiceLinkedRole":principal});
        if let Some(value) = string(input, "Description") {
            role["Description"] = json!(value);
        }
        save(db, ctx, "Role", &name, &role)?;
        return Ok(json!({"Role":present(db,ctx,"Role",&role)?}));
    }
    if action == "DeleteServiceLinkedRole" {
        let role = load(db, ctx, "Role", required(input, "RoleName")?)?;
        let principal = string(&role, "ServiceLinkedRole")
            .ok_or_else(|| missing("The service-linked role does not exist"))?;
        for task in all(db, ctx, DELETION)? {
            if task["RoleId"] == role["RoleId"] && task["Status"] == "IN_PROGRESS" {
                return Ok(json!({"DeletionTaskId":task["DeletionTaskId"]}));
            }
        }
        let id = format!(
            "task/aws-service-role/{principal}/{}/{}",
            required(&role, "RoleName")?,
            uuid::Uuid::new_v4()
        );
        let task = json!({"DeletionTaskId":id,"RoleName":role["RoleName"],"RoleId":role["RoleId"],"Status":"IN_PROGRESS"});
        save(db, ctx, DELETION, &id, &task)?;
        return Ok(json!({"DeletionTaskId":id}));
    }
    let id = required(input, "DeletionTaskId")?;
    let mut task = load(db, ctx, DELETION, id)?;
    if task["Status"] == "IN_PROGRESS" {
        let role = find(db, ctx, "Role", required(&task, "RoleName")?)?;
        if let Some(role) = role.filter(|role| role["RoleId"] == task["RoleId"]) {
            let usage = usage(db, ctx, &role)?;
            if usage.is_empty() {
                remove(db, ctx, "Role", required(&role, "RoleName")?)?;
                task["Status"] = json!("SUCCEEDED");
            } else {
                task["Status"] = json!("FAILED");
                task["Reason"] = json!({"Reason":"Delete dependent service resources before deleting this role","RoleUsageList":usage});
            }
        } else {
            // A completed deletion must never remove a replacement role with the same name.
            task["Status"] = json!("SUCCEEDED");
        }
        save(db, ctx, DELETION, id, &task)?;
    }
    let mut result = json!({"Status":task["Status"]});
    if let Some(reason) = task.get("Reason") {
        result["Reason"] = reason.clone();
    }
    Ok(result)
}

fn usage(db: &Connection, ctx: &Context, role: &Value) -> Result<Vec<Value>, Error> {
    let (table, query, field) = match required(role, "ServiceLinkedRole")? {
        "autoscaling.amazonaws.com" => (
            "autoscaling_groups",
            "SELECT region,document FROM autoscaling_groups WHERE account=?1",
            "AutoScalingGroupARN",
        ),
        "ecs.application-autoscaling.amazonaws.com"
        | "kafka.application-autoscaling.amazonaws.com" => (
            "application_scaling_targets",
            "SELECT region,document FROM application_scaling_targets WHERE account=?1",
            "ScalableTargetARN",
        ),
        "ecs.amazonaws.com" => (
            "ecs_clusters",
            "SELECT region,document FROM ecs_clusters WHERE account=?1 AND json_extract(document,'$.status')!='INACTIVE'",
            "clusterArn",
        ),
        "elasticloadbalancing.amazonaws.com" => (
            "elbv2_resources",
            "SELECT region,document FROM elbv2_resources WHERE account=?1 AND kind='loadbalancer'",
            "LoadBalancerArn",
        ),
        "rds.amazonaws.com" => (
            "rds_resources",
            "SELECT region,document FROM rds_resources WHERE account=?1 AND kind IN ('db','cluster') AND (kind='cluster' OR json_extract(document,'$.DBClusterIdentifier') IS NULL)",
            "DBInstanceArn",
        ),
        "kafka.amazonaws.com" => (
            "msk_clusters",
            "SELECT region,info FROM msk_clusters WHERE account=?1",
            "clusterArn",
        ),
        "elasticache.amazonaws.com" => (
            "elasticache_resources",
            "SELECT region,document FROM elasticache_resources WHERE account=?1 AND kind IN ('cluster','replicationgroup')",
            "ARN",
        ),
        _ => return Err(invalid("Unknown service-linked role")),
    };
    let exists: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name=?1)",
        [table],
        |r| r.get(0),
    )?;
    let mut regions: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let remote_table = match role["ServiceLinkedRole"].as_str() {
        Some("rds.amazonaws.com") => Some("iam_rds_roles"),
        Some("elasticache.amazonaws.com") => Some("iam_cache_roles"),
        Some("kafka.amazonaws.com") => Some("iam_msk_roles"),
        Some("ecs.amazonaws.com") => Some("iam_ecs_roles"),
        Some("autoscaling.amazonaws.com") => Some("iam_autoscaling_roles"),
        Some("ecs.application-autoscaling.amazonaws.com" | "kafka.application-autoscaling.amazonaws.com") => Some("iam_application_scaling_roles"),
        Some("elasticloadbalancing.amazonaws.com") => Some("iam_elbv2_roles"),
        _ => None,
    };
    if let Some(table) = remote_table {
        let mut statement=db.prepare(&format!("SELECT region,owner FROM {table} WHERE partition=?1 AND account=?2 AND role_id=?3 AND released=0"))?;
        for row in statement.query_map(
            params![ctx.partition(), ctx.account, required(role, "RoleId")?],
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
        )? {
            let (region, owner) = row?;
            regions.entry(region).or_default().push(owner);
        }
    }
    let msk_roles = table == "msk_clusters"
        && db.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='msk_roles')",
            [],
            |r| r.get::<_, bool>(0),
        )?;
    let elbv2_roles = table == "elbv2_resources" && db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='elbv2_roles')",[],|r|r.get::<_,bool>(0))?;
    let autoscaling_roles = table == "autoscaling_groups" && db.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('autoscaling_groups') WHERE name='role_token')",[],|r|r.get::<_,bool>(0))?;
    let application_scaling_roles = table == "application_scaling_targets" && db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='application_scaling_roles')",[],|r|r.get::<_,bool>(0))?;
    let ecs_roles = table == "ecs_clusters" && db.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('ecs_clusters') WHERE name='role_token')",[],|r|r.get::<_,bool>(0))?;
    if exists {
        let mut statement = db.prepare(query)?;
        for row in statement.query_map([&ctx.account], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        })? {
            let (region, document) = row?;
            if (Context {
                region: region.clone(),
                ..ctx.clone()
            })
            .partition()
                != ctx.partition()
            {
                continue;
            }
            let document: Value = serde_json::from_str(&document)?;
            if matches!(table, "rds_resources" | "elasticache_resources")
                && document["Local"].get("ServiceRoleToken").is_some()
            {
                continue;
            }
            if msk_roles
                && db.query_row(
                    "SELECT EXISTS(SELECT 1 FROM msk_roles WHERE arn=?1)",
                    [required(&document, "clusterArn")?],
                    |r| r.get::<_, bool>(0),
                )?
            {
                continue;
            }
            if elbv2_roles && db.query_row("SELECT EXISTS(SELECT 1 FROM elbv2_roles WHERE arn=?1)",[required(&document,"LoadBalancerArn")?],|r|r.get::<_,bool>(0))? { continue; }
            if ecs_roles && db.query_row("SELECT role_token IS NOT NULL FROM ecs_clusters WHERE account=?1 AND region=?2 AND arn=?3",params![ctx.account,region,required(&document,"clusterArn")?],|r|r.get::<_,bool>(0))? { continue; }
            if autoscaling_roles && db.query_row("SELECT role_token IS NOT NULL FROM autoscaling_groups WHERE account=?1 AND region=?2 AND name=?3",params![ctx.account,region,required(&document,"AutoScalingGroupName")?],|r|r.get::<_,bool>(0))? { continue; }
            if table == "autoscaling_groups" && document["ServiceLinkedRoleARN"] != role["Arn"] {
                continue;
            }
            if application_scaling_roles && db.query_row("SELECT EXISTS(SELECT 1 FROM application_scaling_roles WHERE arn=?1)",[required(&document,"ScalableTargetARN")?],|r|r.get::<_,bool>(0))? {continue;}
            if table == "application_scaling_targets" && document["RoleARN"] != role["Arn"] {
                continue;
            }
            regions
                .entry(region)
                .or_default()
                .push(required(&document, if table == "rds_resources" && document.get("DBClusterArn").is_some() {"DBClusterArn"} else {field})?.into());
        }
    }
    Ok(regions
        .into_iter()
        .map(|(region, mut resources)| {
            resources.sort();
            resources.dedup();
            json!({"Region":region,"Resources":resources})
        })
        .collect())
}

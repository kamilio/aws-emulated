use super::*;

pub(super) fn family(value: &str, cluster: bool) -> Result<(), Error> {
    if if cluster {
        !matches!(value, "aurora-postgresql16" | "aurora-postgresql17" | "aurora-postgresql18" | "aurora-mysql8.0" | "aurora-mysql8.4")
    } else {
        !matches!(value, "postgres16" | "postgres17" | "postgres18" | "postgres19" | "mysql8.0" | "mysql8.4")
    } {
        return Err(invalid(
            "Parameter group family must match a supported database engine",
        ));
    }
    Ok(())
}
pub(super) fn default_group(ctx: &Context, family: &str) -> Value {
    let name = format!("default.{family}");
    if family.starts_with("aurora-") {
        return json!({"DBClusterParameterGroupName":name,"DBParameterGroupFamily":family,"Description":format!("Default parameter group for {family}"),"DBClusterParameterGroupArn":arn(ctx,"cluster-pg",&name),"Tags":{},"Parameters":{}});
    }
    json!({"DBParameterGroupName":name,"DBParameterGroupFamily":family,"Description":format!("Default parameter group for {family}"),"DBParameterGroupArn":arn(ctx,"pg",&name),"Tags":{},"Parameters":{}})
}

// This is the supported local PostgreSQL subset, not the full AWS engine catalog.
pub(super) fn defaults(family: &str) -> BTreeMap<String, Value> {
    if family.contains("mysql") {
        return [
            ("max_connections","100","dynamic","integer","1-100000"),
            ("require_secure_transport","0","dynamic","boolean","0,1"),
            ("innodb_lock_wait_timeout","50","dynamic","integer","1-1073741824"),
            ("wait_timeout","28800","dynamic","integer","1-31536000"),
            ("max_execution_time","0","dynamic","integer","0-4294967295"),
            ("character_set_server","utf8mb4","dynamic","string","utf8mb4,latin1,ascii"),
        ].into_iter().map(|(name,value,apply,kind,allowed)| (name.into(),json!({"ParameterName":name,"ParameterValue":value,"Source":"engine-default","ApplyType":apply,"DataType":kind,"AllowedValues":allowed,"IsModifiable":true,"MinimumEngineVersion":"8.0","ApplyMethod":"pending-reboot"}))).collect();
    }
    [
        ("max_connections","100","static","integer","6-262143"),
        ("shared_buffers","2048","static","integer","16-1073741823"),
        ("work_mem","4096","dynamic","integer","64-2147483647"),
        ("maintenance_work_mem","65536","dynamic","integer","1024-2147483647"),
        ("statement_timeout","0","dynamic","integer","0-2147483647"),
        ("idle_in_transaction_session_timeout","0","dynamic","integer","0-2147483647"),
        ("tcp_keepalives_idle","0","dynamic","integer","0-2147483647"),
        ("tcp_keepalives_interval","0","dynamic","integer","0-2147483647"),
        ("tcp_keepalives_count","0","dynamic","integer","0-2147483647"),
        ("shared_preload_libraries","","static","list","pg_stat_statements,pg_cron"),
        ("cron.database_name","postgres","static","string","PostgreSQL database name"),
        ("cron.log_run","on","static","boolean","on,off,true,false,0,1"),
        ("log_min_duration_statement","-1","dynamic","integer","-1-2147483647"),
        ("log_statement","none","dynamic","string","none,ddl,mod,all"),
        ("rds.force_ssl","1","dynamic","boolean","0,1"),
    ].into_iter().map(|(name,value,apply,kind,allowed)| (name.into(),json!({"ParameterName":name,"ParameterValue":value,"Source":"engine-default","ApplyType":apply,"DataType":kind,"AllowedValues":allowed,"IsModifiable":true,"MinimumEngineVersion":"16","ApplyMethod":"pending-reboot"}))).collect()
}

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let cluster = action.contains("Cluster");
    let kind = if cluster { "cluster-pg" } else { "pg" };
    let key = if cluster {
        "DBClusterParameterGroupName"
    } else {
        "DBParameterGroupName"
    };
    if matches!(
        action,
        "DescribeEngineDefaultParameters" | "DescribeEngineDefaultClusterParameters"
    ) {
        no_filters(input)?;
        family(required(input, "DBParameterGroupFamily")?, cluster)?;
        let mut result = page(
            ctx,
            action,
            input,
            "Parameters",
            defaults(required(input, "DBParameterGroupFamily")?).into_values().collect(),
        )?;
        result["DBParameterGroupFamily"] = json!(required(input, "DBParameterGroupFamily")?);
        return Ok(json!({"EngineDefaults":result}));
    }
    let name = required(input, key)?.to_lowercase();
    let mut document = load(db, ctx, kind, &name)?;
    let family = required(&document,"DBParameterGroupFamily")?.to_owned();
    if matches!(
        action,
        "DescribeDBParameters" | "DescribeDBClusterParameters"
    ) {
        no_filters(input)?;
        let source = text(input, "Source");
        if source.is_some_and(|s| !matches!(s, "user" | "system" | "engine-default")) {
            return Err(invalid("Invalid parameter Source"));
        }
        let mut values = defaults(&family);
        for (name, parameter) in document["Parameters"]
            .as_object()
            .ok_or_else(|| Error::internal("Invalid parameter group state"))?
        {
            values.insert(name.clone(), parameter.clone());
        }
        return page(
            ctx,
            action,
            input,
            "Parameters",
            values
                .into_values()
                .filter(|v| source.is_none_or(|s| v["Source"] == s))
                .collect(),
        );
    }
    mutable(&name)?;
    let reset = action.starts_with("Reset");
    let reset_all = match text(input, "ResetAllParameters") {
        None | Some("false") => false,
        Some("true") => true,
        _ => return Err(invalid("ResetAllParameters must be true or false")),
    };
    let members = members(input, "Parameters")?;
    if reset_all && !members.is_empty() {
        return Err(Error::new(
            "InvalidParameterCombination",
            "Choose ResetAllParameters or Parameters",
        ));
    }
    if (!reset_all && members.is_empty()) || members.len() > 20 {
        return Err(invalid("Parameters must contain 1 to 20 entries"));
    }
    let parameters = document["Parameters"]
        .as_object_mut()
        .ok_or_else(|| Error::internal("Invalid parameter group state"))?;
    if reset_all {
        parameters.clear();
    }
    let defaults = defaults(&family);
    let mut changes = BTreeMap::new();
    if reset_all {
        for (key, parameter) in &defaults {
            changes.insert(
                key.clone(),
                (parameter.clone(), parameter["ApplyType"] == "dynamic"),
            );
        }
    }
    let mut seen = BTreeSet::new();
    for parameter in members.into_values() {
        let name = required(&parameter, "ParameterName")?;
        if !seen.insert(name.to_owned()) {
            return Err(invalid("Duplicate parameter name"));
        }
        let mut value = defaults
            .get(name)
            .cloned()
            .ok_or_else(|| invalid(format!("Unsupported local database parameter {name}")))?;
        let method = match text(&parameter, "ApplyMethod") {
            Some(method) => method,
            None if cluster => {
                if value["ApplyType"] == "static" {
                    "pending-reboot"
                } else {
                    "immediate"
                }
            }
            None => required(&parameter, "ApplyMethod")?,
        };
        if !matches!(method, "immediate" | "pending-reboot")
            || (value["ApplyType"] == "static" && method != "pending-reboot")
        {
            return Err(invalid(
                "Static parameters require pending-reboot; dynamic parameters accept immediate or pending-reboot",
            ));
        }
        if reset {
            changes.insert(name.to_owned(), (value, method == "immediate"));
            parameters.remove(name);
            continue;
        }
        let requested = parameter["ParameterValue"].as_str().ok_or_else(|| invalid("Missing ParameterValue"))?;
        validate(&value, requested)?;
        value["ParameterValue"] = json!(requested);
        value["ApplyMethod"] = json!(method);
        value["Source"] = json!("user");
        changes.insert(name.to_owned(), (value.clone(), method == "immediate"));
        parameters.insert(name.to_owned(), value);
    }
    save(db, ctx, kind, &name, &document)?;
    for mut instance in list(db, ctx, if cluster { "cluster" } else { "db" })? {
        let attached = if cluster {
            instance["DBClusterParameterGroup"] == name
        } else {
            instance["DBParameterGroups"]
                .as_array()
                .is_some_and(|groups| groups.iter().any(|g| g["DBParameterGroupName"] == name))
        };
        if !attached {
            continue;
        }
        if !instance["Local"]["PendingParameters"].is_object() {
            instance["Local"]["PendingParameters"] = json!({});
        }
        for (key, (value, immediate)) in &changes {
            if *immediate {
                instance["Local"]["Parameters"][key] = value.clone();
                instance["Local"]["PendingParameters"]
                    .as_object_mut()
                    .expect("pending parameters")
                    .remove(key);
                instance["Local"]["ReloadPending"] = json!(
                    instance[if cluster {
                        "Status"
                    } else {
                        "DBInstanceStatus"
                    }] == "available"
                );
            } else if instance["Local"]["Parameters"][key]["ParameterValue"]
                == value["ParameterValue"]
            {
                instance["Local"]["PendingParameters"]
                    .as_object_mut()
                    .expect("pending parameters")
                    .remove(key);
            } else {
                instance["Local"]["PendingParameters"][key] = value.clone();
            }
        }
        status(&mut instance);
        save(
            db,
            ctx,
            if cluster { "cluster" } else { "db" },
            required(
                &instance,
                if cluster {
                    "DBClusterIdentifier"
                } else {
                    "DBInstanceIdentifier"
                },
            )?,
            &instance,
        )?;
    }
    Ok(json!({(key):name}))
}
fn validate(parameter: &Value, value: &str) -> Result<(), Error> {
    let allowed = required(parameter, "AllowedValues")?;
    let valid = if parameter["ParameterName"] == "cron.database_name" {
        !value.is_empty() && value.len() <= 63 && value.as_bytes()[0].is_ascii_alphabetic()
            && value.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
    } else if parameter["DataType"] == "list" {
        value.is_empty() || value.split(',').all(|entry| allowed.split(',').any(|name| name == entry.trim()))
    } else if parameter["DataType"] == "integer" {
        let split = allowed[1..]
            .find('-')
            .map(|i| i + 1)
            .expect("catalog integer range");
        let low = allowed[..split].parse::<i64>().expect("lower bound");
        let high = allowed[split + 1..].parse::<i64>().expect("upper bound");
        value
            .parse::<i64>()
            .is_ok_and(|n| (low..=high).contains(&n))
    } else {
        allowed.split(',').any(|v| v == value)
    };
    if !valid {
        return Err(invalid(format!(
            "{} must be {allowed}",
            required(parameter, "ParameterName")?
        )));
    }
    Ok(())
}

// Effective settings persist independently of deferred settings, so restarting the
// emulator does not implicitly apply a pending-reboot API change.
pub(super) fn status(instance: &mut Value) {
    let state = if instance["Local"]["ReloadPending"] == true {
        "applying"
    } else if instance["Local"]["PendingParameters"]
        .as_object()
        .is_some_and(|p| !p.is_empty())
    {
        "pending-reboot"
    } else {
        "in-sync"
    };
    set_status(instance, state);
}
pub(super) fn set_status(instance: &mut Value, state: &str) {
    if instance.get("DBClusterArn").is_some() {
        if let Some(members) = instance["DBClusterMembers"].as_array_mut() {
            for member in members {
                member["DBClusterParameterGroupStatus"] = json!(state);
            }
        }
    } else {
        instance["DBParameterGroups"][0]["ParameterApplyStatus"] = json!(state);
    }
}
pub(super) fn applied(instance: &mut Value) {
    instance["Local"]["ReloadPending"] = json!(false);
    status(instance);
}
pub(super) fn reboot(instance: &mut Value) -> Result<(), Error> {
    let pending = instance["Local"]
        .as_object_mut()
        .ok_or_else(|| Error::internal("Invalid database runtime state"))?
        .remove("PendingParameters");
    if let Some(pending) = pending {
        let Value::Object(pending) = pending else {
            return Err(Error::internal("Invalid pending database parameters"));
        };
        instance["Local"]["Parameters"]
            .as_object_mut()
            .ok_or_else(|| Error::internal("Invalid database parameters"))?
            .extend(pending);
    }
    status(instance);
    Ok(())
}

pub(super) fn settings(group: &Value) -> Result<BTreeMap<String, Value>, Error> {
    let mut values = defaults(required(group,"DBParameterGroupFamily")?);
    values.extend(
        group["Parameters"]
            .as_object()
            .ok_or_else(|| Error::internal("Invalid parameter group state"))?
            .iter()
            .map(|(key, value)| (key.clone(), value.clone())),
    );
    Ok(values)
}

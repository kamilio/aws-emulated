use super::*;

pub(super) fn desired(group: &Value) -> i64 {
    let config = &group["WarmPoolConfiguration"];
    if !config.is_object()
        || config["Status"] == "PendingDelete"
        || group["Status"] == "Delete in progress"
    {
        return 0;
    }
    let maximum = config["MaxGroupPreparedCapacity"]
        .as_i64()
        .filter(|v| *v >= 0)
        .unwrap_or_else(|| group["MaxSize"].as_i64().unwrap_or(0));
    (maximum - group["DesiredCapacity"].as_i64().unwrap_or(0))
        .max(config["MinSize"].as_i64().unwrap_or(0))
}

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let name = required(input, "AutoScalingGroupName")?;
    let (mut group, mut internal) = load(db, ctx, name)?;
    let config = &group["WarmPoolConfiguration"];
    if action == "DescribeWarmPool" {
        let rows = internal["warm"].as_array().cloned().unwrap_or_default();
        let mut result = paginate(ctx, action, input, "Instances", rows).map_err(|e| {
            if e.message == "Invalid NextToken" {
                Error::new("InvalidNextToken", e.message)
            } else {
                e
            }
        })?;
        if config.is_object() {
            result["WarmPoolConfiguration"] = config.clone();
        }
        return Ok(result);
    }
    if internal["deleting"] == true || config["Status"] == "PendingDelete" {
        return Err(Error::new("ResourceContention", "Deletion in progress"));
    }
    if action == "PutWarmPool" {
        if refreshes::active(db, ctx, name)?.is_some() {
            return Err(Error::new(
                "InstanceRefreshInProgress",
                "An instance refresh is in progress",
            ));
        }
        let state = input
            .get("PoolState")
            .or_else(|| config.get("PoolState"))
            .and_then(Value::as_str)
            .unwrap_or("Stopped");
        match state {
            "Stopped" | "Running" => {}
            "Hibernated" => return Err(Error::unsupported("EC2 instance hibernation")),
            _ => return Err(invalid("Invalid PoolState")),
        }
        let min = integer(input, "MinSize", config["MinSize"].as_i64().unwrap_or(0), 0)?;
        let maximum = integer(
            input,
            "MaxGroupPreparedCapacity",
            config["MaxGroupPreparedCapacity"].as_i64().unwrap_or(-1),
            -1,
        )?;
        let reuse = boolean(
            input,
            "InstanceReusePolicy.ReuseOnScaleIn",
            config["InstanceReusePolicy"]["ReuseOnScaleIn"] == true,
        )?;
        let mut next =
            json!({"MinSize":min,"PoolState":state,"InstanceReusePolicy":{"ReuseOnScaleIn":reuse}});
        if maximum >= 0 {
            next["MaxGroupPreparedCapacity"] = json!(maximum);
        }
        group["WarmPoolConfiguration"] = next;
        if !internal["warm"].is_array() {
            internal["warm"] = json!([]);
            group["WarmPoolSize"] = json!(0);
        }
    } else {
        if !config.is_object() {
            return Err(invalid("Warm pool does not exist"));
        }
        if !boolean(input, "ForceDelete", false)?
            && internal["warm"].as_array().is_some_and(|v| !v.is_empty())
        {
            return Err(Error::new(
                "ResourceInUse",
                "Warm pool still contains instances",
            ));
        }
        cancel_actions(db, ctx, &mut group, &mut internal)?;
        group["WarmPoolConfiguration"]["Status"] = json!("PendingDelete");
    }
    internal["nextAttempt"] = json!(0);
    save(db, ctx, &group, &internal)?;
    Ok(json!({}))
}

pub(super) fn cancel_actions(
    db: &Connection,
    ctx: &Context,
    group: &mut Value,
    internal: &mut Value,
) -> Result<(), Error> {
    let now = chrono::Utc::now().timestamp();
    let ids = internal["warm"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|m| text(m, "InstanceId").to_owned())
        .collect::<Vec<_>>();
    for id in ids {
        lifecycle::removed(db, ctx, group, internal, &id, now)?;
    }
    if internal["task"]["reuse"] == true {
        internal["task"]["kind"] = json!("terminate");
        internal["task"]["reuse"] = json!(false);
    }
    Ok(())
}

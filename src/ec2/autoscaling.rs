//! Live EC2 catalogs and idempotent native work for an independent Auto Scaling owner.
use super::*;
use aws_mock::ec2_catalog::{instance_attributes as attrs, save_instance_attributes as save_attrs};
use std::{collections::BTreeSet, sync::Arc};

fn catalog(app: &App, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let db = app.store.lock()?;
    let mut templates = vec![];
    let mut managed = BTreeSet::new();
    let mut template_subnets = Vec::new();
    for selector in input["templates"].as_array().into_iter().flatten() {
        match super::templates::resolve(&db, ctx, selector) {
            Ok((request, Some(selected))) => {
                for field in ["SubnetId", "NetworkInterface.1.SubnetId"] {
                    if let Some(id) = request[field].as_str() {template_subnets.push(json!(id));}
                }
                let eks: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM ec2_resources WHERE account=?1 AND region=?2 AND kind='image' AND id=?3 AND json_extract(attributes,'$.runtime')='eks')",params![ctx.account,ctx.region,request["ImageId"].as_str()],|r|r.get(0))?;
                if eks {managed.insert(request["ImageId"].clone().as_str().unwrap_or_default().to_owned());}
                templates.push(json!({"selector":selector,"request":request,"selected":selected}));
            }
            Ok(_) => templates.push(json!({"selector":selector,"error":{"code":"ValidationError","message":"LaunchTemplate is required"}})),
            Err(error) if error.status.is_client_error() => templates.push(json!({"selector":selector,"error":{"code":error.code,"message":error.message}})),
            Err(error) => return Err(error),
        }
    }
    let mut subnets = serde_json::Map::new();
    let mut instances = serde_json::Map::new();
    for (field, kind, values) in [
        ("subnets", "subnet", &mut subnets),
        ("instances", "instance", &mut instances),
    ] {
        let extra = if kind == "subnet" {
            template_subnets.as_slice()
        } else {
            &[]
        };
        for id in input[field].as_array().into_iter().flatten().chain(extra) {
            let id = id
                .as_str()
                .ok_or_else(|| Error::new("InvalidParameterValue", "Invalid resource ID"))?;
            match load(&db, ctx, kind, id) {
                Ok(value) => {
                    values.insert(id.to_owned(), value);
                }
                Err(error)
                    if matches!(
                        error.code.as_str(),
                        "InvalidSubnetID.NotFound" | "InvalidInstanceID.NotFound"
                    ) => {}
                Err(error) => return Err(error),
            }
        }
    }
    Ok(
        json!({"remote":true,"generation":app.instances.generation,"templates":templates,"subnets":subnets,"instances":instances,"managedImages":managed}),
    )
}

pub(crate) async fn handle(
    app: &Arc<App>,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if action == "DescribeAutoScalingResources" {
        return catalog(app, ctx, input);
    }
    if action != "ExecuteAutoScalingInstance" {
        return Err(Error::unsupported(action));
    }
    let owner = required(input, "owner")?;
    let name = required(input, "name")?;
    let prefix = format!(
        "arn:{}:autoscaling:{}:{}:autoScalingGroup:",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    let suffix = owner.strip_prefix(&prefix).ok_or_else(|| {
        Error::new(
            "InvalidParameterValue",
            "Auto Scaling owner must match the caller scope",
        )
    })?;
    let (id, selected) = suffix
        .split_once(":autoScalingGroupName/")
        .ok_or_else(|| Error::new("InvalidParameterValue", "Invalid Auto Scaling owner"))?;
    if selected != name || uuid::Uuid::parse_str(id).is_err() {
        return Err(Error::new(
            "InvalidParameterValue",
            "Invalid Auto Scaling owner",
        ));
    }
    let task = &input["task"];
    let request = &task["request"];
    if task["kind"] == "launch" && task["instance"].is_null() {
        let token = required(request, "ClientToken")?;
        if token
            .strip_prefix("asg-")
            .is_none_or(|v| uuid::Uuid::parse_str(v).is_err())
        {
            return Err(Error::new(
                "InvalidParameterValue",
                "Auto Scaling launches require a durable client token",
            ));
        }
        let mut result = super::handle(app, ctx, "RunInstances", request).await?;
        let instance = &result["instancesSet"][0];
        let iid = required(instance, "instanceId")?;
        let mut db = app.store.lock()?;
        let tx = db.transaction()?;
        let mut document = load(&tx, ctx, "instance", iid)?;
        let mut attributes = attrs(&tx, ctx, iid)?;
        if attributes["autoScalingOwner"]
            .as_str()
            .is_some_and(|v| v != owner)
        {
            return Err(Error::new(
                "InvalidParameterValue",
                "Instance belongs to another Auto Scaling group",
            ));
        }
        attributes["autoScalingOwner"] = json!(owner);
        let tags = document["tagSet"]
            .as_array_mut()
            .ok_or_else(|| Error::internal("Invalid instance tags"))?;
        tags.retain(|t| t["key"] != "aws:autoscaling:groupName");
        tags.push(json!({"key":"aws:autoscaling:groupName","value":name}));
        save(&tx, ctx, "instance", iid, &document)?;
        save_attrs(&tx, ctx, iid, &attributes)?;
        tx.commit()?;
        result["instancesSet"][0] = document;
        return Ok(result);
    }
    let iid = required(task, "instance")?;
    let instance = {
        let db = app.store.lock()?;
        let instance = load(&db, ctx, "instance", iid)?;
        if attrs(&db, ctx, iid)?["autoScalingOwner"] != owner {
            return Err(Error::new(
                "InvalidParameterValue",
                "Instance belongs to another Auto Scaling group",
            ));
        }
        instance
    };
    if task["kind"] == "launch" {
        return Ok(json!({"instancesSet":[instance]}));
    }
    if !matches!(task["kind"].as_str(), Some("terminate" | "start" | "stop"))
        || request["InstanceId.1"] != iid
    {
        return Err(Error::new(
            "InvalidParameterValue",
            "Invalid Auto Scaling instance operation",
        ));
    }
    if matches!(task["kind"].as_str(), Some("start" | "stop")) {
        let starting = task["kind"] == "start";
        let state = instance["instanceState"]["name"].as_str();
        if (starting && matches!(state, Some("pending" | "running")))
            || (!starting && matches!(state, Some("stopping" | "stopped")))
        {
            return Ok(json!({"instancesSet":[instance]}));
        }
        super::handle(
            app,
            ctx,
            if starting { "StartInstances" } else { "StopInstances" },
            &json!({"InstanceId.1":iid}),
        )
        .await?;
        let db = app.store.lock()?;
        let instance = load(&db, ctx, "instance", iid)?;
        return Ok(json!({"instancesSet":[instance]}));
    }
    if instance["instanceState"]["name"] == "terminated" {
        return Ok(json!({}));
    }
    super::handle(
        app,
        ctx,
        "ModifyInstanceAttribute",
        &json!({"InstanceId":iid,"DisableApiTermination.Value":"false"}),
    )
    .await?;
    super::handle(app, ctx, "TerminateInstances", &json!({"InstanceId.1":iid})).await
}

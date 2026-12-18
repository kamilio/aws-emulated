//! Read live EC2 facts without copying its catalog into Auto Scaling storage.
use super::*;

pub(super) fn remote(db: &Connection, internal: &Value) -> Result<bool, Error> {
    let local: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='ec2_resources')",
        [],
        |r| r.get(0),
    )?;
    Ok(internal["ec2Owner"] == "remote" || !local)
}
pub(super) fn selector(group: &Value) -> Value {
    let mut input = json!({});
    for (key, value) in group["LaunchTemplate"].as_object().into_iter().flatten() {
        if key != "LaunchTemplateName" || group["LaunchTemplate"].get("LaunchTemplateId").is_none()
        {
            input[format!("LaunchTemplate.{key}")] = value.clone();
        }
    }
    input
}
fn proposed(group: &Value, input: &Value, prefix: &str) -> Value {
    let mut group = group.clone();
    if input.get("LaunchConfigurationName").is_some() {
        group.as_object_mut().expect("group").remove("LaunchTemplate");
    }
    let mut template = json!({});
    for field in ["LaunchTemplateId", "LaunchTemplateName", "Version"] {
        if let Some(value) = input.get(format!("{prefix}{field}")) {
            template[field] = value.clone();
        }
    }
    if !template.as_object().expect("template").is_empty() {
        if template.get("Version").is_none() {
            template["Version"] = json!("$Default");
        }
        group["LaunchTemplate"] = template;
    }
    if let Some(subnets) = input.get("VPCZoneIdentifier") {
        group["VPCZoneIdentifier"] = subnets.clone();
    }
    group
}
async fn fetch_ec2(
    app: &App,
    ctx: &Context,
    group: &Value,
    internal: &Value,
    proposed: Option<Value>,
) -> Result<Value, Error> {
    let refresh = {
        let db = app.store.lock()?;
        let refresh = refreshes::active(&db, ctx, text(group, "AutoScalingGroupName"))?;
        if !remote(&db, internal)? {
            return Ok(json!({"current":group,"internal":internal,"refresh":refresh}));
        }
        refresh
    };
    let mut selected = vec![group.clone()];
    if let Some(proposed) = proposed {
        selected.push(proposed);
    }
    if let Some((doc, state)) = &refresh {
        for template in [
            &doc["DesiredConfiguration"]["LaunchTemplate"],
            &state["template"],
        ] {
            if template.is_object() {
                selected.push(json!({"LaunchTemplate":template}));
            }
        }
    }
    let mut templates = vec![];
    let mut subnets = BTreeSet::new();
    for group in selected {
        if group["LaunchTemplate"].is_object() {
            let value = selector(&group);
            if !templates.contains(&value) {
                templates.push(value);
            }
        }
        subnets.extend(
            text(&group, "VPCZoneIdentifier")
                .split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned),
        );
    }
    let instances = group["Instances"]
        .as_array()
        .into_iter()
        .flatten()
        .chain(internal["warm"].as_array().into_iter().flatten())
        .map(|v| v["InstanceId"].clone())
        .collect::<Vec<_>>();
    let mut facts =
        if internal["deleting"] == true && instances.is_empty() && internal.get("task").is_none() {
            json!({"remote":true,"templates":[],"subnets":{},"instances":{},"managedImages":[]})
        } else {
            let services = app
                .services
                .as_ref()
                .ok_or_else(|| Error::unsupported("Auto Scaling requires discovered EC2"))?;
            services
                .json(
                    ctx,
                    "ec2",
                    "AwsEmulatedEc2.DescribeAutoScalingResources",
                    &json!({"templates":templates,"subnets":subnets,"instances":instances}),
                )
                .await?
        };
    if facts["remote"] != true
        || !facts["templates"].is_array()
        || !facts["subnets"].is_object()
        || !facts["instances"].is_object()
    {
        return Err(Error::internal("Invalid discovered Auto Scaling resources"));
    }
    facts["current"] = group.clone();
    facts["internal"] = internal.clone();
    facts["refresh"] = json!(refresh);
    Ok(facts)
}
pub(super) async fn fetch(
    app: &App,
    ctx: &Context,
    group: &Value,
    internal: &Value,
    proposed: Option<Value>,
) -> Result<Value, Error> {
    let mut checked = fetch_ec2(app, ctx, group, internal, proposed).await?;
    checked["targets"] = target_catalog::fetch(app, ctx, group, internal).await?;
    Ok(checked)
}
pub(super) async fn prepare(
    app: &App,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if !matches!(
        action,
        "CreateAutoScalingGroup"
            | "UpdateAutoScalingGroup"
            | "StartInstanceRefresh"
            | "AttachLoadBalancerTargetGroups"
            | "DetachLoadBalancerTargetGroups"
            | "DescribeLoadBalancerTargetGroups"
    ) {
        return Ok(Value::Null);
    }
    let (group, internal) = {
        let db = app.store.lock()?;
        let name = required(input, "AutoScalingGroupName")?;
        if action == "CreateAutoScalingGroup" {
            (
                json!({"AutoScalingGroupName":name,"AutoScalingGroupARN":format!("arn:{}:autoscaling:{}:{}:autoScalingGroup:{}:autoScalingGroupName/{name}",ctx.partition(),ctx.region,ctx.account,uuid::Uuid::new_v4())}),
                Value::Null,
            )
        } else {
            let current = load(&db, ctx, name)?;
            // Local refresh validation reads the group and EC2 in one transaction.
            if action == "StartInstanceRefresh" && !remote(&db, &current.1)? {
                return Ok(Value::Null);
            }
            current
        }
    };
    if internal["eks"].is_object() {
        let db = app.store.lock()?;
        protect_managed(&db, ctx, action, input)?;
        return Ok(
            json!({"current":group,"internal":internal,"refresh":refreshes::active(&db,ctx,text(&group,"AutoScalingGroupName"))?}),
        );
    }
    if action == "DescribeLoadBalancerTargetGroups" {
        let refresh = refreshes::active(
            &*app.store.lock()?,
            ctx,
            text(&group, "AutoScalingGroupName"),
        )?;
        let targets = target_catalog::fetch(app, ctx, &group, &internal).await?;
        return Ok(
            json!({"current":group,"internal":internal,"refresh":refresh,"targets":targets}),
        );
    }
    let prefix = if action == "StartInstanceRefresh" {
        "DesiredConfiguration.LaunchTemplate."
    } else {
        "LaunchTemplate."
    };
    let selected = proposed(&group, input, prefix);
    fetch(app, ctx, &group, &internal, Some(selected)).await
}
pub(super) fn unchanged(db: &Connection, ctx: &Context, checked: &Value) -> Result<bool, Error> {
    if !checked["current"].is_object() {
        return Ok(true);
    }
    let name = required(&checked["current"], "AutoScalingGroupName")?;
    let current = load(db, ctx, name)?;
    Ok(current.0 == checked["current"]
        && current.1 == checked["internal"]
        && json!(refreshes::active(db, ctx, name)?) == checked["refresh"])
}
pub(super) fn resource(
    db: &Connection,
    ctx: &Context,
    kind: &str,
    id: &str,
    checked: &Value,
) -> Result<Value, Error> {
    if checked["remote"] == true {
        return checked[if kind == "instance" {
            "instances"
        } else {
            "subnets"
        }]
        .get(id)
        .cloned()
        .ok_or_else(|| {
            Error::new(
                if kind == "instance" {
                    "InvalidInstanceID.NotFound"
                } else {
                    "InvalidSubnetID.NotFound"
                },
                format!("{kind} does not exist"),
            )
        });
    }
    #[cfg(feature = "ec2")]
    {
        ec2::load(db, ctx, kind, id)
    }
    #[cfg(not(feature = "ec2"))]
    {
        let _ = (db, ctx, kind, id);
        Err(Error::unsupported(
            "Restore EC2 to use the saved local Auto Scaling catalog",
        ))
    }
}
pub(super) fn template(
    db: &Connection,
    ctx: &Context,
    group: &Value,
    checked: &Value,
) -> Result<(Value, Value), Error> {
    if let Some(name) = group["LaunchConfigurationName"].as_str() {
        let config = configurations::get(db, ctx, name)?;
        return Ok((launch_request::request(&config)?, Value::Null));
    }
    let input = selector(group);
    if checked["remote"] == true {
        let row = checked["templates"]
            .as_array()
            .into_iter()
            .flatten()
            .find(|v| {
                v["selector"] == input
                    || (input["LaunchTemplate.LaunchTemplateId"].is_string()
                        && input["LaunchTemplate.LaunchTemplateId"]
                            == v["selected"]["launchTemplateId"]
                        && input["LaunchTemplate.Version"] == v["selected"]["version"])
            })
            .ok_or_else(|| {
                Error::new(
                    "ResourceContention",
                    "Launch template selection changed; retry the request",
                )
            })?;
        if row["error"].is_object() {
            return Err(Error::new(
                required(&row["error"], "code")?,
                required(&row["error"], "message")?,
            ));
        }
        return Ok((row["request"].clone(), row["selected"].clone()));
    }
    #[cfg(feature = "ec2")]
    {
        let (data, selected) = ec2::templates::resolve(db, ctx, &input)?;
        Ok((
            data,
            selected.ok_or_else(|| invalid("LaunchTemplate is required"))?,
        ))
    }
    #[cfg(not(feature = "ec2"))]
    {
        let _ = (db, ctx, input);
        Err(Error::unsupported(
            "Restore EC2 to use the saved local Auto Scaling catalog",
        ))
    }
}
pub(super) fn managed_image(
    db: &Connection,
    ctx: &Context,
    data: &Value,
    checked: &Value,
) -> Result<bool, Error> {
    if checked["remote"] == true {
        return Ok(checked["managedImages"]
            .as_array()
            .is_some_and(|v| v.contains(&data["ImageId"])));
    }
    #[cfg(feature = "ec2")]
    {
        Ok(db.query_row("SELECT EXISTS(SELECT 1 FROM ec2_resources WHERE account=?1 AND region=?2 AND kind='image' AND id=?3 AND json_extract(attributes,'$.runtime')='eks')",params![ctx.account,ctx.region,data["ImageId"].as_str()],|r|r.get(0))?)
    }
    #[cfg(not(feature = "ec2"))]
    {
        let _ = (db, ctx, data);
        Err(Error::unsupported(
            "Restore EC2 to use the saved local Auto Scaling catalog",
        ))
    }
}

use super::*;

pub(super) fn get(db: &Connection, ctx: &Context, name: &str) -> Result<Value, Error> {
    let document: Option<String> = db.query_row(
        "SELECT document FROM autoscaling_launch_configurations WHERE account=?1 AND region=?2 AND name=?3",
        params![ctx.account, ctx.region, name],
        |row| row.get(0),
    ).optional()?;
    let document = document.ok_or_else(|| invalid("Launch configuration does not exist"))?;
    Ok(serde_json::from_str(&document)?)
}

pub(super) fn count(db: &Connection, ctx: &Context) -> Result<i64, Error> {
    Ok(db.query_row(
        "SELECT COUNT(*) FROM autoscaling_launch_configurations WHERE account=?1 AND region=?2",
        params![ctx.account, ctx.region],
        |row| row.get(0),
    )?)
}

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if action == "DescribeLaunchConfigurations" {
        let names = strings(input, "LaunchConfigurationNames");
        if names.len() > 50 || names.iter().any(|name| name.is_empty() || name.len() > 255) {
            return Err(invalid("Invalid LaunchConfigurationNames"));
        }
        let mut statement = db.prepare("SELECT name,document FROM autoscaling_launch_configurations WHERE account=?1 AND region=?2 ORDER BY name")?;
        let mut rows = vec![];
        for row in statement.query_map(params![ctx.account, ctx.region], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })? {
            let (name, document) = row?;
            if names.is_empty() || names.contains(&name) {
                rows.push(serde_json::from_str(&document)?);
            }
        }
        return paginate(ctx, action, input, "LaunchConfigurations", rows);
    }
    let name = required(input, "LaunchConfigurationName")?;
    if name.len() > 255 || name.contains(':') {
        return Err(invalid("Invalid LaunchConfigurationName"));
    }
    if action == "DeleteLaunchConfiguration" {
        if groups(db, ctx)?
            .iter()
            .any(|group| group["LaunchConfigurationName"] == name)
        {
            return Err(Error::new(
                "ResourceInUse",
                "Launch configuration is in use by an Auto Scaling group",
            ));
        }
        db.execute("DELETE FROM autoscaling_launch_configurations WHERE account=?1 AND region=?2 AND name=?3", params![ctx.account, ctx.region, name])?;
        return Ok(json!({}));
    }
    let exists: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM autoscaling_launch_configurations WHERE account=?1 AND region=?2 AND name=?3)", params![ctx.account, ctx.region, name], |row| row.get(0))?;
    if exists {
        return Err(Error::new(
            "AlreadyExists",
            "Launch configuration already exists",
        ));
    }
    if count(db, ctx)? >= 200 {
        return Err(Error::new(
            "LimitExceeded",
            "Launch configuration limit exceeded",
        ));
    }
    if input.get("InstanceId").is_some() {
        return Err(Error::unsupported(
            "Creating a launch configuration from an instance",
        ));
    }
    required(input, "ImageId")?;
    required(input, "InstanceType")?;
    let mut document = json!({
        "LaunchConfigurationName":name,
        "LaunchConfigurationARN":format!("arn:{}:autoscaling:{}:{}:launchConfiguration:{}:launchConfigurationName/{name}",ctx.partition(),ctx.region,ctx.account,uuid::Uuid::new_v4()),
        "CreatedTime":chrono::Utc::now().to_rfc3339(),
        "InstanceMonitoring":{"Enabled":boolean(input,"InstanceMonitoring.Enabled",true)?},
        "EbsOptimized":boolean(input,"EbsOptimized",false)?,
        "UserData":"",
        "SecurityGroups":[],
        "BlockDeviceMappings":[]
    });
    for (key, max) in [
        ("ImageId", 255),
        ("InstanceType", 255),
        ("KeyName", 255),
        ("ClassicLinkVPCId", 255),
        ("UserData", 21847),
        ("KernelId", 255),
        ("RamdiskId", 255),
        ("SpotPrice", 255),
        ("IamInstanceProfile", 1600),
        ("PlacementTenancy", 64),
    ] {
        if let Some(value) = input.get(key) {
            let value = value
                .as_str()
                .ok_or_else(|| invalid(format!("Invalid {key}")))?;
            if value.len() > max || (value.is_empty() && key != "UserData") {
                return Err(invalid(format!("Invalid {key}")));
            }
            document[key] = json!(value);
        }
    }
    if input.get("AssociatePublicIpAddress").is_some() {
        document["AssociatePublicIpAddress"] =
            json!(boolean(input, "AssociatePublicIpAddress", false)?);
    }
    for key in ["SecurityGroups", "ClassicLinkVPCSecurityGroups"] {
        let values = strings(input, key);
        if values
            .iter()
            .any(|value| value.is_empty() || value.len() > 255)
        {
            return Err(invalid(format!("Invalid {key}")));
        }
        if !values.is_empty() {
            document[key] = json!(values);
        }
    }
    let mut mappings = vec![];
    for mapping in members(input, "BlockDeviceMappings") {
        let device = required(&mapping, "DeviceName")?;
        if device.len() > 255 {
            return Err(invalid("Invalid DeviceName"));
        }
        let mut result = json!({"DeviceName":device});
        for key in ["VirtualName", "Ebs.SnapshotId", "Ebs.VolumeType"] {
            if let Some(value) = mapping.get(key) {
                let value = value
                    .as_str()
                    .filter(|value| !value.is_empty() && value.len() <= 255)
                    .ok_or_else(|| invalid(format!("Invalid {key}")))?;
                if let Some(field) = key.strip_prefix("Ebs.") {
                    result["Ebs"][field] = json!(value);
                } else {
                    result[key] = json!(value);
                }
            }
        }
        for key in ["NoDevice", "Ebs.DeleteOnTermination", "Ebs.Encrypted"] {
            if mapping.get(key).is_some() {
                let value = json!(boolean(&mapping, key, false)?);
                if let Some(field) = key.strip_prefix("Ebs.") {
                    result["Ebs"][field] = value;
                } else {
                    result[key] = value;
                }
            }
        }
        for (key, min, max) in [
            ("VolumeSize", 1, 16384),
            ("Iops", 100, 20000),
            ("Throughput", 125, 1000),
        ] {
            let field = format!("Ebs.{key}");
            if mapping.get(&field).is_some() {
                let value = integer(&mapping, &field, min, min)?;
                if value > max {
                    return Err(invalid(format!("Invalid {field}")));
                }
                result["Ebs"][key] = json!(value);
            }
        }
        mappings.push(result);
    }
    document["BlockDeviceMappings"] = json!(mappings);
    for (key, allowed) in [
        ("HttpTokens", ["optional", "required"]),
        ("HttpEndpoint", ["disabled", "enabled"]),
    ] {
        if let Some(value) = input.get(format!("MetadataOptions.{key}")) {
            if !value.as_str().is_some_and(|value| allowed.contains(&value)) {
                return Err(invalid(format!("Invalid {key}")));
            }
            document["MetadataOptions"][key] = value.clone();
        }
    }
    if input
        .get("MetadataOptions.HttpPutResponseHopLimit")
        .is_some()
    {
        let value = integer(input, "MetadataOptions.HttpPutResponseHopLimit", 1, 1)?;
        if value > 64 {
            return Err(invalid("Invalid HttpPutResponseHopLimit"));
        }
        document["MetadataOptions"]["HttpPutResponseHopLimit"] = json!(value);
    }
    db.execute("INSERT INTO autoscaling_launch_configurations(account,region,name,document) VALUES(?1,?2,?3,?4)", params![ctx.account, ctx.region, name, document.to_string()])?;
    Ok(json!({}))
}

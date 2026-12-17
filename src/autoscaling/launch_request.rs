use super::*;

pub(super) fn request(config: &Value) -> Result<Value, Error> {
    let mut request = json!({});
    for field in ["ImageId", "InstanceType"] {
        request[field] = json!(required(config, field)?);
    }
    for field in ["KeyName", "UserData"] {
        if let Some(value) = config[field].as_str().filter(|v| !v.is_empty()) {
            request[field] = json!(value);
        }
    }
    for field in ["KernelId", "RamdiskId", "SpotPrice", "ClassicLinkVPCId"] {
        if config[field].as_str().is_some_and(|v| !v.is_empty()) {
            return Err(Error::unsupported(&format!("Launch configuration {field}")));
        }
    }
    if config["ClassicLinkVPCSecurityGroups"]
        .as_array()
        .is_some_and(|v| !v.is_empty())
        || config["EbsOptimized"] == true
    {
        return Err(Error::unsupported(
            "ClassicLink or EBS-optimized launch configurations",
        ));
    }
    if let Some(tenancy) = config["PlacementTenancy"].as_str() {
        if tenancy != "default" {
            return Err(Error::unsupported("Dedicated instance tenancy"));
        }
        request["Placement.Tenancy"] = json!(tenancy);
    }
    if let Some(profile) = config["IamInstanceProfile"]
        .as_str()
        .filter(|v| !v.is_empty())
    {
        let field = if profile.starts_with("arn:") {
            "Arn"
        } else {
            "Name"
        };
        request[format!("IamInstanceProfile.{field}")] = json!(profile);
    }
    if let Some(enabled) = config["InstanceMonitoring"]["Enabled"].as_bool() {
        request["Monitoring.Enabled"] = json!(enabled.to_string());
    }
    for (field, value) in config["MetadataOptions"].as_object().into_iter().flatten() {
        request[format!("MetadataOptions.{field}")] = match value {
            Value::String(_) => value.clone(),
            _ => json!(value.to_string()),
        };
    }
    let public_ip = config["AssociatePublicIpAddress"].as_bool();
    if let Some(enabled) = public_ip {
        request["NetworkInterface.1.DeviceIndex"] = json!("0");
        request["NetworkInterface.1.AssociatePublicIpAddress"] = json!(enabled.to_string());
    }
    for (index, group) in config["SecurityGroups"]
        .as_array()
        .into_iter()
        .flatten()
        .enumerate()
    {
        let group = group
            .as_str()
            .ok_or_else(|| invalid("Invalid security group"))?;
        let field = if group.starts_with("sg-") {
            if public_ip.is_some() {
                "NetworkInterface.1.SecurityGroupId"
            } else {
                "SecurityGroupId"
            }
        } else {
            if public_ip.is_some() {
                return Err(Error::unsupported(
                    "Security group names with AssociatePublicIpAddress",
                ));
            }
            "SecurityGroup"
        };
        request[format!("{field}.{}", index + 1)] = json!(group);
    }
    for (index, mapping) in config["BlockDeviceMappings"]
        .as_array()
        .into_iter()
        .flatten()
        .enumerate()
    {
        if mapping["NoDevice"] == true
            || mapping["VirtualName"]
                .as_str()
                .is_some_and(|v| !v.is_empty())
        {
            return Err(Error::unsupported(
                "Suppressed or ephemeral launch block devices",
            ));
        }
        let prefix = format!("BlockDeviceMapping.{}", index + 1);
        request[format!("{prefix}.DeviceName")] = json!(required(mapping, "DeviceName")?);
        for (field, value) in mapping["Ebs"].as_object().into_iter().flatten() {
            request[format!("{prefix}.Ebs.{field}")] = match value {
                Value::String(_) => value.clone(),
                _ => json!(value.to_string()),
            };
        }
    }
    Ok(request)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn translates_described_configuration_to_query_parameters() {
        let config = json!({
            "LaunchConfigurationName":"web", "ImageId":"ami-123", "InstanceType":"t3.micro",
            "UserData":"ZWNobyBoaQ==", "IamInstanceProfile":"arn:aws:iam::123:instance-profile/web",
            "InstanceMonitoring":{"Enabled":true}, "AssociatePublicIpAddress":false,
            "SecurityGroups":["sg-123"], "EbsOptimized":false,
            "MetadataOptions":{"HttpTokens":"required","HttpPutResponseHopLimit":2},
            "BlockDeviceMappings":[{"DeviceName":"/dev/sda1","NoDevice":false,
                "Ebs":{"VolumeSize":16,"DeleteOnTermination":true,"VolumeType":"gp3"}}]
        });
        let input = request(&config).unwrap();
        assert_eq!(input["ImageId"], "ami-123");
        assert_eq!(input["UserData"], "ZWNobyBoaQ==");
        assert_eq!(
            input["IamInstanceProfile.Arn"],
            config["IamInstanceProfile"]
        );
        assert_eq!(input["Monitoring.Enabled"], "true");
        assert_eq!(input["MetadataOptions.HttpPutResponseHopLimit"], "2");
        assert_eq!(input["NetworkInterface.1.SecurityGroupId.1"], "sg-123");
        assert_eq!(
            input["NetworkInterface.1.AssociatePublicIpAddress"],
            "false"
        );
        assert_eq!(input["BlockDeviceMapping.1.Ebs.VolumeSize"], "16");
        assert_eq!(
            input["BlockDeviceMapping.1.Ebs.DeleteOnTermination"],
            "true"
        );
        assert!(input.as_object().unwrap().values().all(Value::is_string));
        assert!(input.get("SubnetId").is_none());
        assert!(input.get("MinCount").is_none());
        let mut unsupported = config;
        unsupported["SpotPrice"] = json!("0.01");
        assert!(request(&unsupported).is_err());
    }
}

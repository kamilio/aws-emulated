use super::*;

pub(super) fn get(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let id = required(input, "InstanceId")?;
    let instance = load(db, ctx, "instance", id)?;
    let attrs = attributes(db, ctx, id)?;
    let mut data = json!({});
    for field in [
        "ImageId",
        "InstanceType",
        "KeyName",
        "EbsOptimized",
        "CpuOptions",
        "PrivateDnsNameOptions",
        "EnclaveOptions",
        "CapacityReservationSpecification",
    ] {
        let key = format!("{}{}", field[..1].to_ascii_lowercase(), &field[1..]);
        if let Some(value) = instance.get(&key).filter(|v| !v.is_null()) {
            data[field] = value.clone();
        }
    }
    for field in [
        "DisableApiTermination",
        "DisableApiStop",
        "InstanceInitiatedShutdownBehavior",
    ] {
        let key = format!("{}{}", field[..1].to_ascii_lowercase(), &field[1..]);
        if let Some(value) = attrs.get(&key).filter(|v| !v.is_null()) {
            data[field] = value.clone();
        }
    }
    if let Some(user_data) = attrs["userData"].as_str().filter(|v| !v.is_empty()) {
        data["UserData"] = json!(base64::engine::general_purpose::STANDARD.encode(user_data));
    }
    if !instance["monitoring"]["state"].is_null() {
        data["Monitoring.Enabled"] = json!(instance["monitoring"]["state"] == "enabled");
    }
    if let Some(credits) = credits::stored(&instance, &attrs) {
        data["CreditSpecification.CpuCredits"] = json!(credits);
    }
    if let Some(arn) = instance["iamInstanceProfile"].get("arn") {
        data["IamInstanceProfile.Arn"] = arn.clone();
    }
    for field in [
        "HttpTokens",
        "HttpPutResponseHopLimit",
        "HttpEndpoint",
        "HttpProtocolIpv6",
        "InstanceMetadataTags",
    ] {
        let key = format!("{}{}", field[..1].to_ascii_lowercase(), &field[1..]);
        if let Some(value) = instance["metadataOptions"].get(key) {
            data[format!("MetadataOptions.{field}")] = value.clone();
        }
    }
    if let Some(value) = instance["maintenanceOptions"].get("autoRecovery") {
        data["MaintenanceOptions.AutoRecovery"] = value.clone();
    }
    for field in [
        "AvailabilityZone",
        "Affinity",
        "GroupName",
        "GroupId",
        "PartitionNumber",
        "HostId",
        "Tenancy",
        "HostResourceGroupArn",
    ] {
        let key = format!("{}{}", field[..1].to_ascii_lowercase(), &field[1..]);
        if let Some(value) = instance["placement"].get(key).filter(|v| !v.is_null()) {
            data[format!("Placement.{field}")] = value.clone();
        }
    }
    for (index, mapping) in instance["blockDeviceMapping"]
        .as_array()
        .into_iter()
        .flatten()
        .enumerate()
    {
        let prefix = format!("BlockDeviceMapping.{}", index + 1);
        data[format!("{prefix}.DeviceName")] = mapping["deviceName"].clone();
        if let Some(volume_id) = mapping["ebs"]["volumeId"].as_str() {
            let volume = load(db, ctx, "volume", volume_id)?;
            for (field, key) in [
                ("VolumeSize", "size"),
                ("VolumeType", "volumeType"),
                ("Iops", "iops"),
                ("Throughput", "throughput"),
                ("Encrypted", "encrypted"),
                ("KmsKeyId", "kmsKeyId"),
                ("SnapshotId", "snapshotId"),
            ] {
                if let Some(value) = volume
                    .get(key)
                    .filter(|v| !v.is_null() && v.as_str() != Some(""))
                {
                    data[format!("{prefix}.Ebs.{field}")] = value.clone();
                }
            }
            if let Some(value) = mapping["ebs"].get("deleteOnTermination") {
                data[format!("{prefix}.Ebs.DeleteOnTermination")] = value.clone();
            }
        }
    }
    for (index, reference) in instance["networkInterfaceSet"]
        .as_array()
        .into_iter()
        .flatten()
        .enumerate()
    {
        let interface = load(
            db,
            ctx,
            "network-interface",
            required(reference, "networkInterfaceId")?,
        )?;
        let prefix = format!("NetworkInterface.{}", index + 1);
        for (field, key) in [
            ("SubnetId", "subnetId"),
            ("Description", "description"),
            ("InterfaceType", "interfaceType"),
        ] {
            if let Some(value) = interface.get(key).filter(|v| !v.is_null()) {
                data[format!("{prefix}.{field}")] = value.clone();
            }
        }
        for (field, key) in [
            ("DeviceIndex", "deviceIndex"),
            ("NetworkCardIndex", "networkCardIndex"),
            ("DeleteOnTermination", "deleteOnTermination"),
        ] {
            if let Some(value) = interface["attachment"].get(key) {
                data[format!("{prefix}.{field}")] = value.clone();
            }
        }
        if interface["attachment"]["deviceIndex"] == 0 {
            if let Some(value) = attrs.get("autoPublicIp") {
                data[format!("{prefix}.AssociatePublicIpAddress")] = value.clone();
            }
        }
        for (group_index, group) in interface["groupSet"]
            .as_array()
            .into_iter()
            .flatten()
            .enumerate()
        {
            data[format!("{prefix}.SecurityGroupId.{}", group_index + 1)] =
                group["groupId"].clone();
        }
        for (prefix_index, delegated) in interface["ipv4PrefixSet"]
            .as_array()
            .into_iter()
            .flatten()
            .enumerate()
        {
            data[format!("{prefix}.Ipv4Prefix.{}.Ipv4Prefix", prefix_index + 1)] =
                delegated["ipv4Prefix"].clone();
        }
        for (prefix_index, delegated) in interface["ipv6PrefixSet"]
            .as_array()
            .into_iter()
            .flatten()
            .enumerate()
        {
            data[format!("{prefix}.Ipv6Prefix.{}.Ipv6Prefix", prefix_index + 1)] =
                delegated["ipv6Prefix"].clone();
        }
        for (ip_index, ip) in interface["ipv6AddressesSet"]
            .as_array()
            .into_iter()
            .flatten()
            .enumerate()
        {
            data[format!("{prefix}.Ipv6Addresses.{}.Ipv6Address", ip_index + 1)] =
                ip["ipv6Address"].clone();
            if ip["isPrimaryIpv6"] == true {
                data[format!("{prefix}.PrimaryIpv6")] = json!(true);
            }
            if let Some(primary) = ip.get("isPrimaryIpv6") {
                data[format!("{prefix}.Ipv6Addresses.{}.IsPrimaryIpv6", ip_index + 1)] =
                    primary.clone();
            }
        }
        if interface["privateIpAddressesSet"]
            .as_array()
            .is_none_or(Vec::is_empty)
            && let Some(ip) = interface["privateIpAddress"].as_str()
        {
            data[format!("{prefix}.PrivateIpAddress")] = json!(ip);
        }
        for (ip_index, ip) in interface["privateIpAddressesSet"]
            .as_array()
            .into_iter()
            .flatten()
            .enumerate()
        {
            for (field, key) in [
                ("PrivateIpAddress", "privateIpAddress"),
                ("Primary", "primary"),
            ] {
                if let Some(value) = ip.get(key) {
                    data[format!("{prefix}.PrivateIpAddresses.{}.{field}", ip_index + 1)] =
                        value.clone();
                }
            }
        }
    }
    let tags: Vec<_> = instance["tagSet"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|tag| !text(tag, "key").starts_with("aws:"))
        .cloned()
        .collect();
    if !tags.is_empty() {
        data["TagSpecification"] = json!([{"resourceType":"instance","tagSet":tags}]);
    }
    Ok(json!({"launchTemplateData":super::super::templates::response_data(&data, "")}))
}

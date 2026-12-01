use super::*;
mod capture;
mod copy;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
pub(super) use capture::{defer_restore, protect_instance, reconcile};

pub(super) fn handles(action: &str) -> bool {
    matches!(
        action,
        "RegisterImage"
            | "CreateImage"
            | "CopyImage"
            | "DeregisterImage"
            | "DescribeImages"
            | "DescribeImageAttribute"
            | "ModifyImageAttribute"
    )
}

fn mapped(app: &App, ctx: &Context, id: &str) -> Option<Value> {
    app.instances.images.get(id).map(|path| json!({"imageId":id,"imageState":"available","name":path.file_stem().and_then(|s|s.to_str()).unwrap_or("local"),"description":"Local x86_64 cloud image","imageOwnerId":ctx.account,"isPublic":false,"architecture":"x86_64","virtualizationType":"hvm","hypervisor":"xen","rootDeviceType":"ebs","rootDeviceName":"/dev/vda","enaSupport":true,"imageType":"machine","creationDate":fs::metadata(path).and_then(|meta|meta.modified()).map(|modified|chrono::DateTime::<chrono::Utc>::from(modified).to_rfc3339()).unwrap_or_default(),"blockDeviceMapping":[{"deviceName":"/dev/vda","ebs":{"volumeSize":8,"volumeType":"gp3","deleteOnTermination":true,"encrypted":false}}]}))
}
pub(super) fn get(app: &App, db: &Connection, ctx: &Context, id: &str) -> Result<Value, Error> {
    let image = mapped(app, ctx, id)
        .map(Ok)
        .unwrap_or_else(|| load(db, ctx, "image", id))?;
    if image["imageState"] == "deregistered" {
        return Err(missing("image", id));
    }
    Ok(image)
}

pub(super) async fn handle(
    app: &Arc<App>,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let _operation = if matches!(action, "DescribeImages" | "DescribeImageAttribute") {
        None
    } else {
        Some(app.store.ec2_operations.lock().await)
    };
    let mut db = app.store.lock()?;
    let tx = db.transaction()?;
    let result = match action {
        "RegisterImage" => register(app, &tx, ctx, input)?,
        "CreateImage" => capture::create(app, &tx, ctx, input)?,
        "CopyImage" => copy::create(app, &tx, ctx, input)?,
        "DescribeImages" => describe(app, &tx, ctx, input)?,
        "DescribeImageAttribute" => {
            let image = get(app, &tx, ctx, required(input, "ImageId")?)?;
            let attribute = required(input, "Attribute")?;
            let value = match attribute {
                "description" | "sriovNetSupport" | "bootMode" => json!({"value":image[attribute]}),
                "blockDeviceMapping" => image[attribute].clone(),
                "launchPermission" | "productCodes" => json!([]),
                _ => return Err(Error::unsupported("Image attribute")),
            };
            json!({"imageId":image["imageId"],attribute:value})
        }
        "ModifyImageAttribute" => {
            let id = required(input, "ImageId")?;
            let mut image = load(&tx, ctx, "image", id)?;
            if image["imageState"] == "deregistered" {
                return Err(missing("image", id));
            }
            for key in input.as_object().unwrap().keys() {
                if !matches!(
                    key.as_str(),
                    "Action" | "Version" | "ImageId" | "Description.Value" | "Attribute" | "Value"
                ) {
                    return Err(Error::unsupported(&format!("Image attribute {key}")));
                }
            }
            if input.get("Description.Value").is_some()
                && (input.get("Attribute").is_some() || input.get("Value").is_some())
            {
                return Err(invalid("Specify Description or Attribute/Value, not both"));
            }
            let description = if let Some(description) = input["Description.Value"].as_str() {
                description
            } else if input["Attribute"] == "description" {
                required(input, "Value")?
            } else {
                return Err(Error::unsupported("Image attribute modification"));
            };
            validate_description(description)?;
            image["description"] = json!(description);
            save(&tx, ctx, "image", id, &image)?;
            json!({"return":true})
        }
        "DeregisterImage" => {
            let id = required(input, "ImageId")?;
            let mut image = load(&tx, ctx, "image", id)?;
            if image["imageState"] == "deregistered" {
                return Err(missing("image", id));
            }
            if input["DeleteAssociatedSnapshots"]
                .as_str()
                .map(boolean)
                .transpose()?
                .unwrap_or(false)
            {
                return Err(Error::unsupported(
                    "DeregisterImage DeleteAssociatedSnapshots",
                ));
            }
            let attrs = capture::attributes(&tx, ctx, id)?;
            if attrs.get("operation").is_some() || attrs["clientToken"].is_string() {
                image["imageState"] = json!("deregistered");
                save(&tx, ctx, "image", id, &image)?;
            } else {
                remove(&tx, ctx, "image", id)?;
            }
            json!({"return":true})
        }
        _ => unreachable!(),
    };
    tx.commit()?;
    Ok(result)
}
fn validate_description(value: &str) -> Result<(), Error> {
    if value.chars().count() > 255 {
        return Err(invalid("Image description exceeds 255 characters"));
    }
    Ok(())
}
fn validate_name<'a>(
    app: &App,
    db: &Connection,
    ctx: &Context,
    input: &'a Value,
) -> Result<&'a str, Error> {
    let name = required(input, "Name")?;
    if !(3..=128).contains(&name.len())
        || !name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || "()[] ./-'@_".contains(c))
    {
        return Err(Error::new("InvalidAMIName.Malformed", "Invalid AMI name"));
    }
    if list(db, ctx, "image")?
        .iter()
        .any(|v| v["name"] == name && v["imageState"] != "deregistered")
        || app
            .instances
            .images
            .keys()
            .filter_map(|id| mapped(app, ctx, id))
            .any(|v| v["name"] == name && v["imageState"] != "deregistered")
    {
        return Err(Error::new(
            "InvalidAMIName.Duplicate",
            "The AMI name is already in use",
        ));
    }
    Ok(name)
}

fn register(app: &App, db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let name = validate_name(app, db, ctx, input)?;
    for key in [
        "ImageLocation",
        "KernelId",
        "RamdiskId",
        "TpmSupport",
        "UefiData",
        "ImdsSupport",
    ] {
        if input[key].as_str().is_some_and(|v| !v.is_empty()) {
            return Err(Error::unsupported(&format!("RegisterImage {key}")));
        }
    }
    if !values(input, "BillingProduct").is_empty() {
        return Err(Error::unsupported("AMI billing products"));
    }
    let architecture = input["Architecture"].as_str().unwrap_or("i386");
    if !matches!(
        architecture,
        "i386" | "x86_64" | "arm64" | "x86_64_mac" | "arm64_mac"
    ) {
        return Err(invalid("Invalid image architecture"));
    }
    let virtualization = input["VirtualizationType"]
        .as_str()
        .unwrap_or("paravirtual");
    if !matches!(virtualization, "hvm" | "paravirtual") {
        return Err(invalid("Invalid image virtualization type"));
    }
    if input["BootMode"]
        .as_str()
        .is_some_and(|v| v != "legacy-bios")
    {
        return Err(Error::unsupported("UEFI image boot"));
    }
    let sriov = input["SriovNetSupport"].as_str().unwrap_or("");
    if !matches!(sriov, "" | "simple") {
        return Err(invalid("Invalid SriovNetSupport"));
    }
    let description = input["Description"].as_str().unwrap_or("");
    validate_description(description)?;
    let root = required(input, "RootDeviceName")?;
    if !volumes::is_root(root) {
        return Err(Error::unsupported("Image root device name"));
    }
    let mut seen = std::collections::BTreeSet::new();
    let mut devices = Vec::new();
    for mapping in indexed(input, "BlockDeviceMapping") {
        let device = required(&mapping, "DeviceName")?;
        let slot = if volumes::is_root(device) {
            "a"
        } else {
            volumes::device_slot(device)?
        };
        if !seen.insert(slot.to_owned()) {
            return Err(invalid("Duplicate image block device or alias"));
        }
        devices.push(block_device(db, ctx, &mapping)?);
    }
    if !devices
        .iter()
        .any(|v| v["deviceName"] == root && v["ebs"]["snapshotId"].is_string())
    {
        return Err(invalid(
            "The root device must reference a completed snapshot",
        ));
    }
    for spec in indexed(input, "TagSpecification") {
        if spec["ResourceType"] != "image" {
            return Err(invalid("RegisterImage tags must target image"));
        }
    }
    let id = new_id("ami");
    let mut image = json!({"imageId":id,"name":name,"description":description,"imageState":"available","imageOwnerId":ctx.account,"isPublic":false,"architecture":architecture,"virtualizationType":virtualization,"hypervisor":"xen","rootDeviceType":"ebs","rootDeviceName":root,"enaSupport":input["EnaSupport"].as_str().map(boolean).transpose()?.unwrap_or(false),"imageType":"machine","creationDate":chrono::Utc::now().to_rfc3339(),"blockDeviceMapping":devices,"tagSet":tags(input,"image")?});
    if !sriov.is_empty() {
        image["sriovNetSupport"] = json!(sriov);
    }
    if let Some(mode) = input["BootMode"].as_str() {
        image["bootMode"] = json!(mode);
    }
    save(db, ctx, "image", &id, &image)?;
    Ok(json!({"imageId":id}))
}

fn block_device(db: &Connection, ctx: &Context, mapping: &Value) -> Result<Value, Error> {
    let device = required(mapping, "DeviceName")?;
    if mapping.get("NoDevice").is_some() || mapping.get("VirtualName").is_some() {
        return Err(Error::unsupported(
            "Suppressed or ephemeral image block devices",
        ));
    }
    let mut options = json!({});
    for (key, value) in mapping.as_object().unwrap() {
        if let Some(field) = key.strip_prefix("Ebs.") {
            if !matches!(
                field,
                "SnapshotId"
                    | "VolumeSize"
                    | "VolumeType"
                    | "DeleteOnTermination"
                    | "Iops"
                    | "Throughput"
                    | "Encrypted"
            ) {
                return Err(Error::unsupported(&format!("Image EBS {field}")));
            }
            options[if field == "VolumeSize" { "Size" } else { field }] = value.clone();
        }
    }
    if options.get("SnapshotId").is_some() && options.get("Encrypted").is_some() {
        return Err(invalid("Do not specify Encrypted with an image snapshot"));
    }
    let settings = volumes::creation_settings(db, ctx, &options)?;
    let mut ebs = json!({"volumeSize":settings["size"],"volumeType":settings["volumeType"],"encrypted":settings["encrypted"],"deleteOnTermination":options["DeleteOnTermination"].as_str().map(boolean).transpose()?.unwrap_or(true)});
    if let Some(snapshot) = options["SnapshotId"].as_str() {
        ebs["snapshotId"] = json!(snapshot);
    }
    if settings["volumeType"] == "gp3" {
        ebs["iops"] = settings["iops"].clone();
        ebs["throughput"] = settings["throughput"].clone();
    }
    Ok(json!({"deviceName":device,"ebs":ebs}))
}

fn describe(app: &App, db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let ids = values(input, "ImageId");
    let mut images = if ids.is_empty() {
        let mut images = list(db, ctx, "image")?;
        images.extend(
            app.instances
                .images
                .keys()
                .filter_map(|id| mapped(app, ctx, id)),
        );
        images
    } else {
        ids.iter()
            .map(|id| get(app, db, ctx, id))
            .collect::<Result<Vec<_>, _>>()?
    };
    images.retain(|image| image["imageState"] != "deregistered");
    for key in ["Owner", "ExecutableBy"] {
        let owners = values(input, key);
        if !owners.is_empty() && !owners.iter().any(|v| v == "self" || v == &ctx.account) {
            images.clear();
        }
    }
    for filter in indexed(input, "Filter") {
        let name = required(&filter, "Name")?;
        let patterns = values(&filter, "Value")
            .iter()
            .map(|v| glob::Pattern::new(v).map_err(|_| invalid("Invalid image filter")))
            .collect::<Result<Vec<_>, _>>()?;
        let key = match name {
            "name" | "description" | "architecture" => name,
            "state" => "imageState",
            "virtualization-type" => "virtualizationType",
            "root-device-type" => "rootDeviceType",
            "root-device-name" => "rootDeviceName",
            "image-id" => "imageId",
            "source-image-id" => "sourceImageId",
            "source-image-region" => "sourceImageRegion",
            "source-instance-id" => "sourceInstanceId",
            "owner-id" => "imageOwnerId",
            "is-public" => "isPublic",
            "creation-date" => "creationDate",
            "image-type" => "imageType",
            "ena-support" => "enaSupport",
            "hypervisor" => name,
            "block-device-mapping.snapshot-id" | "tag-key" => name,
            value if value.starts_with("tag:") => value,
            _ => return Err(Error::unsupported(&format!("Image filter {name}"))),
        };
        images.retain(|image| {
            let candidates: Vec<String> = if let Some(tag) = key.strip_prefix("tag:") {
                image["tagSet"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter(|v| v["key"] == tag)
                    .map(|v| text(v, "value").into())
                    .collect()
            } else if key == "tag-key" {
                image["tagSet"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .map(|v| text(v, "key").into())
                    .collect()
            } else if key == "block-device-mapping.snapshot-id" {
                image["blockDeviceMapping"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .map(|v| text(&v["ebs"], "snapshotId").into())
                    .collect()
            } else if let Some(value) = image.get(key).filter(|v| !v.is_null()) {
                vec![
                    value
                        .as_str()
                        .map(str::to_owned)
                        .unwrap_or_else(|| value.to_string()),
                ]
            } else {
                Vec::new()
            };
            candidates
                .iter()
                .any(|v| patterns.iter().any(|p| p.matches(v)))
        });
    }
    let mut scope = input.clone();
    scope.as_object_mut().unwrap().remove("NextToken");
    scope.as_object_mut().unwrap().remove("MaxResults");
    let scope = format!("{}:{}:{}", ctx.account, ctx.region, scope);
    let after = if let Some(token) = input["NextToken"].as_str() {
        let raw = URL_SAFE_NO_PAD
            .decode(token)
            .map_err(|_| invalid("Invalid NextToken"))?;
        let cursor: Value =
            serde_json::from_slice(&raw).map_err(|_| invalid("Invalid NextToken"))?;
        if cursor["scope"] != scope {
            return Err(invalid("NextToken does not match this request"));
        }
        required(&cursor, "after")?.to_owned()
    } else {
        String::new()
    };
    let limit = input
        .get("MaxResults")
        .map(|v| {
            v.as_str()
                .and_then(|v| v.parse::<usize>().ok())
                .filter(|v| (5..=1000).contains(v))
                .ok_or_else(|| invalid("MaxResults must be between 5 and 1000"))
        })
        .transpose()?
        .unwrap_or(1000);
    images.retain(|v| text(v, "imageId") > after.as_str());
    images.sort_by(|a, b| text(a, "imageId").cmp(text(b, "imageId")));
    let more = images.len() > limit;
    images.truncate(limit);
    let mut result = json!({"imagesSet":images});
    if more {
        result["nextToken"] = json!(URL_SAFE_NO_PAD.encode(
            json!({"scope":scope,"after":result["imagesSet"][limit-1]["imageId"]}).to_string()
        ));
    }
    Ok(result)
}

pub(super) async fn launch(
    app: &App,
    ctx: &Context,
    mut input: Value,
) -> Result<(Value, Value), Error> {
    let requested = required(&input, "ImageId")?;
    if requested == "resolve:ssm:" {
        return Err(Error::new(
            "InvalidAMIID.Malformed",
            "An AMI parameter name is required",
        ));
    }
    let resolved = super::super::templates::resolve_image_discovered(app, ctx, requested)
        .await
        .map_err(|error| {
            if error.code == "SsmInvalidParameter" {
                missing("image", requested)
            } else {
                error
            }
        })?;
    input["ImageId"] = json!(resolved);
    let db = app.store.lock()?;
    let db = &*db;
    let image = get(app, db, ctx, required(&input, "ImageId")?)?;
    if db.query_row("SELECT EXISTS(SELECT 1 FROM ec2_resources WHERE account=?1 AND region=?2 AND kind='image' AND id=?3 AND json_extract(attributes,'$.runtime')='eks')",params![ctx.account,ctx.region,image["imageId"].as_str()],|r|r.get::<_,bool>(0))? {
        return Err(Error::unsupported("Managed EKS images cannot be launched as QEMU guests"));
    }
    if image["imageState"] != "available" {
        return Err(Error::new(
            "InvalidAMIID.Unavailable",
            "The image is not available",
        ));
    }
    if image["architecture"] != "x86_64" || image["virtualizationType"] != "hvm" {
        return Err(Error::unsupported(
            "The VM runtime requires an x86_64 HVM image",
        ));
    }
    if app
        .instances
        .images
        .contains_key(required(&image, "imageId")?)
    {
        return Ok((input, image));
    }
    let mut devices = image["blockDeviceMapping"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|device| {
            let mut mapping = json!({"DeviceName":device["deviceName"]});
            for (field, value) in device["ebs"].as_object().into_iter().flatten() {
                let field = format!("Ebs.{}{}", field[..1].to_ascii_uppercase(), &field[1..]);
                mapping[field] = json!(
                    value
                        .as_str()
                        .map(str::to_owned)
                        .unwrap_or_else(|| value.to_string())
                );
            }
            mapping
        })
        .collect::<Vec<_>>();
    let mut seen = std::collections::BTreeSet::new();
    for mapping in indexed(&input, "BlockDeviceMapping") {
        let device = required(&mapping, "DeviceName")?;
        let slot = if volumes::is_root(device) {
            "a"
        } else {
            volumes::device_slot(device)?
        };
        if !seen.insert(slot.to_owned()) {
            return Err(invalid("Duplicate launch block device or alias"));
        }
        let existing = devices.iter().position(|v| {
            text(v, "DeviceName") == device
                || (volumes::is_root(text(v, "DeviceName")) && volumes::is_root(device))
                || (!volumes::is_root(text(v, "DeviceName"))
                    && volumes::device_slot(text(v, "DeviceName")).ok() == Some(slot))
        });
        if mapping.get("NoDevice").is_some() {
            if mapping["NoDevice"] != "" {
                return Err(invalid("NoDevice must be an empty string"));
            }
            if slot == "a" {
                return Err(invalid("Cannot suppress the root device"));
            }
            if mapping.as_object().unwrap().len() != 2 {
                return Err(invalid("NoDevice cannot be combined with EBS settings"));
            }
            if let Some(index) = existing {
                devices.remove(index);
            }
        } else if let Some(index) = existing {
            if mapping.get("Ebs.VolumeType").is_some()
                && mapping["Ebs.VolumeType"] != devices[index]["Ebs.VolumeType"]
            {
                devices[index].as_object_mut().unwrap().remove("Ebs.Iops");
                devices[index]
                    .as_object_mut()
                    .unwrap()
                    .remove("Ebs.Throughput");
            }
            devices[index]
                .as_object_mut()
                .unwrap()
                .extend(mapping.as_object().unwrap().clone());
        } else {
            devices.push(mapping);
        }
    }
    input
        .as_object_mut()
        .unwrap()
        .retain(|key, _| !key.starts_with("BlockDeviceMapping."));
    for (index, mapping) in devices.iter().enumerate() {
        for (key, value) in mapping.as_object().unwrap() {
            input[format!("BlockDeviceMapping.{}.{key}", index + 1)] = value.clone();
        }
    }
    Ok((input, image))
}

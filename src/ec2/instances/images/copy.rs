use super::*;

pub(super) fn create(
    app: &App,
    db: &Connection,
    ctx: &Context,
    input: &Value,
) -> Result<Value, Error> {
    let token = input
        .get("ClientToken")
        .map(|value| {
            value
                .as_str()
                .filter(|v| v.len() <= 128 && v.is_ascii())
                .ok_or_else(|| invalid("ClientToken must contain at most 128 ASCII characters"))
        })
        .transpose()?;
    if let Some(token) = token {
        let old: Option<(String, String)> = db.query_row("SELECT id,attributes FROM ec2_resources WHERE account=?1 AND region=?2 AND kind='image' AND json_extract(attributes,'$.clientToken')=?3", params![ctx.account,ctx.region,token], |r| Ok((r.get(0)?,r.get(1)?))).optional()?;
        if let Some((id, raw)) = old {
            let attrs: Value = serde_json::from_str(&raw)?;
            if attrs["request"] != *input {
                return Err(Error::new(
                    "IdempotentParameterMismatch",
                    "ClientToken was used with different image parameters",
                ));
            }
            return Ok(json!({"imageId":id}));
        }
    }
    let name = validate_name(app, db, ctx, input)?;
    let description = input["Description"].as_str().unwrap_or("");
    validate_description(description)?;
    for key in [
        "KmsKeyId",
        "DestinationOutpostArn",
        "DestinationAvailabilityZone",
        "DestinationAvailabilityZoneId",
        "SnapshotCopyCompletionDurationMinutes",
    ] {
        if input.get(key).is_some() {
            return Err(Error::unsupported(&format!("CopyImage {key}")));
        }
    }
    if input["Encrypted"]
        .as_str()
        .map(boolean)
        .transpose()?
        .unwrap_or(false)
    {
        return Err(Error::unsupported("Encrypted AMI copies"));
    }
    let copy_tags = input["CopyImageTags"]
        .as_str()
        .map(boolean)
        .transpose()?
        .unwrap_or(false);
    for spec in indexed(input, "TagSpecification") {
        if !matches!(text(&spec, "ResourceType"), "image" | "snapshot") {
            return Err(invalid("CopyImage tags must target image or snapshot"));
        }
    }
    let requested_tags = tags(input, "image")?;
    let snapshot_tags = tags(input, "snapshot")?;
    let source_id = required(input, "SourceImageId")?;
    let source_ctx = Context {
        region: required(input, "SourceRegion")?.into(),
        ..ctx.clone()
    };
    if source_ctx.partition() != ctx.partition() {
        return Err(invalid("Image copies cannot cross AWS partitions"));
    }
    let source = get(app, db, &source_ctx, source_id)?;
    if source["imageState"] != "available" {
        return Err(Error::new(
            "InvalidAMIID.Unavailable",
            "The source image is not available",
        ));
    }
    let mut image_tags = BTreeMap::new();
    if copy_tags {
        for tag in source["tagSet"].as_array().into_iter().flatten() {
            let key = text(tag, "key");
            if !key.starts_with("aws:") {
                image_tags.insert(key.to_owned(), text(tag, "value").to_owned());
            }
        }
    }
    for tag in requested_tags.as_array().into_iter().flatten() {
        image_tags.insert(text(tag, "key").to_owned(), text(tag, "value").to_owned());
    }
    if image_tags.len() > 50 {
        return Err(invalid("An image can have at most 50 tags"));
    }
    let id = new_id("ami");
    let mut devices = source["blockDeviceMapping"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    let mut snapshots = Vec::new();
    for mapping in &mut devices {
        let ebs = &mapping["ebs"];
        let (attrs, size) = if let Some(sid) = ebs["snapshotId"].as_str() {
            let snapshot = snapshots::ready(db, &source_ctx, sid)?;
            (
                json!({"operation":"create","sourceSnapshot":sid,"sourceRegion":source_ctx.region}),
                snapshot["volumeSize"].clone(),
            )
        } else if mapping["deviceName"] == source["rootDeviceName"] {
            let path = app
                .instances
                .images
                .get(source_id)
                .ok_or_else(|| invalid("The source root device has no snapshot"))?;
            (
                json!({"operation":"create","sourceFile":path}),
                ebs["volumeSize"].clone(),
            )
        } else {
            continue;
        };
        let sid = snapshots::insert(
            db,
            ctx,
            size.as_u64()
                .ok_or_else(|| invalid("Missing source disk size"))?,
            "vol-ffffffff",
            &format!("Copied for AMI {id} from {source_id}"),
            snapshot_tags.clone(),
            attrs,
        )?;
        mapping["ebs"]["snapshotId"] = json!(sid);
        snapshots.push(sid);
    }
    let mut image = json!({"imageId":id,"imageState":"pending","name":name,"description":description,"imageOwnerId":ctx.account,"isPublic":false,"creationDate":chrono::Utc::now().to_rfc3339(),"sourceImageId":source_id,"sourceImageRegion":source_ctx.region,"blockDeviceMapping":devices,"tagSet":image_tags.into_iter().map(|(key,value)|json!({"key":key,"value":value})).collect::<Vec<_>>()});
    for field in [
        "architecture",
        "virtualizationType",
        "hypervisor",
        "rootDeviceType",
        "rootDeviceName",
        "enaSupport",
        "imageType",
        "bootMode",
        "sriovNetSupport",
    ] {
        if let Some(value) = source.get(field) {
            image[field] = value.clone();
        }
    }
    save(db, ctx, "image", &id, &image)?;
    capture::save_attributes(
        db,
        ctx,
        &id,
        &json!({"operation":"copy","stage":"copy","snapshots":snapshots,"clientToken":token,"request":input}),
    )?;
    Ok(json!({"imageId":id}))
}

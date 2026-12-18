use super::*;
use std::collections::BTreeSet;

const KIND: &str = "launch-template";

pub(super) fn handles(action: &str) -> bool {
    matches!(
        action,
        "CreateLaunchTemplate"
            | "CreateLaunchTemplateVersion"
            | "DescribeLaunchTemplates"
            | "DescribeLaunchTemplateVersions"
            | "ModifyLaunchTemplate"
            | "DeleteLaunchTemplate"
            | "DeleteLaunchTemplateVersions"
    )
}

fn attributes(db: &Connection, ctx: &Context, id: &str) -> Result<Value, Error> {
    let raw: String = db.query_row(
        "SELECT attributes FROM ec2_resources WHERE account=?1 AND region=?2 AND kind=?3 AND id=?4",
        params![ctx.account, ctx.region, KIND, id],
        |r| r.get(0),
    )?;
    Ok(serde_json::from_str(&raw)?)
}
fn persist(db: &Connection, ctx: &Context, template: &Value, attrs: &Value) -> Result<(), Error> {
    let id = required(template, "launchTemplateId")?;
    save(db, ctx, KIND, id, template)?;
    db.execute("UPDATE ec2_resources SET attributes=?5 WHERE account=?1 AND region=?2 AND kind=?3 AND id=?4",params![ctx.account,ctx.region,KIND,id,attrs.to_string()])?;
    Ok(())
}
fn select(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    match (
        input["LaunchTemplateId"].as_str(),
        input["LaunchTemplateName"].as_str(),
    ) {
        (Some(id), None) => load(db, ctx, KIND, id),
        (None, Some(name)) => list(db, ctx, KIND)?
            .into_iter()
            .find(|v| v["launchTemplateName"] == name)
            .ok_or_else(|| {
                Error::new(
                    "InvalidLaunchTemplateName.NotFoundException",
                    "Launch template does not exist",
                )
            }),
        _ => Err(Error::new(
            "InvalidParameterCombination",
            "Specify exactly one launch template ID or name",
        )),
    }
}
fn deletion_versions(input: &Value) -> Result<Vec<u64>, Error> {
    let versions = values(input, "LaunchTemplateVersion");
    if versions.is_empty() {
        return Err(Error::new(
            "MissingParameter",
            "LaunchTemplateVersion is required",
        ));
    }
    if versions.len() > 200 {
        return Err(invalid("Specify at most 200 version numbers"));
    }
    versions
        .into_iter()
        .map(|version| {
            version
                .parse::<u64>()
                .ok()
                .filter(|number| *number > 0)
                .ok_or_else(|| {
                    Error::new(
                        "InvalidLaunchTemplateVersion.Malformed",
                        "Specify positive numeric version numbers",
                    )
                })
        })
        .collect()
}

fn number(template: &Value, selector: &str) -> Result<u64, Error> {
    match selector {
        "$Default" => template["defaultVersionNumber"].as_u64(),
        "$Latest" => template["latestVersionNumber"].as_u64(),
        _ => selector.parse::<u64>().ok().filter(|n| *n > 0),
    }
    .ok_or_else(|| invalid("Invalid launch template version"))
}
fn version(attrs: &Value, n: u64) -> Result<&Value, Error> {
    attrs["versions"].get(n.to_string()).ok_or_else(|| {
        Error::new(
            "InvalidLaunchTemplateVersion.NotFound",
            "Launch template version does not exist",
        )
    })
}
fn prefixed(input: &Value, prefix: &str) -> Value {
    Value::Object(
        input
            .as_object()
            .into_iter()
            .flatten()
            .filter_map(|(k, v)| k.strip_prefix(prefix).map(|k| (k.to_owned(), v.clone())))
            .collect(),
    )
}
fn merge(mut base: Value, overrides: &Value) -> Value {
    let fields = overrides
        .as_object()
        .into_iter()
        .flatten()
        .map(|(k, _)| k.split('.').next().unwrap_or(k))
        .collect::<BTreeSet<_>>();
    let object = base.as_object_mut().expect("launch parameters");
    object.retain(|key, _| !fields.contains(key.split('.').next().unwrap_or(key)));
    object.extend(
        overrides
            .as_object()
            .into_iter()
            .flatten()
            .map(|(k, v)| (k.clone(), v.clone())),
    );
    base
}
fn validate_data(
    db: &Connection,
    ctx: &Context,
    data: &Value,
    resolved_alias: Option<(&str, &str)>,
) -> Result<(), Error> {
    if let Some(image) = data["ImageId"]
        .as_str()
        .filter(|image| image.starts_with("resolve:ssm:"))
    {
        if let Some((alias, id)) = resolved_alias.filter(|(alias, _)| *alias == image) {
            if !aws_mock::ec2_catalog::image_available(db, ctx, id)? {
                return Err(invalid_alias(alias.trim_start_matches("resolve:ssm:")));
            }
        } else {
            resolve_image(db, ctx, image)?;
        }
    }
    for (key, _) in data.as_object().expect("launch data") {
        if key
            .split('.')
            .any(|part| part.is_empty() || !part.bytes().all(|c| c.is_ascii_alphanumeric()))
        {
            return Err(invalid("Invalid launch template parameter name"));
        }
        let field = key.split('.').next().unwrap_or(key);
        if !matches!(
            field,
            "ImageId"
                | "InstanceType"
                | "CpuOptions"
                | "CreditSpecification"
                | "CapacityReservationSpecification"
                | "KeyName"
                | "UserData"
                | "IamInstanceProfile"
                | "PrivateDnsNameOptions"
                | "EbsOptimized"
                | "EnclaveOptions"
                | "MetadataOptions"
                | "Monitoring"
                | "MaintenanceOptions"
                | "Placement"
                | "DisableApiStop"
                | "DisableApiTermination"
                | "InstanceInitiatedShutdownBehavior"
                | "SecurityGroupId"
                | "SecurityGroup"
                | "BlockDeviceMapping"
                | "NetworkInterface"
                | "TagSpecification"
        ) {
            return Err(Error::unsupported(&format!(
                "Launch template parameter {field}"
            )));
        }
    }
    if data
        .as_object()
        .expect("launch data")
        .keys()
        .any(|key| key.starts_with("CpuOptions."))
    {
        aws_mock::ec2_catalog::types::options(
            &Value::Null,
            data,
            "CpuOptions.",
            data["InstanceType"]
                .as_str()
                .and_then(aws_mock::ec2_catalog::types::get),
        )?;
    }
    super::instances::credits::launch(data, data["InstanceType"].as_str())?;
    super::reservations::specification(data)?;
    super::instances::maintenance::launch(data)?;
    super::instances::hostnames::launch(&Value::Null, data)?;
    for interface in indexed(data, "NetworkInterface") {
        connection_tracking(&Value::Null, &interface)?;
        if let Some(enable) = interface["PrimaryIpv6"].as_str() {
            boolean(enable)?;
        }
        let mut primary = false;
        for address in indexed(&interface, "Ipv6Addresses") {
            if let Some(value) = address["IsPrimaryIpv6"].as_str() {
                if boolean(value)? {
                    required(&address, "Ipv6Address")?;
                    if primary {
                        return Err(invalid("Only one IPv6 address can be primary"));
                    }
                    primary = true;
                }
            }
        }
    }
    for key in data.as_object().expect("launch data").keys() {
        if key.starts_with("BlockDeviceMapping.") && key.ends_with(".VirtualName") {
            return Err(Error::unsupported(
                "Ephemeral launch-template block devices",
            ));
        }
    }
    if data
        .as_object()
        .expect("launch data")
        .keys()
        .any(|k| k.starts_with("MetadataOptions."))
    {
        super::metadata::options(&Value::Null, data, "MetadataOptions.")?;
    }
    if data
        .as_object()
        .expect("launch data")
        .keys()
        .any(|key| key.starts_with("Monitoring.") && key != "Monitoring.Enabled")
    {
        return Err(Error::unsupported("EC2 metric categories"));
    }
    for key in [
        "DisableApiStop",
        "DisableApiTermination",
        "Monitoring.Enabled",
        "EbsOptimized",
        "EnclaveOptions.Enabled",
    ] {
        if let Some(value) = data[key].as_str() {
            boolean(value)?;
        }
    }
    Ok(())
}
// EC2 Query requests are flat; the XML response uses nested structures and named sets.
pub(super) fn response_data(input: &Value, parent: &str) -> Value {
    let fields = input
        .as_object()
        .into_iter()
        .flatten()
        .map(|(k, _)| k.split('.').next().unwrap_or(k))
        .collect::<BTreeSet<_>>();
    let mut output = json!({});
    for field in fields {
        let name = match field {
            "BlockDeviceMapping" => "blockDeviceMappingSet".into(),
            "NetworkInterface" => "networkInterfaceSet".into(),
            "TagSpecification" => "tagSpecificationSet".into(),
            "Tag" => "tagSet".into(),
            "SecurityGroupId" if parent == "NetworkInterface" => "groupSet".into(),
            "SecurityGroupId" => "securityGroupIdSet".into(),
            "SecurityGroup" => "securityGroupSet".into(),
            "PrivateIpAddresses" => "privateIpAddressesSet".into(),
            "Ipv6Addresses" => "ipv6AddressesSet".into(),
            "Ipv4Prefix" if parent == "NetworkInterface" => "ipv4PrefixSet".into(),
            "Ipv6Prefix" if parent == "NetworkInterface" => "ipv6PrefixSet".into(),
            _ => format!("{}{}", field[..1].to_ascii_lowercase(), &field[1..]),
        };
        output[name] = if let Some(value) = input.get(field) {
            value.clone()
        } else {
            let nested = prefixed(input, &format!("{field}."));
            let first = nested
                .as_object()
                .expect("fields")
                .keys()
                .next()
                .map(String::as_str)
                .unwrap_or("");
            if first
                .split('.')
                .next()
                .unwrap_or("")
                .parse::<usize>()
                .is_ok()
            {
                if first.contains('.') {
                    json!(
                        indexed(input, field)
                            .iter()
                            .map(|v| response_data(v, field))
                            .collect::<Vec<_>>()
                    )
                } else {
                    let mut values = nested
                        .as_object()
                        .expect("items")
                        .iter()
                        .collect::<Vec<_>>();
                    values.sort_by_key(|(k, _)| k.parse::<usize>().unwrap_or(0));
                    json!(values.into_iter().map(|(_, v)| v).collect::<Vec<_>>())
                }
            } else {
                response_data(&nested, field)
            }
        };
    }
    output
}
fn describe_version(template: &Value, attrs: &Value, n: u64) -> Result<Value, Error> {
    let record = version(attrs, n)?;
    Ok(
        json!({"launchTemplateId":template["launchTemplateId"],"launchTemplateName":template["launchTemplateName"],"versionNumber":n,"versionDescription":record["description"],"createTime":record["created"],"createdBy":record["caller"],"defaultVersion":template["defaultVersionNumber"]==n,"launchTemplateData":response_data(&record["data"],"")}),
    )
}
fn page(mut rows: Vec<Value>, input: &Value, key: &str) -> Result<Value, Error> {
    let offset = input["NextToken"]
        .as_str()
        .map(str::parse::<usize>)
        .transpose()
        .map_err(|_| invalid("Invalid NextToken"))?
        .unwrap_or(0);
    let size = input["MaxResults"]
        .as_str()
        .map(str::parse::<usize>)
        .transpose()
        .map_err(|_| invalid("Invalid MaxResults"))?
        .unwrap_or(200);
    if !(1..=200).contains(&size) || offset > rows.len() {
        return Err(invalid("Invalid pagination"));
    }
    let end = (offset + size).min(rows.len());
    let next = (end < rows.len()).then(|| end.to_string());
    let mut result = json!({key:rows.drain(offset..end).collect::<Vec<_>>()});
    if let Some(next) = next {
        result["nextToken"] = json!(next);
    }
    Ok(result)
}
fn retry(attrs: &Value, action: &str, input: &Value) -> Result<Option<Value>, Error> {
    let Some(token) = input["ClientToken"].as_str() else {
        return Ok(None);
    };
    if token.is_empty() || token.len() > 128 || !token.is_ascii() {
        return Err(invalid("Invalid ClientToken"));
    }
    let key = format!("{action}:{token}");
    if let Some(record) = attrs["tokens"].get(key) {
        if record["request"] != *input {
            return Err(Error::new(
                "IdempotentParameterMismatch",
                "ClientToken was used with different parameters",
            ));
        }
        return Ok(Some(record["result"].clone()));
    }
    Ok(None)
}
fn remember(attrs: &mut Value, action: &str, input: &Value, result: &Value) {
    if let Some(token) = input["ClientToken"].as_str() {
        if !attrs["tokens"].is_object() {
            attrs["tokens"] = json!({});
        }
        attrs["tokens"][format!("{action}:{token}")] = json!({"request":input,"result":result});
    }
}
fn create_retry(db: &Connection, ctx: &Context, input: &Value) -> Result<Option<Value>, Error> {
    let name = required(input, "LaunchTemplateName")?;
    if !(3..=128).contains(&name.len())
        || !name
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"().-/_".contains(&c))
    {
        return Err(invalid("Invalid LaunchTemplateName"));
    }
    for existing in list(db, ctx, KIND)? {
        let attrs = attributes(db, ctx, text(&existing, "launchTemplateId"))?;
        if let Some(result) = retry(&attrs, "CreateLaunchTemplate", input)? {
            return Ok(Some(result));
        }
        if existing["launchTemplateName"] == name {
            return Err(Error::new(
                "InvalidLaunchTemplateName.AlreadyExistsException",
                "Launch template name already exists",
            ));
        }
    }
    retry(&json!({}), "CreateLaunchTemplate", input)?;
    Ok(None)
}

fn version_data(template: &Value, attrs: &Value, input: &Value) -> Result<Value, Error> {
    let base = if let Some(source) = input["SourceVersion"].as_str() {
        version(attrs, number(template, source)?)?["data"].clone()
    } else {
        json!({})
    };
    let data = merge(base, &prefixed(input, "LaunchTemplateData."));
    Ok(data)
}

pub(super) async fn handle(
    app: &App,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if input.get("Operator.Principal").is_some() {
        return Err(Error::unsupported("Managed launch templates"));
    }
    let resolve_alias = input["ResolveAlias"]
        .as_str()
        .map(boolean)
        .transpose()?
        .unwrap_or(false);
    if let Some(description) = input["VersionDescription"].as_str()
        && description.len() > 255
    {
        return Err(invalid("VersionDescription exceeds 255 bytes"));
    }
    // EC2's caller holds the mutation lock for writes, but no database lock is
    // held across a remote SSM request. DescribeImages remains available to SSM.
    let mut resolved = None;
    if !cfg!(feature = "ssm") && app.services.is_some() {
        if matches!(
            action,
            "CreateLaunchTemplate" | "CreateLaunchTemplateVersion"
        ) {
            let data = {
                let db = app.store.lock()?;
                if action == "CreateLaunchTemplate" {
                    if let Some(result) = create_retry(&db, ctx, input)? {
                        return Ok(result);
                    }
                    prefixed(input, "LaunchTemplateData.")
                } else {
                    let template = select(&db, ctx, input)?;
                    let attrs = attributes(&db, ctx, text(&template, "launchTemplateId"))?;
                    if let Some(result) = retry(&attrs, action, input)? {
                        return Ok(result);
                    }
                    version_data(&template, &attrs, input)?
                }
            };
            if let Some(alias) = data["ImageId"]
                .as_str()
                .filter(|image| image.starts_with("resolve:ssm:"))
            {
                resolved = Some((
                    alias.to_owned(),
                    resolve_image_discovered(app, ctx, alias).await?,
                ));
            }
        } else if action == "DescribeLaunchTemplateVersions" && resolve_alias {
            let mut result = {
                let db = app.store.lock()?;
                control(&db, ctx, action, input, false, None)?
            };
            for version in result["launchTemplateVersionSet"]
                .as_array_mut()
                .expect("versions")
            {
                if let Some(image) = version["launchTemplateData"]["imageId"].as_str() {
                    match resolve_image_discovered(app, ctx, image).await {
                        Ok(image) => version["launchTemplateData"]["imageId"] = json!(image),
                        Err(error) if error.code == "SsmInvalidParameter" => {}
                        Err(error) => return Err(error),
                    }
                }
            }
            return Ok(result);
        }
    }
    let mut db = app.store.lock()?;
    let tx = db.transaction()?;
    let result = control(
        &tx,
        ctx,
        action,
        input,
        resolve_alias,
        resolved
            .as_ref()
            .map(|(alias, id)| (alias.as_str(), id.as_str())),
    )?;
    tx.commit()?;
    Ok(result)
}

fn control(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
    resolve_alias: bool,
    resolved_alias: Option<(&str, &str)>,
) -> Result<Value, Error> {
    if action == "DescribeLaunchTemplates" {
        let mut rows = selected(db, ctx, KIND, "LaunchTemplateId", input)?;
        let names = values(input, "LaunchTemplateName");
        for name in &names {
            select(db, ctx, &json!({"LaunchTemplateName":name}))?;
        }
        if !names.is_empty() {
            rows.retain(|v| names.iter().any(|n| v["launchTemplateName"] == *n));
        }
        return page(rows, input, "launchTemplates");
    }
    if action == "CreateLaunchTemplate" {
        if let Some(result) = create_retry(db, ctx, input)? {
            return Ok(result);
        }
        let name = required(input, "LaunchTemplateName")?;
        let data = prefixed(input, "LaunchTemplateData.");
        validate_data(db, ctx, &data, resolved_alias)?;
        let now = chrono::Utc::now().to_rfc3339();
        let caller = ctx
            .identity
            .as_ref()
            .and_then(|v| v["Arn"].as_str())
            .map(str::to_owned)
            .unwrap_or_else(|| format!("arn:{}:iam::{}:root", ctx.partition(), ctx.account));
        let template = json!({"launchTemplateId":new_id("lt"),"launchTemplateName":name,"createTime":now,"createdBy":caller,"defaultVersionNumber":1,"latestVersionNumber":1,"tagSet":tags(input,KIND)?});
        let mut attrs = json!({"lastVersion":1,"versions":{"1":{"data":data,"description":input["VersionDescription"],"created":now,"caller":caller}}});
        let result = json!({"launchTemplate":template});
        remember(&mut attrs, action, input, &result);
        persist(db, ctx, &template, &attrs)?;
        return Ok(result);
    }
    let mut template = match select(db, ctx, input) {
        Ok(template) => template,
        Err(error) if action == "DeleteLaunchTemplateVersions" => {
            let code = match error.code.as_str() {
                "InvalidLaunchTemplateId.NotFound" => "launchTemplateIdDoesNotExist",
                "InvalidLaunchTemplateName.NotFoundException" => "launchTemplateNameDoesNotExist",
                _ => return Err(error),
            };
            let errors: Vec<Value> = deletion_versions(input)?.into_iter().map(|version| {
                json!({"launchTemplateId":input["LaunchTemplateId"],"launchTemplateName":input["LaunchTemplateName"],"versionNumber":version,"responseError":{"code":code,"message":error.message}})
            }).collect();
            return Ok(
                json!({"successfullyDeletedLaunchTemplateVersionSet":[],"unsuccessfullyDeletedLaunchTemplateVersionSet":errors}),
            );
        }
        Err(error) => return Err(error),
    };
    let id = required(&template, "launchTemplateId")?.to_owned();
    let mut attrs = attributes(db, ctx, &id)?;
    if let Some(result) = retry(&attrs, action, input)? {
        return Ok(result);
    }
    let result = match action {
        "CreateLaunchTemplateVersion" => {
            let data = version_data(&template, &attrs, input)?;
            validate_data(db, ctx, &data, resolved_alias)?;
            let n = attrs["lastVersion"].as_u64().unwrap_or(0) + 1;
            if attrs["versions"].as_object().expect("versions").len() >= 10000 {
                return Err(Error::new(
                    "LaunchTemplateVersionLimitExceeded",
                    "Launch template version limit exceeded",
                ));
            }
            attrs["lastVersion"] = json!(n);
            template["latestVersionNumber"] = json!(n);
            attrs["versions"][n.to_string()] = json!({"data":data,"description":input["VersionDescription"],"created":chrono::Utc::now().to_rfc3339(),"caller":ctx.identity.as_ref().and_then(|v|v["Arn"].as_str()).unwrap_or(text(&template,"createdBy"))});
            json!({"launchTemplateVersion":describe_version(&template,&attrs,n)?})
        }
        "ModifyLaunchTemplate" => {
            if let Some(selector) = input["SetDefaultVersion"].as_str() {
                let n = number(&template, selector)?;
                version(&attrs, n)?;
                template["defaultVersionNumber"] = json!(n);
            }
            json!({"launchTemplate":template})
        }
        "DescribeLaunchTemplateVersions" => {
            if !indexed(input, "Filter").is_empty() {
                return Err(Error::unsupported("Launch template version filters"));
            }
            let selectors = values(input, "LaunchTemplateVersion");
            let mut numbers = if selectors.is_empty() {
                attrs["versions"]
                    .as_object()
                    .expect("versions")
                    .keys()
                    .map(|k| k.parse::<u64>().expect("version"))
                    .collect::<Vec<_>>()
            } else {
                selectors
                    .iter()
                    .map(|s| number(&template, s))
                    .collect::<Result<Vec<_>, _>>()?
            };
            numbers.sort_unstable();
            numbers.dedup();
            for (field, minimum) in [("MinVersion", true), ("MaxVersion", false)] {
                if let Some(value) = input[field].as_str() {
                    let limit = number(&template, value)?;
                    numbers.retain(|v| if minimum { *v >= limit } else { *v <= limit });
                }
            }
            let mut result = page(
                numbers
                    .into_iter()
                    .map(|n| describe_version(&template, &attrs, n))
                    .collect::<Result<Vec<_>, _>>()?,
                input,
                "launchTemplateVersionSet",
            )?;
            if resolve_alias {
                for version in result["launchTemplateVersionSet"]
                    .as_array_mut()
                    .expect("versions")
                {
                    if let Some(image) = version["launchTemplateData"]["imageId"].as_str() {
                        match resolve_image(db, ctx, image) {
                            Ok(image) => version["launchTemplateData"]["imageId"] = json!(image),
                            // A removed parameter does not hide the saved template or other versions.
                            Err(error) if error.code == "SsmInvalidParameter" => {}
                            Err(error) => return Err(error),
                        }
                    }
                }
            }
            return Ok(result);
        }
        "DeleteLaunchTemplateVersions" => {
            let mut success = vec![];
            let mut errors = vec![];
            for n in deletion_versions(input)? {
                let mut item = json!({"launchTemplateId":id,"launchTemplateName":template["launchTemplateName"],"versionNumber":n});
                let error = if template["defaultVersionNumber"] == n {
                    Some(("unexpectedError", "Cannot delete the default version"))
                } else if attrs["versions"]
                    .as_object_mut()
                    .expect("versions")
                    .remove(&n.to_string())
                    .is_none()
                {
                    Some((
                        "launchTemplateVersionDoesNotExist",
                        "Version does not exist",
                    ))
                } else {
                    None
                };
                if let Some((code, message)) = error {
                    item["responseError"] = json!({"code":code,"message":message});
                    errors.push(item);
                } else {
                    success.push(item);
                }
            }
            template["latestVersionNumber"] = json!(
                attrs["versions"]
                    .as_object()
                    .expect("versions")
                    .keys()
                    .filter_map(|k| k.parse::<u64>().ok())
                    .max()
                    .expect("default version")
            );
            json!({"successfullyDeletedLaunchTemplateVersionSet":success,"unsuccessfullyDeletedLaunchTemplateVersionSet":errors})
        }
        "DeleteLaunchTemplate" => {
            remove(db, ctx, KIND, &id)?;
            return Ok(json!({"launchTemplate":template}));
        }
        _ => return Err(Error::unsupported(action)),
    };
    remember(&mut attrs, action, input, &result);
    persist(db, ctx, &template, &attrs)?;
    Ok(result)
}

pub(crate) fn resolve(
    db: &Connection,
    ctx: &Context,
    input: &Value,
) -> Result<(Value, Option<Value>), Error> {
    let specification = prefixed(input, "LaunchTemplate.");
    if specification.as_object().expect("specification").is_empty() {
        return Ok((input.clone(), None));
    }
    let template = select(db, ctx, &specification)?;
    let attrs = attributes(db, ctx, text(&template, "launchTemplateId"))?;
    let n = number(
        &template,
        specification["Version"].as_str().unwrap_or("$Default"),
    )?;
    let mut overrides = input.clone();
    overrides
        .as_object_mut()
        .expect("request")
        .retain(|k, _| !k.starts_with("LaunchTemplate."));
    let base = &version(&attrs, n)?["data"];
    let mut data = merge(base.clone(), &overrides);
    // RunInstances adds tags by resource type and overrides only matching keys.
    let mut resource_tags = BTreeMap::<String, BTreeMap<String, String>>::new();
    for spec in indexed(base, "TagSpecification")
        .into_iter()
        .chain(indexed(&overrides, "TagSpecification"))
    {
        let tags = resource_tags
            .entry(required(&spec, "ResourceType")?.to_owned())
            .or_default();
        for tag in indexed(&spec, "Tag") {
            tags.insert(
                required(&tag, "Key")?.to_owned(),
                text(&tag, "Value").to_owned(),
            );
        }
    }
    data.as_object_mut()
        .expect("parameters")
        .retain(|k, _| !k.starts_with("TagSpecification."));
    for (i, (resource, tags)) in resource_tags.into_iter().enumerate() {
        let prefix = format!("TagSpecification.{}", i + 1);
        data[format!("{prefix}.ResourceType")] = json!(resource);
        for (j, (key, value)) in tags.into_iter().enumerate() {
            data[format!("{prefix}.Tag.{}.Key", j + 1)] = json!(key);
            data[format!("{prefix}.Tag.{}.Value", j + 1)] = json!(value);
        }
    }
    Ok((
        data,
        Some(
            json!({"launchTemplateId":template["launchTemplateId"],"launchTemplateName":template["launchTemplateName"],"version":n.to_string()}),
        ),
    ))
}

fn invalid_alias(name: &str) -> Error {
    Error::new(
        "SsmInvalidParameter",
        format!("The following aliases are invalid: {name}"),
    )
}

fn alias_error(name: &str, error: Error) -> Error {
    if matches!(
        error.code.as_str(),
        "ParameterNotFound" | "ParameterVersionNotFound" | "ValidationException"
    ) {
        invalid_alias(name)
    } else {
        error
    }
}

fn parameter_image(
    db: &Connection,
    ctx: &Context,
    name: &str,
    parameter: &Value,
) -> Result<String, Error> {
    let public = parameter["ARN"]
        .as_str()
        .is_some_and(|arn| arn.contains("::parameter/aws/service/"));
    if parameter["Type"] != "String" || (!public && parameter["DataType"] != "aws:ec2:image") {
        return Err(invalid_alias(name));
    }
    let id = parameter["Value"]
        .as_str()
        .ok_or_else(|| invalid_alias(name))?;
    if !aws_mock::ec2_catalog::image_available(db, ctx, id)? {
        return Err(invalid_alias(name));
    }
    Ok(id.into())
}

/// Resolve an AMI parameter without modifying the saved template or caller request.
pub(super) fn resolve_image(db: &Connection, ctx: &Context, image: &str) -> Result<String, Error> {
    let Some(name) = image.strip_prefix("resolve:ssm:") else {
        return Ok(image.into());
    };
    if name.starts_with("/aws/reference/secretsmanager/") {
        return Err(invalid_alias(name));
    }
    #[cfg(feature = "ssm")]
    {
        let parameter = aws_mock::ssm::get_parameter(db, ctx, name, false)
            .map_err(|error| alias_error(name, error))?;
        parameter_image(db, ctx, name, &parameter)
    }
    #[cfg(not(feature = "ssm"))]
    {
        let _ = (db, ctx);
        Err(Error::unsupported(
            "EC2 AMI parameter resolution requires the SSM module",
        ))
    }
}

pub(super) async fn resolve_image_discovered(
    app: &App,
    ctx: &Context,
    image: &str,
) -> Result<String, Error> {
    if cfg!(feature = "ssm") || app.services.is_none() {
        let db = app.store.lock()?;
        return resolve_image(&db, ctx, image);
    }
    let Some(name) = image.strip_prefix("resolve:ssm:") else {
        return Ok(image.into());
    };
    if name.starts_with("/aws/reference/secretsmanager/") {
        return Err(invalid_alias(name));
    }
    let result = app
        .services
        .as_ref()
        .expect("discovery checked")
        .json(
            ctx,
            "ssm",
            "AmazonSSM.GetParameter",
            &json!({"Name":name,"WithDecryption":false}),
        )
        .await
        .map_err(|error| alias_error(name, error))?;
    let db = app.store.lock()?;
    parameter_image(&db, ctx, name, &result["Parameter"])
}

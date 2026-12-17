//! MySQL option groups; native MEMCACHED is the supported local engine option.
use super::*;

pub(super) fn default_group(ctx: &Context, version: &str) -> Value {
    let name = format!("default:mysql-{}", version.replace('.', "-"));
    json!({"OptionGroupName":name,"OptionGroupDescription":format!("Default option group for mysql {version}"),"EngineName":"mysql","MajorEngineVersion":version,"Options":[],"AllowsVpcAndNonVpcInstanceMemberships":true,"OptionGroupArn":arn(ctx,"og",&name),"Tags":{}})
}
fn engine(input: &Value) -> Result<&str, Error> {
    if required(input, "EngineName")? != "mysql" {
        return Err(Error::unsupported(
            "Option groups for engines other than MySQL",
        ));
    }
    let version = required(input, "MajorEngineVersion")?;
    if !matches!(version, "8.0" | "8.4") {
        return Err(Error::unsupported(
            "MySQL option group major engine version",
        ));
    }
    Ok(version)
}
fn mutable_group(name: &str) -> Result<(), Error> {
    if name.starts_with("default:") {
        return Err(invalid(
            "Default option groups cannot be modified or deleted",
        ));
    }
    Ok(())
}
fn settings() -> Vec<Value> {
    [("BINDING_PROTOCOL","auto","auto,ascii,binary"),("DAEMON_MEMCACHED_R_BATCH_SIZE","1","1-4294967295"),("DAEMON_MEMCACHED_W_BATCH_SIZE","1","1-4294967295")].into_iter().map(|(name,value,allowed)|json!({"SettingName":name,"SettingDescription":name,"DefaultValue":value,"ApplyType":"STATIC","AllowedValues":allowed,"IsModifiable":true,"IsRequired":false})).collect()
}
pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    no_filters(input)?;
    if action == "DescribeOptionGroupOptions" {
        let mut catalog_input = input.clone();
        if catalog_input.get("MajorEngineVersion").is_none() {
            catalog_input["MajorEngineVersion"] = json!("8.0");
        }
        let version = engine(&catalog_input)?;
        let values = if version == "8.0" {
            vec![
                json!({"Name":"MEMCACHED","Description":"Native MySQL InnoDB memcached interface","EngineName":"mysql","MajorEngineVersion":"8.0","PortRequired":true,"DefaultPort":11211,"Persistent":false,"Permanent":false,"VpcOnly":false,"RequiresAutoMinorEngineVersionUpgrade":false,"OptionGroupOptionSettings":settings()}),
            ]
        } else {
            vec![]
        };
        return page(ctx, action, input, "OptionGroupOptions", values);
    }
    if action == "DescribeOptionGroups" {
        if input.get("OptionGroupName").is_some()
            && (input.get("EngineName").is_some() || input.get("MajorEngineVersion").is_some())
        {
            return Err(invalid(
                "OptionGroupName cannot be combined with engine filters",
            ));
        }
        if input.get("MajorEngineVersion").is_some() && input.get("EngineName").is_none() {
            return Err(invalid("MajorEngineVersion requires EngineName"));
        }
        let mut values = if let Some(name) = text(input, "OptionGroupName") {
            vec![load(db, ctx, "og", &name.to_lowercase())?]
        } else {
            let mut values = list(db, ctx, "og")?;
            values.extend([default_group(ctx, "8.0"), default_group(ctx, "8.4")]);
            values
        };
        values.retain(|g| {
            text(input, "EngineName").is_none_or(|s| g["EngineName"] == s)
                && text(input, "MajorEngineVersion").is_none_or(|s| g["MajorEngineVersion"] == s)
        });
        values.sort_by_key(|g| g["OptionGroupName"].as_str().unwrap_or_default().to_owned());
        return page(
            ctx,
            action,
            input,
            "OptionGroupsList",
            values.into_iter().map(public).collect(),
        );
    }
    if matches!(action, "CreateOptionGroup" | "CopyOptionGroup") {
        let key = if action == "CreateOptionGroup" {
            "OptionGroupName"
        } else {
            "TargetOptionGroupIdentifier"
        };
        let name = name(input, key)?;
        absent(db, ctx, "og", &name)?;
        let mut group = if action == "CreateOptionGroup" {
            default_group(ctx, engine(input)?)
        } else {
            load(
                db,
                ctx,
                "og",
                &required(input, "SourceOptionGroupIdentifier")?.to_lowercase(),
            )?
        };
        group["OptionGroupName"] = json!(name);
        group["OptionGroupArn"] = json!(arn(ctx, "og", &name));
        group["OptionGroupDescription"] = json!(description(
            input,
            if action == "CreateOptionGroup" {
                "OptionGroupDescription"
            } else {
                "TargetOptionGroupDescription"
            }
        )?);
        group["Tags"] = json!(tags(input)?);
        save(db, ctx, "og", &name, &group)?;
        return Ok(json!({"OptionGroup":public(group)}));
    }
    let name = required(input, "OptionGroupName")?.to_lowercase();
    let mut group = load(db, ctx, "og", &name)?;
    mutable_group(&name)?;
    let instances = list(db, ctx, "db")?
        .into_iter()
        .filter(|doc| {
            doc["OptionGroupMemberships"]
                .as_array()
                .is_some_and(|groups| groups.iter().any(|g| g["OptionGroupName"] == name))
        })
        .collect::<Vec<_>>();
    if action == "DeleteOptionGroup" {
        if !instances.is_empty()
            || list(db, ctx, "snapshot")?
                .iter()
                .any(|snapshot| snapshot["OptionGroupName"] == name)
        {
            return Err(Error::new(
                "InvalidOptionGroupStateFault",
                "A DB instance or snapshot uses this option group",
            ));
        }
        db.execute(
            "DELETE FROM rds_resources WHERE account=?1 AND region=?2 AND kind='og' AND name=?3",
            params![ctx.account, ctx.region, name],
        )?;
        return Ok(json!({}));
    }
    if action != "ModifyOptionGroup" {
        return Err(Error::unsupported(action));
    }
    let mut options = group["Options"].as_array().cloned().unwrap_or_default();
    for value in members(input, "OptionsToRemove")?.into_values() {
        let remove = required(&value, "Value")?;
        if !options.iter().any(|v| v["OptionName"] == remove) {
            return Err(invalid("Option is not present in the option group"));
        }
        options.retain(|v| v["OptionName"] != remove);
    }
    for included in members(input, "OptionsToInclude")?.into_values() {
        let option = required(&included, "OptionName")?;
        if option != "MEMCACHED" || group["MajorEngineVersion"] != "8.0" {
            return Err(Error::unsupported(
                "Only native MEMCACHED on MySQL 8.0 is supported; audit and other engine options are unavailable",
            ));
        }
        for key in included.as_object().unwrap().keys() {
            if !matches!(key.as_str(), "OptionName" | "Port") && !key.starts_with("OptionSettings.")
            {
                return Err(Error::unsupported(&format!("MEMCACHED {key}")));
            }
        }
        let previous = options
            .iter()
            .find(|v| v["OptionName"] == option)
            .cloned()
            .unwrap_or_else(|| json!({}));
        let previous_port = previous["Port"].as_u64().unwrap_or(11211).to_string();
        let port = text(&included, "Port")
            .unwrap_or(&previous_port)
            .parse::<u16>()
            .ok()
            .filter(|v| *v >= 1024)
            .ok_or_else(|| invalid("MEMCACHED Port must be 1024-65535"))?;
        let mut values=settings().into_iter().map(|setting|{
            let name=setting["SettingName"].as_str().unwrap().to_owned();
            (name,json!({"Name":setting["SettingName"],"Value":setting["DefaultValue"],"DefaultValue":setting["DefaultValue"],"ApplyType":"STATIC","AllowedValues":setting["AllowedValues"],"IsModifiable":true,"IsCollection":false}))
        }).collect::<BTreeMap<_,_>>();
        for old in previous["OptionSettings"].as_array().into_iter().flatten() {
            if let Some(entry) = old["Name"].as_str().and_then(|name| values.get_mut(name)) {
                entry["Value"] = old["Value"].clone();
            }
        }
        for setting in members(&included, "OptionSettings")?.into_values() {
            let name = required(&setting, "Name")?;
            let value = required(&setting, "Value")?;
            let entry = values
                .get_mut(name)
                .ok_or_else(|| Error::unsupported(&format!("MEMCACHED setting {name}")))?;
            let valid = if name == "BINDING_PROTOCOL" {
                matches!(value, "auto" | "ascii" | "binary")
            } else {
                value.parse::<u32>().is_ok_and(|n| n > 0)
            };
            if !valid {
                return Err(invalid(format!("Invalid MEMCACHED setting {name}")));
            }
            entry["Value"] = json!(value);
        }
        options.retain(|v| v["OptionName"] != option);
        options.push(json!({"OptionName":option,"OptionDescription":"Native MySQL InnoDB memcached interface","Port":port,"Persistent":false,"Permanent":false,"OptionSettings":values.into_values().collect::<Vec<_>>(),"DBSecurityGroupMemberships":[],"VpcSecurityGroupMemberships":[]}));
    }
    group["Options"] = json!(options);
    let immediately = match text(input, "ApplyImmediately") {
        None | Some("false") => false,
        Some("true") => true,
        _ => return Err(invalid("ApplyImmediately must be a boolean")),
    };
    let current = load(db, ctx, "og", &name)?;
    if current["Options"] == group["Options"] {
        return Ok(json!({"OptionGroup":public(group)}));
    }
    for mut doc in instances {
        if doc["OptionGroupMemberships"][0]["OptionGroupName"] != name {
            continue;
        }
        validate_instance(&doc, &group)?;
        doc["Local"]["Options"] = group["Options"].clone();
        doc["Local"]["OptionApplyImmediately"] = json!(immediately);
        doc["OptionGroupMemberships"][0]["Status"] = json!("pending-apply");
        save(db, ctx, "db", required(&doc, "DBInstanceIdentifier")?, &doc)?;
    }
    save(db, ctx, "og", &name, &group)?;
    Ok(json!({"OptionGroup":public(group)}))
}
fn validate_instance(doc: &Value, group: &Value) -> Result<(), Error> {
    let version = required(doc, "EngineVersion")?
        .split('.')
        .take(2)
        .collect::<Vec<_>>()
        .join(".");
    if doc["Engine"] != "mysql" || group["MajorEngineVersion"] != version {
        return Err(invalid(
            "Option group must match the MySQL instance major engine version",
        ));
    }
    if group["Options"].as_array().is_some_and(|v| !v.is_empty()) {
        if doc["MultiAZ"] == true
            || doc.get("ReadReplicaSourceDBInstanceIdentifier").is_some()
            || doc["ReadReplicaDBInstanceIdentifiers"]
                .as_array()
                .is_some_and(|v| !v.is_empty())
        {
            return Err(Error::unsupported(
                "MEMCACHED on Multi-AZ instances or read replica topologies",
            ));
        }
        if !doc["Endpoint"]["Address"]
            .as_str()
            .and_then(|v| v.parse::<std::net::IpAddr>().ok())
            .is_some_and(|v| v.is_loopback())
        {
            return Err(Error::unsupported(
                "Native MEMCACHED requires an emulator-owned loopback endpoint",
            ));
        }
    }
    Ok(())
}
pub(super) fn associate(
    db: &Connection,
    ctx: &Context,
    doc: &mut Value,
    name: Option<&str>,
) -> Result<(), Error> {
    if doc["Engine"] != "mysql" {
        if name.is_some() {
            return Err(Error::unsupported(
                "Option groups are only supported for native MySQL",
            ));
        }
        return Ok(());
    }
    let version = required(doc, "EngineVersion")?
        .split('.')
        .take(2)
        .collect::<Vec<_>>()
        .join(".");
    let name = name
        .map(str::to_lowercase)
        .unwrap_or_else(|| format!("default:mysql-{}", version.replace('.', "-")));
    let group = load(db, ctx, "og", &name)?;
    validate_instance(doc, &group)?;
    let mut memberships = vec![json!({"OptionGroupName":name,"Status":"pending-apply"})];
    for old in doc["OptionGroupMemberships"]
        .as_array()
        .into_iter()
        .flatten()
    {
        if old["OptionGroupName"] != name
            && matches!(old["Status"].as_str(), Some("in-sync" | "pending-removal"))
        {
            memberships
                .push(json!({"OptionGroupName":old["OptionGroupName"],"Status":"pending-removal"}));
        }
    }
    doc["OptionGroupMemberships"] = json!(memberships);
    doc["Local"]["Options"] = group["Options"].clone();
    Ok(())
}
pub(super) fn applied(doc: &mut Value) {
    if let Some(groups) = doc["OptionGroupMemberships"].as_array_mut() {
        groups.retain(|group| group["Status"] != "pending-removal");
        for group in groups {
            group["Status"] = json!("in-sync");
        }
    }
    doc["Local"]
        .as_object_mut()
        .unwrap()
        .remove("OptionApplyImmediately");
}

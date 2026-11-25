use super::*;

pub(super) fn entity_action(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if action == "ListEntitiesForPolicy" {
        let arn = required(input, "PolicyArn")?;
        policy(db, ctx, arn)?;
        let mut result = json!({"IsTruncated":false});
        for kind in ["Role", "User", "Group"] {
            let values=all(db,ctx,kind)?.iter().filter(|entity|{
                string(input,"EntityFilter").is_none_or(|filter|filter==kind) && if string(input,"PolicyUsageFilter")==Some("PermissionsBoundary") {entity["PermissionsBoundary"]["PermissionsBoundaryArn"]==arn} else {contains(&entity["AttachedPolicies"],arn)}
            }).map(|entity|json!({format!("{kind}Name"):entity[format!("{kind}Name")],format!("{kind}Id"):entity[format!("{kind}Id")]})).collect::<Vec<_>>();
            result[format!("Policy{kind}s")] = json!(values);
        }
        return Ok(result);
    }
    let kind = ["InstanceProfile", "Role", "User", "Group", "Policy"]
        .into_iter()
        .find(|kind| action.contains(kind))
        .ok_or_else(|| Error::unsupported(action))?;
    let name = if kind == "Policy" {
        required(input, "PolicyArn")?.to_owned()
    } else {
        entity_name(ctx, input, kind)?
    };
    let mut entity = if kind == "Policy" {
        policy(db, ctx, &name)?
    } else {
        load(db, ctx, kind, &name)?
    };
    let result = if action == format!("Tag{kind}")
        || action == format!("Untag{kind}")
        || action == format!("List{kind}Tags")
    {
        if kind == "Group" {
            return Err(Error::unsupported(action));
        }
        if action == format!("List{kind}Tags") {
            return page(
                "Tags",
                entity["Tags"].as_array().cloned().unwrap_or_default(),
                input,
            );
        }
        if kind == "Policy" {
            mutable_policy(ctx, &entity)?;
        }
        let mut current: BTreeMap<String, String> = entity["Tags"]
            .as_array()
            .expect("tags")
            .iter()
            .map(|tag| {
                (
                    tag["Key"].as_str().expect("key").into(),
                    tag["Value"].as_str().expect("value").into(),
                )
            })
            .collect();
        if action == format!("Tag{kind}") {
            for tag in tags(input)?.as_array().expect("tags") {
                current.insert(
                    required(tag, "Key")?.into(),
                    string(tag, "Value").unwrap_or("").into(),
                );
            }
        } else {
            for key in members(input, "TagKeys.member.")? {
                current.remove(
                    key.as_str()
                        .ok_or_else(|| invalid("Tag keys must be strings"))?,
                );
            }
        }
        if current.len() > 50 {
            return Err(invalid("At most 50 tags are allowed"));
        }
        entity["Tags"] = json!(
            current
                .into_iter()
                .map(|(key, value)| json!({"Key":key,"Value":value}))
                .collect::<Vec<_>>()
        );
        json!({})
    } else if matches!(kind, "Role" | "User" | "Group")
        && (action == format!("Attach{kind}Policy") || action == format!("Detach{kind}Policy"))
    {
        let arn = required(input, "PolicyArn")?;
        let target = policy(db, ctx, arn)?;
        if arn.starts_with(&format!("arn:{}:iam::aws:", ctx.partition()))
            && string(&target, "Path").is_some_and(|path| path.starts_with("/aws-service-role/"))
            && action.starts_with("Attach")
        {
            return Err(iam_error(
                "PolicyNotAttachable",
                "This policy is reserved for service-linked roles",
                StatusCode::BAD_REQUEST,
            ));
        }
        let policies = entity["AttachedPolicies"]
            .as_array_mut()
            .expect("attached policies");
        policies.retain(|policy| policy != arn);
        if action.starts_with("Attach") {
            policies.push(json!(arn));
        }
        json!({})
    } else if matches!(kind, "Role" | "User" | "Group")
        && action == format!("ListAttached{kind}Policies")
    {
        let mut values = Vec::new();
        for arn in entity["AttachedPolicies"].as_array().expect("policies") {
            let policy = policy(db, ctx, arn.as_str().expect("policy ARN"))?;
            if string(&policy, "Path")
                .unwrap_or("/")
                .starts_with(string(input, "PathPrefix").unwrap_or("/"))
            {
                values.push(json!({"PolicyName":policy["PolicyName"],"PolicyArn":arn}));
            }
        }
        return page("AttachedPolicies", values, input);
    } else if matches!(kind, "Role" | "User" | "Group") && action == format!("List{kind}Policies") {
        return page(
            "PolicyNames",
            entity["InlinePolicies"]
                .as_object()
                .expect("inline policies")
                .keys()
                .map(|name| json!(name))
                .collect(),
            input,
        );
    } else if matches!(kind, "Role" | "User" | "Group")
        && (action == format!("Put{kind}Policy")
            || action == format!("Get{kind}Policy")
            || action == format!("Delete{kind}Policy"))
    {
        let policy_name = required(input, "PolicyName")?;
        valid_name(policy_name, 128)?;
        if action.starts_with("Put") {
            entity["InlinePolicies"][policy_name] =
                json!(policy_document(required(input, "PolicyDocument")?)?);
        } else {
            let document = entity["InlinePolicies"][policy_name]
                .as_str()
                .ok_or_else(|| missing("The inline policy does not exist"))?;
            if action.starts_with("Get") {
                return Ok(
                    json!({format!("{kind}Name"):entity[format!("{kind}Name")],"PolicyName":policy_name,"PolicyDocument":encoded(document)}),
                );
            }
            entity["InlinePolicies"]
                .as_object_mut()
                .expect("policies")
                .remove(policy_name);
        }
        json!({})
    } else if matches!(kind, "User" | "Role")
        && (action == format!("Put{kind}PermissionsBoundary")
            || action == format!("Delete{kind}PermissionsBoundary"))
    {
        if action.starts_with("Put") {
            let arn = required(input, "PermissionsBoundary")?;
            policy(db, ctx, arn)?;
            entity["PermissionsBoundary"] =
                json!({"PermissionsBoundaryType":"Policy","PermissionsBoundaryArn":arn});
        } else {
            entity
                .as_object_mut()
                .expect("entity")
                .remove("PermissionsBoundary");
        }
        json!({})
    } else {
        return Err(Error::unsupported(action));
    };
    save(
        db,
        ctx,
        kind,
        required(&entity, &format!("{kind}Name"))?,
        &entity,
    )?;
    Ok(result)
}

pub(super) fn access_keys(db: &Connection, ctx: &Context, user: &str) -> Result<Vec<Value>, Error> {
    let mut statement=db.prepare("SELECT document FROM local_credentials WHERE account=?1 AND json_extract(document,'$.Partition')=?2 AND lower(json_extract(document,'$.UserName'))=lower(?3) AND id LIKE 'AKIA%' AND json_extract(document,'$.Status')!='Deleted' ORDER BY id")?;
    let rows = statement
        .query_map(params![ctx.account, ctx.partition(), user], |row| {
            row.get::<_, String>(0)
        })?
        .collect::<Result<Vec<_>, _>>()?;
    rows.into_iter()
        .map(|value| serde_json::from_str(&value).map_err(Into::into))
        .collect()
}
pub(super) fn key_action(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if action == "GetAccessKeyLastUsed" {
        let key: Option<String> = db
            .query_row(
                "SELECT document FROM local_credentials WHERE id=?1 AND account=?2",
                params![required(input, "AccessKeyId")?, ctx.account],
                |row| row.get(0),
            )
            .optional()?;
        let key: Value =
            serde_json::from_str(&key.ok_or_else(|| missing("The access key does not exist"))?)?;
        if key["Partition"].as_str() != Some(ctx.partition()) || key["Status"] == "Deleted" {
            return Err(missing("The access key does not exist"));
        }
        let mut used = json!({"ServiceName":key["LastUsedService"].as_str().unwrap_or("N/A"),"Region":key["LastUsedRegion"].as_str().unwrap_or("N/A")});
        if let Some(timestamp) = key["LastUsedDate"].as_f64() {
            used["LastUsedDate"] = json!(
                chrono::DateTime::from_timestamp(timestamp as i64, 0)
                    .ok_or_else(|| Error::internal("Invalid key usage timestamp"))?
                    .to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
            );
        }
        return Ok(json!({"UserName":key["UserName"],"AccessKeyLastUsed":used}));
    }
    let name = entity_name(ctx, input, "User")?;
    let user = load(db, ctx, "User", &name)?;
    let name = required(&user, "UserName")?;
    let mut keys = access_keys(db, ctx, name)?;
    if action == "CreateAccessKey" {
        if keys.len() >= 2 {
            return Err(iam_error(
                "LimitExceeded",
                "A user can have at most two access keys",
                StatusCode::CONFLICT,
            ));
        }
        let id = format!(
            "AKIA{}",
            &uuid::Uuid::new_v4().simple().to_string().to_uppercase()[..16]
        );
        let secret = format!(
            "{}{}",
            uuid::Uuid::new_v4().simple(),
            uuid::Uuid::new_v4().simple()
        )[..40]
            .to_owned();
        let credential = json!({"AccessKeyId":id,"Account":ctx.account,"Partition":ctx.partition(),"Arn":user["Arn"],"UserId":user["UserId"],"UserName":name,"Status":"Active","CreateDate":now(),"SecretAccessKey":secret});
        db.execute(
            "INSERT INTO local_credentials(id,account,document) VALUES(?1,?2,?3)",
            params![id, ctx.account, credential.to_string()],
        )?;
        return Ok(
            json!({"AccessKey":{"UserName":name,"AccessKeyId":id,"Status":"Active","SecretAccessKey":secret,"CreateDate":credential["CreateDate"]}}),
        );
    }
    if action == "ListAccessKeys" {
        return page("AccessKeyMetadata",keys.into_iter().map(|key|json!({"UserName":name,"AccessKeyId":key["AccessKeyId"],"Status":key["Status"],"CreateDate":key["CreateDate"]})).collect(),input);
    }
    let id = required(input, "AccessKeyId")?;
    let key = keys
        .iter_mut()
        .find(|key| key["AccessKeyId"] == id)
        .ok_or_else(|| missing("The access key does not exist"))?;
    if action == "DeleteAccessKey" {
        key["Status"] = json!("Deleted");
        key.as_object_mut()
            .expect("credential")
            .remove("SecretAccessKey");
        db.execute(
            "UPDATE local_credentials SET document=?2 WHERE id=?1",
            params![id, key.to_string()],
        )?;
    } else if action == "UpdateAccessKey" {
        let status = required(input, "Status")?;
        if !matches!(status, "Active" | "Inactive") {
            return Err(invalid("Invalid access key status"));
        }
        key["Status"] = json!(status);
        db.execute(
            "UPDATE local_credentials SET document=?2 WHERE id=?1",
            params![id, key.to_string()],
        )?;
    } else {
        return Err(Error::unsupported(action));
    }
    Ok(json!({}))
}

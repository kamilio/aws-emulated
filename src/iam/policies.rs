use super::*;

pub(super) fn policy_action(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if action == "CreatePolicy" {
        let name = required(input, "PolicyName")?;
        valid_name(name, 128)?;
        let path = string(input, "Path").unwrap_or("/");
        valid_path(path)?;
        if find(db, ctx, "Policy", name)?.is_some() {
            return Err(iam_error(
                "EntityAlreadyExists",
                "The policy already exists",
                StatusCode::CONFLICT,
            ));
        }
        let document = policy_document(required(input, "PolicyDocument")?)?;
        let mut value = json!({"PolicyName":name,"PolicyId":identifier("ANPA"),"Arn":format!("arn:{}:iam::{}:policy{path}{name}",ctx.partition(),ctx.account),"Path":path,"CreateDate":now(),"UpdateDate":now(),"DefaultVersionId":"v1","Tags":tags(input)?,"Versions":{"v1":{"VersionId":"v1","Document":document,"CreateDate":now(),"IsDefaultVersion":true}},"NextVersion":2});
        if let Some(description) = string(input, "Description") {
            value["Description"] = json!(description);
        }
        save(db, ctx, "Policy", name, &value)?;
        return Ok(json!({"Policy":present(db,ctx,"Policy",&value)?}));
    }
    if action == "ListPolicies" {
        let scope = string(input, "Scope").unwrap_or("All");
        if !matches!(scope, "All" | "Local" | "AWS") {
            return Err(invalid("Invalid policy scope"));
        }
        let prefix = string(input, "PathPrefix").unwrap_or("/");
        let mut policies = if scope != "AWS" {
            all(db, ctx, "Policy")?
        } else {
            Vec::new()
        };
        if scope != "Local" {
            for path in catalog().keys() {
                policies.push(policy(
                    db,
                    ctx,
                    &format!("arn:{}:iam::aws:policy/{path}", ctx.partition()),
                )?);
            }
        }
        policies.sort_by(|a, b| a["Arn"].as_str().cmp(&b["Arn"].as_str()));
        let mut values = Vec::new();
        for value in policies {
            if !string(&value, "Path").unwrap_or("/").starts_with(prefix) {
                continue;
            }
            let value = present(db, ctx, "Policy", &value)?;
            if string(input, "OnlyAttached") == Some("true") {
                let field = if string(input, "PolicyUsageFilter") == Some("PermissionsBoundary") {
                    "PermissionsBoundaryUsageCount"
                } else {
                    "AttachmentCount"
                };
                if value[field].as_u64().unwrap_or(0) == 0 {
                    continue;
                }
            }
            values.push(value);
        }
        return page("Policies", values, input);
    }
    let arn = required(input, "PolicyArn")?;
    let mut value = policy(db, ctx, arn)?;
    match action {
        "GetPolicy" => return Ok(json!({"Policy":present(db,ctx,"Policy",&value)?})),
        "GetPolicyVersion" => {
            let id = required(input, "VersionId")?;
            let mut version = value["Versions"]
                .get(id)
                .cloned()
                .ok_or_else(|| missing("The policy version does not exist"))?;
            version["Document"] = json!(encoded(required(&version, "Document")?));
            return Ok(json!({"PolicyVersion":version}));
        }
        "ListPolicyVersions" => {
            let versions = value["Versions"]
                .as_object()
                .expect("versions")
                .values()
                .map(|version| {
                    let mut version = version.clone();
                    version.as_object_mut().expect("version").remove("Document");
                    version
                })
                .collect();
            return page("Versions", versions, input);
        }
        _ => mutable_policy(ctx, &value)?,
    }
    let result = match action {
        "DeletePolicy" => {
            let public = present(db, ctx, "Policy", &value)?;
            if public["AttachmentCount"].as_u64().unwrap_or(0) > 0
                || public["PermissionsBoundaryUsageCount"]
                    .as_u64()
                    .unwrap_or(0)
                    > 0
                || value["Versions"].as_object().expect("versions").len() > 1
            {
                return Err(conflict(
                    "Detach the policy and delete non-default versions first",
                ));
            }
            remove(db, ctx, "Policy", required(&value, "PolicyName")?)?;
            return Ok(json!({}));
        }
        "CreatePolicyVersion" => {
            if value["Versions"].as_object().expect("versions").len() >= 5 {
                return Err(iam_error(
                    "LimitExceeded",
                    "A policy can have at most five versions",
                    StatusCode::CONFLICT,
                ));
            }
            let document = policy_document(required(input, "PolicyDocument")?)?;
            let index = value["NextVersion"].as_u64().expect("version counter");
            let id = format!("v{index}");
            let default = string(input, "SetAsDefault") == Some("true");
            if default {
                for version in value["Versions"]
                    .as_object_mut()
                    .expect("versions")
                    .values_mut()
                {
                    version["IsDefaultVersion"] = json!(false);
                }
                value["DefaultVersionId"] = json!(id);
            }
            value["Versions"][&id] = json!({"VersionId":id,"Document":document,"CreateDate":now(),"IsDefaultVersion":default});
            value["NextVersion"] = json!(index + 1);
            let mut version = value["Versions"][&id].clone();
            version.as_object_mut().expect("version").remove("Document");
            json!({"PolicyVersion":version})
        }
        "SetDefaultPolicyVersion" => {
            let id = required(input, "VersionId")?;
            if value["Versions"].get(id).is_none() {
                return Err(missing("The policy version does not exist"));
            }
            for (name, version) in value["Versions"].as_object_mut().expect("versions") {
                version["IsDefaultVersion"] = json!(name == id);
            }
            value["DefaultVersionId"] = json!(id);
            json!({})
        }
        "DeletePolicyVersion" => {
            let id = required(input, "VersionId")?;
            if value["DefaultVersionId"] == id {
                return Err(conflict("The default policy version cannot be deleted"));
            }
            if value["Versions"]
                .as_object_mut()
                .expect("versions")
                .remove(id)
                .is_none()
            {
                return Err(missing("The policy version does not exist"));
            }
            json!({})
        }
        _ => return Err(Error::unsupported(action)),
    };
    value["UpdateDate"] = json!(now());
    save(db, ctx, "Policy", required(&value, "PolicyName")?, &value)?;
    Ok(result)
}

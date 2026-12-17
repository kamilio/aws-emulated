use super::*;

fn load(db: &Connection, ctx: &Context, cluster: &str, name: &str) -> Result<Value, Error> {
    let row: Option<String> = db.query_row("SELECT document FROM eks_fargate_profiles WHERE account=?1 AND region=?2 AND cluster=?3 AND name=?4", params![ctx.account,ctx.region,cluster,name], |r| r.get(0)).optional()?;
    Ok(serde_json::from_str(&row.ok_or_else(missing)?)?)
}

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let cluster_name = required(input, "clusterName")?;
    let (cluster, internal) = cluster(db, ctx, cluster_name)?;
    if action == "ListFargateProfiles" {
        fields(input, &["clusterName", "maxResults", "nextToken"])?;
        let mut q = db.prepare(
            "SELECT name FROM eks_fargate_profiles WHERE account=?1 AND region=?2 AND cluster=?3",
        )?;
        let values = q
            .query_map(params![ctx.account, ctx.region, cluster_name], |r| {
                r.get::<_, String>(0)
            })?
            .map(|v| v.map(|s| json!(s)))
            .collect::<Result<Vec<_>, _>>()?;
        return access::page(
            input,
            json!([ctx.account, ctx.region, internal["id"], action]),
            values,
            None,
            "fargateProfileNames",
        );
    }
    let profile_name = required(input, "fargateProfileName")?;
    if action == "CreateFargateProfile" {
        fields(
            input,
            &[
                "clusterName",
                "fargateProfileName",
                "podExecutionRoleArn",
                "subnets",
                "selectors",
                "tags",
                "clientRequestToken",
            ],
        )?;
        name(profile_name)?;
        if profile_name.starts_with("eks") {
            return Err(invalid("Fargate profile names must not start with eks"));
        }
        let mut request = input.clone();
        request
            .as_object_mut()
            .expect("object")
            .remove("clientRequestToken");
        if let Some(token) = input.get("clientRequestToken") {
            let token = token
                .as_str()
                .filter(|s| !s.is_empty() && s.len() <= 64)
                .ok_or_else(|| invalid("Invalid clientRequestToken"))?;
            let old: Option<(String,String)> = db.query_row("SELECT document,internal FROM eks_fargate_profiles WHERE account=?1 AND region=?2 AND cluster=?3 AND json_extract(internal,'$.token')=?4",params![ctx.account,ctx.region,cluster_name,token],|r| Ok((r.get(0)?,r.get(1)?))).optional()?;
            if let Some((doc, old)) = old {
                if serde_json::from_str::<Value>(&old)?["request"] != request {
                    return Err(invalid(
                        "clientRequestToken was used with different parameters",
                    ));
                }
                return Ok(json!({"fargateProfile":serde_json::from_str::<Value>(&doc)?}));
            }
        }
        if cluster["status"] != "ACTIVE" {
            return Err(in_use("Cluster is not active"));
        }
        match load(db, ctx, cluster_name, profile_name) {
            Ok(_) => return Err(in_use("Fargate profile already exists")),
            Err(e) if e.code == "ResourceNotFoundException" => {}
            Err(e) => return Err(e),
        }
        let role = required(input, "podExecutionRoleArn")?;
        if !role
            .strip_prefix(&format!(
                "arn:{}:iam::{}:role/",
                ctx.partition(),
                ctx.account
            ))
            .is_some_and(|s| {
                !s.is_empty() && !s.ends_with('/') && !s.chars().any(char::is_whitespace)
            })
        {
            return Err(invalid(
                "podExecutionRoleArn must be an IAM role in this account",
            ));
        }
        let subnets = input
            .get("subnets")
            .unwrap_or(&cluster["resourcesVpcConfig"]["subnetIds"]);
        for subnet in strings(subnets, 1, 16)? {
            if !subnet.strip_prefix("subnet-").is_some_and(|s| {
                matches!(s.len(), 8 | 17) && s.bytes().all(|b| b.is_ascii_hexdigit())
            }) {
                return Err(invalid("Invalid subnet ID"));
            }
        }
        let selectors = input["selectors"]
            .as_array()
            .filter(|v| (1..=5).contains(&v.len()))
            .ok_or_else(|| invalid("One through five selectors are required"))?;
        for selector in selectors {
            fields(selector, &["namespace", "labels"])?;
            let namespace = required(selector, "namespace")?;
            if namespace.len() > 63
                || !namespace
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b"-*?".contains(&b))
            {
                return Err(invalid("Invalid selector namespace"));
            }
            if let Some(labels) = selector.get("labels") {
                let labels = labels
                    .as_object()
                    .ok_or_else(|| invalid("labels must be an object"))?;
                for (key, value) in labels {
                    if key.is_empty()
                        || key.len() > 317
                        || !key
                            .bytes()
                            .all(|b| b.is_ascii_alphanumeric() || b"-_./*?".contains(&b))
                        || value.as_str().is_none_or(|s| {
                            s.len() > 63
                                || !s
                                    .bytes()
                                    .all(|b| b.is_ascii_alphanumeric() || b"-_.*?".contains(&b))
                        })
                    {
                        return Err(invalid("Invalid selector label"));
                    }
                }
            }
        }
        let doc = json!({"fargateProfileName":profile_name,"fargateProfileArn":format!("arn:{}:eks:{}:{}:fargateprofile/{}/{}/{}",ctx.partition(),ctx.region,ctx.account,cluster_name,profile_name,uuid::Uuid::new_v4()),"clusterName":cluster_name,"createdAt":now(),"podExecutionRoleArn":role,"subnets":subnets,"selectors":selectors,"status":"ACTIVE","tags":tags(input.get("tags").unwrap_or(&json!({})))?,"health":{"issues":[]}});
        let internal = json!({"token":input["clientRequestToken"],"request":request});
        db.execute("INSERT INTO eks_fargate_profiles(account,region,cluster,name,document,internal) VALUES(?1,?2,?3,?4,?5,?6)",params![ctx.account,ctx.region,cluster_name,profile_name,doc.to_string(),internal.to_string()])?;
        return Ok(json!({"fargateProfile":doc}));
    }
    fields(input, &["clusterName", "fargateProfileName"])?;
    let mut doc = load(db, ctx, cluster_name, profile_name)?;
    if action == "DeleteFargateProfile" {
        db.execute("DELETE FROM eks_fargate_profiles WHERE account=?1 AND region=?2 AND cluster=?3 AND name=?4",params![ctx.account,ctx.region,cluster_name,profile_name])?;
        doc["status"] = json!("DELETING");
    }
    Ok(json!({"fargateProfile":doc}))
}

pub(super) fn tag(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let arn = required(input, "resourceArn")?;
    let raw: Option<String> = db.query_row("SELECT document FROM eks_fargate_profiles WHERE account=?1 AND region=?2 AND json_extract(document,'$.fargateProfileArn')=?3",params![ctx.account,ctx.region,arn],|r|r.get(0)).optional()?;
    let mut doc: Value = serde_json::from_str(&raw.ok_or_else(missing)?)?;
    if action == "ListTagsForResource" {
        return Ok(json!({"tags":doc["tags"]}));
    }
    if action == "TagResource" {
        let added = tags(&input["tags"])?;
        doc["tags"]
            .as_object_mut()
            .expect("tags")
            .extend(added.as_object().expect("tags").clone());
        tags(&doc["tags"])?;
    } else {
        for key in strings(&input["tagKeys"], 1, 50)? {
            doc["tags"].as_object_mut().expect("tags").remove(key);
        }
    }
    db.execute("UPDATE eks_fargate_profiles SET document=?1 WHERE account=?2 AND region=?3 AND cluster=?4 AND name=?5",params![doc.to_string(),ctx.account,ctx.region,doc["clusterName"].as_str(),doc["fargateProfileName"].as_str()])?;
    Ok(json!({}))
}

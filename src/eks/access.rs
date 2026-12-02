use super::*;
use std::sync::LazyLock;

// AWS's published Kubernetes permission tables, retrieved 2026-11-28:
// https://docs.aws.amazon.com/eks/latest/userguide/access-policy-permissions.html
static POLICIES: LazyLock<Value> = LazyLock::new(|| {
    serde_json::from_str(include_str!("access_policies.json")).expect("access policies")
});
pub(super) fn mode(doc: &Value) -> &str {
    doc["accessConfig"]["authenticationMode"]
        .as_str()
        .unwrap_or("CONFIG_MAP")
}
pub(super) fn validate_mode(value: &str) -> Result<(), Error> {
    if !matches!(value, "CONFIG_MAP" | "API_AND_CONFIG_MAP" | "API") {
        return Err(invalid("Invalid authenticationMode"));
    }
    Ok(())
}
fn load(db: &Connection, ctx: &Context, cluster: &str, arn: &str) -> Result<(Value, Value), Error> {
    let row: Option<(String,String)> = db.query_row("SELECT document,internal FROM eks_access_entries WHERE account=?1 AND region=?2 AND cluster=?3 AND principal=?4",params![ctx.account,ctx.region,cluster,arn],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    let (doc, internal) = row.ok_or_else(missing)?;
    Ok((
        serde_json::from_str(&doc)?,
        serde_json::from_str(&internal)?,
    ))
}
fn save(db: &Connection, ctx: &Context, doc: &Value, internal: &Value) -> Result<(), Error> {
    db.execute("UPDATE eks_access_entries SET document=?1,internal=?2 WHERE account=?3 AND region=?4 AND cluster=?5 AND principal=?6",params![doc.to_string(),internal.to_string(),ctx.account,ctx.region,doc["clusterName"].as_str(),doc["principalArn"].as_str()])?;
    Ok(())
}
fn policy<'a>(ctx: &Context, arn: &'a str) -> Result<&'a str, Error> {
    let prefix = format!("arn:{}:eks::aws:cluster-access-policy/", ctx.partition());
    let name = arn
        .strip_prefix(&prefix)
        .ok_or_else(|| invalid("Invalid policyArn"))?;
    if POLICIES.get(name).is_none() {
        return Err(Error::unsupported("EKS access policy"));
    }
    Ok(name)
}
pub(super) fn validate_principal(ctx: &Context, arn: &str) -> Result<(), Error> {
    let parts: Vec<_> = arn.splitn(6, ':').collect();
    if parts.len() != 6
        || parts[0] != "arn"
        || parts[1] != ctx.partition()
        || parts[2] != "iam"
        || !parts[3].is_empty()
        || parts[4].len() != 12
        || !parts[4].bytes().all(|b| b.is_ascii_digit())
        || !(parts[5].starts_with("user/") || parts[5].starts_with("role/"))
        || parts[5].starts_with("role/aws-service-role/")
    {
        return Err(invalid(
            "principalArn must identify an IAM user or role, excluding service-linked roles",
        ));
    }
    Ok(())
}
pub(super) fn identity(db: &Connection, ctx: &Context, arn: &str) -> Result<String, Error> {
    validate_principal(ctx, arn)?;
    if db.query_row("SELECT EXISTS(SELECT 1 FROM eks_remote_principals WHERE arn=?1)", [arn], |r| r.get::<_, bool>(0))? {
        return Err(Error::new("ServiceDisabled", "This EKS principal requires independent IAM"));
    }
    let parts: Vec<_> = arn.splitn(6, ':').collect();
    let exists: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='iam_resources')",
        [],
        |r| r.get(0),
    )?;
    if exists {
        let row: Option<String> = db.query_row("SELECT document FROM iam_resources WHERE partition=?1 AND account=?2 AND kind IN ('User','Role') AND json_extract(document,'$.Arn')=?3",params![ctx.partition(),parts[4],arn],|r|r.get(0)).optional()?;
        if let Some(row) = row {
            let row: Value = serde_json::from_str(&row)?;
            return Ok(required(
                &row,
                if parts[5].starts_with("role/") {
                    "RoleId"
                } else {
                    "UserId"
                },
            )?
            .into());
        }
    }
    Err(invalid("The IAM principal does not exist locally"))
}
fn username(value: &str) -> Result<(), Error> {
    if value.is_empty()
        || value.len() > 256
        || ["system:", "eks:", "aws:", "amazon:", "iam:"]
            .iter()
            .any(|s| value.starts_with(s))
    {
        return Err(invalid("Invalid access entry username"));
    }
    let without = value
        .replace("{{SessionName}}", "")
        .replace("{{SessionNameRaw}}", "");
    if without.contains("{{") || value.find("{{").is_some_and(|i| !value[..i].contains(':')) {
        return Err(invalid("Session name templates require a preceding colon"));
    }
    Ok(())
}
fn groups(value: &Value) -> Result<(), Error> {
    if strings(value, 0, 100)?
        .iter()
        .any(|s| s.starts_with("system:"))
    {
        return Err(invalid("Kubernetes groups cannot start with system:"));
    }
    Ok(())
}
fn default_username(arn: &str) -> String {
    if let Some((prefix, role)) = arn.split_once(":role/") {
        format!(
            "{}:assumed-role/{}/{{{{SessionName}}}}",
            prefix.replace(":iam:", ":sts:"),
            role.rsplit('/').next().unwrap_or(role)
        )
    } else {
        arn.into()
    }
}
fn create(
    db: &Connection,
    ctx: &Context,
    name: &str,
    input: &Value,
    principal_id: &str,
) -> Result<(Value, Value), Error> {
    let arn = required(input, "principalArn")?;
    let identity = arn.splitn(6, ':').collect::<Vec<_>>();
    let resource = identity[5];
    let (kind, path) = resource.split_once('/').unwrap_or(("user", resource));
    let entry_arn = format!(
        "arn:{}:eks:{}:{}:access-entry/{name}/{kind}/{}/{}/{}",
        ctx.partition(),
        ctx.region,
        ctx.account,
        identity[4],
        path.rsplit('/').next().unwrap_or(path),
        uuid::Uuid::new_v4()
    );
    let doc = json!({"clusterName":name,"principalArn":arn,"kubernetesGroups":input.get("kubernetesGroups").cloned().unwrap_or(json!([])),"accessEntryArn":entry_arn,"createdAt":now(),"modifiedAt":now(),"tags":input.get("tags").cloned().unwrap_or(json!({})),"username":input["username"].as_str().map(str::to_owned).unwrap_or_else(||default_username(arn)),"type":"STANDARD"});
    let internal = json!({"principalId":principal_id,"token":input["clientRequestToken"],"request":input,"policies":{},"updates":{}});
    db.execute("INSERT INTO eks_access_entries(account,region,cluster,principal,document,internal) VALUES(?1,?2,?3,?4,?5,?6)",params![ctx.account,ctx.region,name,arn,doc.to_string(),internal.to_string()])?;
    Ok((doc, internal))
}
pub(super) fn bootstrap(
    db: &Connection,
    ctx: &Context,
    doc: &Value,
    internal: &Value,
) -> Result<(), Error> {
    if mode(doc) == "CONFIG_MAP"
        || doc["accessConfig"]["bootstrapClusterCreatorAdminPermissions"] != true
    {
        return Ok(());
    }
    let creator = &internal["creator"];
    let (entry, mut saved) = create(
        db,
        ctx,
        required(doc, "name")?,
        &json!({"principalArn":creator["arn"]}),
        required(creator, "id")?,
    )?;
    let arn = format!(
        "arn:{}:eks::aws:cluster-access-policy/AmazonEKSClusterAdminPolicy",
        ctx.partition()
    );
    saved["policies"][&arn] = json!({"policyArn":arn,"accessScope":{"type":"cluster"},"associatedAt":now(),"modifiedAt":now()});
    save(db, ctx, &entry, &saved)
}
pub(super) fn page(
    input: &Value,
    scope: Value,
    mut values: Vec<Value>,
    key: Option<&str>,
    field: &str,
) -> Result<Value, Error> {
    let id = |v: &Value| {
        key.and_then(|k| v[k].as_str())
            .or_else(|| v.as_str())
            .unwrap_or_default()
            .to_owned()
    };
    values.sort_by_key(&id);
    if let Some(token) = input.get("nextToken") {
        let raw = URL_SAFE_NO_PAD
            .decode(token.as_str().ok_or_else(|| invalid("Invalid nextToken"))?)
            .map_err(|_| invalid("Invalid nextToken"))?;
        let token: Value =
            serde_json::from_slice(&raw).map_err(|_| invalid("Invalid nextToken"))?;
        if token["scope"] != scope {
            return Err(invalid("Invalid nextToken scope"));
        }
        let after = required(&token, "after")?;
        values.retain(|v| id(v).as_str() > after);
    }
    let max = input
        .get("maxResults")
        .map_or(Some(100), Value::as_u64)
        .filter(|n| (1..=100).contains(n))
        .ok_or_else(|| invalid("maxResults must be 1 through 100"))? as usize;
    let more = values.len() > max;
    values.truncate(max);
    let mut result = json!({field:values});
    if more {
        result["nextToken"] =
            json!(URL_SAFE_NO_PAD.encode(
                json!({"scope":scope,"after":id(values.last().expect("page"))}).to_string()
            ));
    }
    Ok(result)
}
pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
    principal: Option<&str>,
) -> Result<Value, Error> {
    if action == "ListAccessPolicies" {
        let values=POLICIES.as_object().expect("policies").keys().map(|name|json!({"name":name,"arn":format!("arn:{}:eks::aws:cluster-access-policy/{name}",ctx.partition())})).collect();
        return page(
            input,
            json!([ctx.account, ctx.region, action]),
            values,
            Some("name"),
            "accessPolicies",
        );
    }
    let name = required(input, "clusterName")?;
    let (cluster, cluster_internal) = cluster(db, ctx, name)?;
    if mode(&cluster) == "CONFIG_MAP" {
        return Err(Error::new(
            "InvalidRequestException",
            "Cluster authenticationMode must be API or API_AND_CONFIG_MAP",
        ));
    }
    if !action.starts_with("List")
        && !action.starts_with("Describe")
        && cluster["status"] != "ACTIVE"
    {
        return Err(in_use("Cluster is not active"));
    }
    if action == "ListAccessEntries" {
        let filter = input
            .get("associatedPolicyArn")
            .map(|_| required(input, "associatedPolicyArn"))
            .transpose()?;
        let mut statement=db.prepare("SELECT principal,internal FROM eks_access_entries WHERE account=?1 AND region=?2 AND cluster=?3")?;
        let mut values = vec![];
        for row in statement.query_map(params![ctx.account, ctx.region, name], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        })? {
            let (arn, internal) = row?;
            let internal: Value = serde_json::from_str(&internal)?;
            if filter.is_none_or(|p| internal["policies"].get(p).is_some()) {
                values.push(json!(arn));
            }
        }
        return page(
            input,
            json!([
                ctx.account,
                ctx.region,
                cluster_internal["id"],
                action,
                filter
            ]),
            values,
            None,
            "accessEntries",
        );
    }
    let arn = required(input, "principalArn")?;
    if action == "CreateAccessEntry" {
        fields(
            input,
            &[
                "clusterName",
                "principalArn",
                "kubernetesGroups",
                "tags",
                "clientRequestToken",
                "username",
                "type",
            ],
        )?;
        if let Some(token) = input.get("clientRequestToken") {
            let token = token
                .as_str()
                .filter(|s| !s.is_empty() && s.len() <= 64)
                .ok_or_else(|| invalid("Invalid clientRequestToken"))?;
            let old:Option<(String,String)>=db.query_row("SELECT document,internal FROM eks_access_entries WHERE account=?1 AND region=?2 AND cluster=?3 AND json_extract(internal,'$.token')=?4",params![ctx.account,ctx.region,name,token],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
            if let Some((doc, internal)) = old {
                if serde_json::from_str::<Value>(&internal)?["request"] != *input {
                    return Err(invalid(
                        "clientRequestToken was used with different parameters",
                    ));
                }
                return Ok(json!({"accessEntry":serde_json::from_str::<Value>(&doc)?}));
            }
        }
        match load(db, ctx, name, arn) {
            Ok(_) => return Err(in_use("Access entry already exists")),
            Err(e) if e.code == "ResourceNotFoundException" => {}
            Err(e) => return Err(e),
        }
        if input.get("type").is_some_and(|v| v != "STANDARD") {
            return Err(Error::unsupported("EKS node access entries"));
        }
        validate_principal(ctx, arn)?;
        let principal_id = match principal {
            Some(id) => id.to_owned(),
            None => identity(db, ctx, arn)?,
        };
        if let Some(value) = input.get("username") {
            username(value.as_str().ok_or_else(|| invalid("Invalid username"))?)?;
        }
        if let Some(value) = input.get("kubernetesGroups") {
            groups(value)?;
        }
        if let Some(value) = input.get("tags") {
            tags(value)?;
        }
        let entry = create(db, ctx, name, input, &principal_id)?.0;
        if principal.is_some() {
            db.execute("INSERT OR IGNORE INTO eks_remote_principals(arn) VALUES(?1)", [arn])?;
        }
        return Ok(json!({"accessEntry":entry}));
    }
    let (mut doc, mut internal) = load(db, ctx, name, arn)?;
    match action {
        "DescribeAccessEntry" => Ok(json!({"accessEntry":doc})),
        "DeleteAccessEntry" => {
            db.execute("DELETE FROM eks_access_entries WHERE account=?1 AND region=?2 AND cluster=?3 AND principal=?4",params![ctx.account,ctx.region,name,arn])?;
            Ok(json!({}))
        }
        "UpdateAccessEntry" => {
            fields(
                input,
                &[
                    "clusterName",
                    "principalArn",
                    "username",
                    "kubernetesGroups",
                    "clientRequestToken",
                ],
            )?;
            let token = input
                .get("clientRequestToken")
                .map(|_| required(input, "clientRequestToken"))
                .transpose()?;
            if let Some(token) = token {
                if token.len() > 64 {
                    return Err(invalid("Invalid clientRequestToken"));
                }
                if let Some(old) = internal["updates"].get(token) {
                    if old["request"] != *input {
                        return Err(invalid(
                            "clientRequestToken was used with different parameters",
                        ));
                    }
                    return Ok(json!({"accessEntry":old["response"]}));
                }
            }
            if input.get("username").is_none() && input.get("kubernetesGroups").is_none() {
                return Err(invalid("No access entry update supplied"));
            }
            if let Some(value) = input.get("username") {
                username(value.as_str().ok_or_else(|| invalid("Invalid username"))?)?;
                doc["username"] = value.clone();
            }
            if let Some(value) = input.get("kubernetesGroups") {
                groups(value)?;
                doc["kubernetesGroups"] = value.clone();
            }
            doc["modifiedAt"] = json!(now());
            if let Some(token) = token {
                internal["updates"][token] = json!({"request":input,"response":doc});
            }
            save(db, ctx, &doc, &internal)?;
            Ok(json!({"accessEntry":doc}))
        }
        "AssociateAccessPolicy" => {
            fields(
                input,
                &["clusterName", "principalArn", "policyArn", "accessScope"],
            )?;
            let policy_arn = required(input, "policyArn")?;
            policy(ctx, policy_arn)?;
            let scope = &input["accessScope"];
            fields(scope, &["type", "namespaces"])?;
            match required(scope, "type")? {
                "cluster" => {
                    if scope.get("namespaces").is_some_and(|v| v != &json!([])) {
                        return Err(invalid("Cluster scope cannot contain namespaces"));
                    }
                }
                "namespace" => {
                    for name in strings(&scope["namespaces"], 1, 100)? {
                        if name.len() > 253
                            || !name.bytes().all(|b| {
                                b.is_ascii_lowercase() || b.is_ascii_digit() || b"-*".contains(&b)
                            })
                        {
                            return Err(invalid("Invalid namespace pattern"));
                        }
                    }
                }
                _ => return Err(invalid("Invalid access scope type")),
            }
            let associated = internal["policies"][policy_arn]["associatedAt"]
                .as_f64()
                .unwrap_or_else(now);
            let value = json!({"policyArn":policy_arn,"accessScope":scope,"associatedAt":associated,"modifiedAt":now()});
            internal["policies"][policy_arn] = value.clone();
            save(db, ctx, &doc, &internal)?;
            Ok(json!({"clusterName":name,"principalArn":arn,"associatedAccessPolicy":value}))
        }
        "DisassociateAccessPolicy" => {
            let policy_arn = required(input, "policyArn")?;
            if internal["policies"]
                .as_object_mut()
                .expect("policies")
                .remove(policy_arn)
                .is_none()
            {
                return Err(missing());
            }
            save(db, ctx, &doc, &internal)?;
            Ok(json!({}))
        }
        "ListAssociatedAccessPolicies" => {
            let values = internal["policies"]
                .as_object()
                .expect("policies")
                .values()
                .cloned()
                .collect();
            let mut result = page(
                input,
                json!([ctx.account, ctx.region, doc["accessEntryArn"], action]),
                values,
                Some("policyArn"),
                "associatedAccessPolicies",
            )?;
            result["clusterName"] = json!(name);
            result["principalArn"] = json!(arn);
            Ok(result)
        }
        _ => Err(Error::unsupported(action)),
    }
}
pub(super) fn tag(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let arn = required(input, "resourceArn")?;
    let row:Option<(String,String)>=db.query_row("SELECT document,internal FROM eks_access_entries WHERE account=?1 AND region=?2 AND json_extract(document,'$.accessEntryArn')=?3",params![ctx.account,ctx.region,arn],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    let (doc, internal) = row.ok_or_else(missing)?;
    let mut doc: Value = serde_json::from_str(&doc)?;
    let internal: Value = serde_json::from_str(&internal)?;
    if action == "ListTagsForResource" {
        return Ok(json!({"tags":doc["tags"]}));
    }
    if cluster(db, ctx, required(&doc, "clusterName")?)?.0["status"] == "DELETING" {
        return Err(in_use("Cluster is deleting"));
    }
    if action == "TagResource" {
        doc["tags"]
            .as_object_mut()
            .expect("tags")
            .extend(tags(&input["tags"])?.as_object().expect("tags").clone());
        tags(&doc["tags"])?;
    } else {
        for key in strings(&input["tagKeys"], 1, 50)? {
            doc["tags"].as_object_mut().expect("tags").remove(key);
        }
    }
    save(db, ctx, &doc, &internal)?;
    Ok(json!({}))
}
/// An API entry takes precedence over aws-auth, including an obsolete IAM ID.
pub(super) fn user(
    db: &Connection,
    ctx: &Context,
    cluster: &str,
    identity: &Value,
) -> Result<Option<Value>, Error> {
    let (doc, internal) = match load(db, ctx, cluster, required(identity, "arn")?) {
        Ok(value) => value,
        Err(e) if e.code == "ResourceNotFoundException" => return Ok(None),
        Err(e) => return Err(e),
    };
    if internal["principalId"] != identity["id"] {
        return Ok(Some(Value::Null));
    }
    let session = required(identity, "sessionName").unwrap_or_default();
    let username = required(&doc, "username")?
        .replace("{{SessionNameRaw}}", session)
        .replace("{{SessionName}}", &session.replace('@', "-"));
    Ok(Some(
        json!({"username":username,"uid":identity["id"],"groups":doc["kubernetesGroups"],"extra":{"aws-emulated.eks/access-entry":[doc["accessEntryArn"]]}}),
    ))
}
/// Additive authorization: a policy match allows; every other request receives
/// no opinion, preserving Kubernetes RBAC and node authorization decisions.
pub(super) fn authorize(
    db: &Connection,
    ctx: &Context,
    doc: &Value,
    input: &Value,
) -> Result<bool, Error> {
    if mode(doc) == "CONFIG_MAP" {
        return Ok(false);
    }
    let spec = &input["spec"];
    let Some(arn) = spec["extra"]["aws-emulated.eks/access-entry"][0].as_str() else {
        return Ok(false);
    };
    let row:Option<String>=db.query_row("SELECT internal FROM eks_access_entries WHERE account=?1 AND region=?2 AND cluster=?3 AND json_extract(document,'$.accessEntryArn')=?4",params![ctx.account,ctx.region,doc["name"].as_str(),arn],|r|r.get(0)).optional()?;
    let Some(row) = row else {
        return Ok(false);
    };
    let internal: Value = serde_json::from_str(&row)?;
    if spec["uid"] != internal["principalId"] {
        return Ok(false);
    }
    let resource = spec.get("resourceAttributes");
    let nonresource = spec.get("nonResourceAttributes");
    for associated in internal["policies"].as_object().expect("policies").values() {
        let rules = &POLICIES[policy(ctx, required(associated, "policyArn")?)?];
        let scope = &associated["accessScope"];
        if scope["type"] == "namespace" {
            let Some(namespace) = resource
                .and_then(|v| v["namespace"].as_str())
                .filter(|v| !v.is_empty())
            else {
                continue;
            };
            if !strings(&scope["namespaces"], 1, 100)?
                .iter()
                .any(|p| glob::Pattern::new(p).is_ok_and(|p| p.matches(namespace)))
            {
                continue;
            }
        }
        for rule in rules.as_array().expect("rules") {
            let includes = |key: &str, value: &str| {
                rule[key]
                    .as_array()
                    .is_some_and(|v| v.iter().any(|v| v == "*" || v == value))
            };
            if let Some(r) = resource {
                let verb = r["verb"].as_str().unwrap_or_default();
                let group = r["group"].as_str().unwrap_or_default();
                let mut name = r["resource"].as_str().unwrap_or_default().to_owned();
                if let Some(sub) = r["subresource"].as_str().filter(|v| !v.is_empty()) {
                    name.push('/');
                    name.push_str(sub);
                }
                if includes("verbs", verb)
                    && includes("apiGroups", group)
                    && includes("resources", &name)
                {
                    return Ok(true);
                }
            } else if let Some(r) = nonresource {
                let path = r["path"].as_str().unwrap_or_default();
                if includes("verbs", r["verb"].as_str().unwrap_or_default())
                    && rule["nonResourceURLs"].as_array().is_some_and(|v| {
                        v.iter().filter_map(Value::as_str).any(|p| {
                            p == path
                                || p.strip_suffix('*')
                                    .is_some_and(|prefix| path.starts_with(prefix))
                        })
                    })
                {
                    return Ok(true);
                }
            }
        }
    }
    Ok(false)
}

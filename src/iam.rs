//! Persistent local IAM identities, policies, groups, and instance profiles.
#[cfg(feature = "discovery")]
pub mod audit;
mod authorization;
mod entities;
mod certificates;
mod oidc;
pub mod eks_node_roles;
pub mod rds_roles;
pub mod cache_roles;
pub mod msk_roles;
pub mod ecs_roles;
pub mod elbv2_roles;
pub mod autoscaling_roles;
pub mod application_scaling_roles;
pub mod listener_certificates;
mod policies;
mod service_linked;
use crate::iam_catalog::catalog;
use crate::{Context, Error, Store};
use axum::http::StatusCode;
use entities::{access_keys, entity_action, key_action};
use policies::policy_action;
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
pub use service_linked::ensure_service_linked_role;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

/// Private IPC preserves the registered issuer's scheme for web-identity validation.
pub fn web_identity_provider(store: &Store, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let db = store.lock()?;
    oidc::handle(&db, ctx, "GetWebIdentityProvider", input)
}

/// Private IPC returns policy inputs for one stable identity, never credentials.
pub fn function_url_policies(store: &Store, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let id = required(input, "IdentityId")?;
    if id.len() > 128 || !id.bytes().all(|b| b.is_ascii_alphanumeric()) {
        return Err(invalid("Invalid IAM identity ID"));
    }
    let mut caller = ctx.clone();
    caller.identity = Some(json!({"SessionPolicyArns":input["SessionPolicyArns"]}));
    crate::iam_identity::snapshot(&*store.lock()?, &caller, id)
}

/// Handle an IAM Query action. Input retains the form field names sent by AWS clients.
pub fn handle(store: &Store, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    authorization::check(&tx, ctx, action, input)?;
    service_linked::guard(&tx, ctx, action, input)?;
    let result = match action {
        "UploadServerCertificate" | "GetServerCertificate" | "ListServerCertificates"
        | "UpdateServerCertificate" | "DeleteServerCertificate" | "TagServerCertificate"
        | "UntagServerCertificate" | "ListServerCertificateTags" => certificates::handle(&tx, ctx, action, input)?,
        "CreateOpenIDConnectProvider"
        | "GetOpenIDConnectProvider"
        | "ListOpenIDConnectProviders"
        | "DeleteOpenIDConnectProvider"
        | "AddClientIDToOpenIDConnectProvider"
        | "RemoveClientIDFromOpenIDConnectProvider"
        | "UpdateOpenIDConnectProviderThumbprint"
        | "TagOpenIDConnectProvider"
        | "UntagOpenIDConnectProvider"
        | "ListOpenIDConnectProviderTags" => oidc::handle(&tx, ctx, action, input)?,
        "CreateServiceLinkedRole"
        | "DeleteServiceLinkedRole"
        | "GetServiceLinkedRoleDeletionStatus" => service_linked::handle(&tx, ctx, action, input)?,
        "CreateUser" | "CreateRole" | "CreateGroup" | "CreateInstanceProfile" => {
            let kind = action.strip_prefix("Create").expect("create");
            let name = required(input, &format!("{kind}Name"))?;
            valid_name(
                name,
                if matches!(kind, "User" | "Role") {
                    64
                } else {
                    128
                },
            )?;
            let path = string(input, "Path").unwrap_or("/");
            valid_path(path)?;
            if find(&tx, ctx, kind, name)?.is_some() {
                return Err(iam_error(
                    "EntityAlreadyExists",
                    "The IAM entity already exists",
                    StatusCode::CONFLICT,
                ));
            }
            let prefix = match kind {
                "Role" => "AROA",
                "User" => "AIDA",
                "Group" => "AGPA",
                _ => "AIPA",
            };
            let resource = match kind {
                "InstanceProfile" => "instance-profile",
                "Role" => "role",
                "User" => "user",
                _ => "group",
            };
            let mut document = json!({format!("{kind}Name"):name,format!("{kind}Id"):identifier(prefix),"Path":path,"Arn":format!("arn:{}:iam::{}:{resource}{path}{name}",ctx.partition(),ctx.account),"CreateDate":now(),"Tags":tags(input)?,"InlinePolicies":{},"AttachedPolicies":[]});
            if kind == "Role" {
                document["AssumeRolePolicyDocument"] = json!(policy_document(required(
                    input,
                    "AssumeRolePolicyDocument"
                )?)?);
                document["MaxSessionDuration"] = json!(duration(input)?);
                if let Some(description) = string(input, "Description") {
                    document["Description"] = json!(description);
                }
            }
            if kind == "User" {
                document["Groups"] = json!([]);
            }
            if let Some(boundary) = string(input, "PermissionsBoundary") {
                if !matches!(kind, "User" | "Role") {
                    return Err(invalid("This entity cannot have a permissions boundary"));
                }
                policy(&tx, ctx, boundary)?;
                document["PermissionsBoundary"] =
                    json!({"PermissionsBoundaryType":"Policy","PermissionsBoundaryArn":boundary});
            }
            save(&tx, ctx, kind, name, &document)?;
            json!({kind:present(&tx,ctx,kind,&document)?})
        }
        "GetUser" | "GetRole" | "GetGroup" | "GetInstanceProfile" => {
            let kind = action.strip_prefix("Get").expect("get");
            let name = entity_name(ctx, input, kind)?;
            let document = load(&tx, ctx, kind, &name)?;
            let mut result = json!({kind:present(&tx,ctx,kind,&document)?});
            if kind == "Group" {
                let users = all(&tx, ctx, "User")?
                    .into_iter()
                    .filter(|user| contains(&user["Groups"], &name))
                    .map(|user| present(&tx, ctx, "User", &user))
                    .collect::<Result<Vec<_>, _>>()?;
                let page = page("Users", users, input)?;
                result
                    .as_object_mut()
                    .expect("result")
                    .extend(page.as_object().expect("page").clone());
            }
            result
        }
        "ListUsers" | "ListRoles" | "ListGroups" | "ListInstanceProfiles" => {
            let field = action.strip_prefix("List").expect("list");
            let kind = field.strip_suffix('s').expect("plural");
            let prefix = string(input, "PathPrefix").unwrap_or("/");
            let values = all(&tx, ctx, kind)?
                .iter()
                .filter(|value| value["Path"].as_str().unwrap_or("/").starts_with(prefix))
                .map(|value| present(&tx, ctx, kind, value))
                .collect::<Result<Vec<_>, _>>()?;
            page(field, values, input)?
        }
        "UpdateRole" | "UpdateRoleDescription" | "UpdateAssumeRolePolicy" => {
            let name = required(input, "RoleName")?;
            let mut role = load(&tx, ctx, "Role", name)?;
            if action == "UpdateAssumeRolePolicy" {
                role["AssumeRolePolicyDocument"] =
                    json!(policy_document(required(input, "PolicyDocument")?)?);
            } else {
                if let Some(description) = string(input, "Description") {
                    role["Description"] = json!(description);
                }
                if string(input, "MaxSessionDuration").is_some() {
                    role["MaxSessionDuration"] = json!(duration(input)?);
                }
            }
            save(&tx, ctx, "Role", name, &role)?;
            if action == "UpdateRoleDescription" {
                json!({"Role":present(&tx,ctx,"Role",&role)?})
            } else {
                json!({})
            }
        }
        "UpdateUser" | "UpdateGroup" => {
            let kind = action.strip_prefix("Update").expect("update");
            let name = required(input, &format!("{kind}Name"))?;
            let mut entity = load(&tx, ctx, kind, name)?;
            let new_name = string(input, &format!("New{kind}Name")).unwrap_or(name);
            valid_name(new_name, if kind == "User" { 64 } else { 128 })?;
            if !new_name.eq_ignore_ascii_case(name) && find(&tx, ctx, kind, new_name)?.is_some() {
                return Err(iam_error(
                    "EntityAlreadyExists",
                    "The new name is already in use",
                    StatusCode::CONFLICT,
                ));
            }
            if let Some(path) = string(input, "NewPath") {
                valid_path(path)?;
                entity["Path"] = json!(path);
            }
            entity[format!("{kind}Name")] = json!(new_name);
            entity["Arn"] = json!(format!(
                "arn:{}:iam::{}:{}{}{}",
                ctx.partition(),
                ctx.account,
                kind.to_lowercase(),
                entity["Path"].as_str().expect("path"),
                new_name
            ));
            remove(&tx, ctx, kind, name)?;
            save(&tx, ctx, kind, new_name, &entity)?;
            if kind == "Group" {
                for mut user in all(&tx, ctx, "User")? {
                    for group in user["Groups"].as_array_mut().expect("groups") {
                        if group
                            .as_str()
                            .is_some_and(|group| group.eq_ignore_ascii_case(name))
                        {
                            *group = json!(new_name);
                        }
                    }
                    save(&tx, ctx, "User", required(&user, "UserName")?, &user)?;
                }
            } else {
                for mut key in access_keys(&tx, ctx, name)? {
                    key["UserName"] = json!(new_name);
                    key["Arn"] = entity["Arn"].clone();
                    tx.execute(
                        "UPDATE local_credentials SET document=?2 WHERE id=?1",
                        params![required(&key, "AccessKeyId")?, key.to_string()],
                    )?;
                }
            }
            json!({})
        }
        "DeleteUser" | "DeleteRole" | "DeleteGroup" | "DeleteInstanceProfile" => {
            let kind = action.strip_prefix("Delete").expect("delete");
            let name = required(input, &format!("{kind}Name"))?;
            let entity = load(&tx, ctx, kind, name)?;
            let mut dependent = !entity["AttachedPolicies"]
                .as_array()
                .is_none_or(Vec::is_empty)
                || !entity["InlinePolicies"]
                    .as_object()
                    .is_none_or(serde_json::Map::is_empty);
            if kind == "User" {
                dependent |= !entity["Groups"].as_array().is_none_or(Vec::is_empty)
                    || !access_keys(&tx, ctx, name)?.is_empty();
            }
            if kind == "Group" {
                dependent |= all(&tx, ctx, "User")?
                    .iter()
                    .any(|user| contains(&user["Groups"], name));
            }
            if kind == "Role" {
                if tx.query_row("SELECT EXISTS(SELECT 1 FROM iam_eks_node_roles WHERE partition=?1 AND account=?2 AND role_id=?3 AND released=0)",params![ctx.partition(),ctx.account,entity["RoleId"].as_str()],|r|r.get::<_,bool>(0))? {
                    return Err(conflict("An independent EKS node group uses this role"));
                }
                dependent |= all(&tx, ctx, "InstanceProfile")?.iter().any(|profile| {
                    string(profile, "ProfileRole")
                        .is_some_and(|role| role.eq_ignore_ascii_case(name))
                });
                let exists:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='eks_nodegroups')",[],|r|r.get(0))?;
                if exists && tx.query_row("SELECT EXISTS(SELECT 1 FROM eks_nodegroups WHERE account=?1 AND json_extract(document,'$.nodeRole')=?2 AND COALESCE(json_extract(internal,'$.roleOwner'),'')!='remote')",params![ctx.account,entity["Arn"].as_str()],|r|r.get::<_,bool>(0))? {
                    return Err(conflict("An EKS node group uses this role"));
                }
            }
            if kind == "InstanceProfile" {
                dependent |= entity.get("ProfileRole").is_some();
            }
            if dependent {
                return Err(conflict(
                    "Remove dependent policies, members, keys or profiles first",
                ));
            }
            remove(&tx, ctx, kind, name)?;
            json!({})
        }
        "AddUserToGroup" | "RemoveUserFromGroup" => {
            let group = load(&tx, ctx, "Group", required(input, "GroupName")?)?;
            let name = required(input, "UserName")?;
            let mut user = load(&tx, ctx, "User", name)?;
            let group_name = required(&group, "GroupName")?;
            let groups = user["Groups"].as_array_mut().expect("groups");
            groups.retain(|value| {
                !value
                    .as_str()
                    .is_some_and(|name| name.eq_ignore_ascii_case(group_name))
            });
            if action == "AddUserToGroup" {
                groups.push(json!(group_name));
            }
            save(&tx, ctx, "User", name, &user)?;
            json!({})
        }
        "ListGroupsForUser" => {
            let user = load(&tx, ctx, "User", required(input, "UserName")?)?;
            let groups = all(&tx, ctx, "Group")?
                .iter()
                .filter(|group| {
                    contains(
                        &user["Groups"],
                        group["GroupName"].as_str().unwrap_or_default(),
                    )
                })
                .map(|group| present(&tx, ctx, "Group", group))
                .collect::<Result<Vec<_>, _>>()?;
            page("Groups", groups, input)?
        }
        "AddRoleToInstanceProfile" | "RemoveRoleFromInstanceProfile" => {
            let name = required(input, "InstanceProfileName")?;
            let mut profile = load(&tx, ctx, "InstanceProfile", name)?;
            let role = load(&tx, ctx, "Role", required(input, "RoleName")?)?;
            let role_name = required(&role, "RoleName")?;
            if action == "AddRoleToInstanceProfile" {
                if string(&profile, "ProfileRole")
                    .is_some_and(|old| !old.eq_ignore_ascii_case(role_name))
                {
                    return Err(iam_error(
                        "LimitExceeded",
                        "An instance profile can contain one role",
                        StatusCode::CONFLICT,
                    ));
                }
                profile["ProfileRole"] = json!(role_name);
            } else if string(&profile, "ProfileRole")
                .is_some_and(|old| old.eq_ignore_ascii_case(role_name))
            {
                profile
                    .as_object_mut()
                    .expect("profile")
                    .remove("ProfileRole");
            }
            save(&tx, ctx, "InstanceProfile", name, &profile)?;
            json!({})
        }
        "ListInstanceProfilesForRole" => {
            let role = load(&tx, ctx, "Role", required(input, "RoleName")?)?;
            let name = required(&role, "RoleName")?;
            let profiles = all(&tx, ctx, "InstanceProfile")?
                .iter()
                .filter(|profile| {
                    string(profile, "ProfileRole")
                        .is_some_and(|role| role.eq_ignore_ascii_case(name))
                })
                .map(|profile| present(&tx, ctx, "InstanceProfile", profile))
                .collect::<Result<Vec<_>, _>>()?;
            page("InstanceProfiles", profiles, input)?
        }
        "CreatePolicy"
        | "GetPolicy"
        | "ListPolicies"
        | "DeletePolicy"
        | "CreatePolicyVersion"
        | "GetPolicyVersion"
        | "ListPolicyVersions"
        | "SetDefaultPolicyVersion"
        | "DeletePolicyVersion" => policy_action(&tx, ctx, action, input)?,
        "CreateAccessKey"
        | "ListAccessKeys"
        | "UpdateAccessKey"
        | "DeleteAccessKey"
        | "GetAccessKeyLastUsed" => key_action(&tx, ctx, action, input)?,
        _ => entity_action(&tx, ctx, action, input)?,
    };
    tx.commit()?;
    Ok(result)
}

fn find(db: &Connection, ctx: &Context, kind: &str, name: &str) -> Result<Option<Value>, Error> {
    let row:Option<String>=db.query_row("SELECT document FROM iam_resources WHERE account=?1 AND partition=?2 AND kind=?3 AND name=?4",params![ctx.account,ctx.partition(),kind,name],|row|row.get(0)).optional()?;
    row.map(|value| serde_json::from_str(&value).map_err(Into::into))
        .transpose()
}
fn load(db: &Connection, ctx: &Context, kind: &str, name: &str) -> Result<Value, Error> {
    find(db, ctx, kind, name)?.ok_or_else(|| missing("The IAM entity does not exist"))
}
fn all(db: &Connection, ctx: &Context, kind: &str) -> Result<Vec<Value>, Error> {
    let mut statement=db.prepare("SELECT document FROM iam_resources WHERE account=?1 AND partition=?2 AND kind=?3 ORDER BY name")?;
    let rows = statement
        .query_map(params![ctx.account, ctx.partition(), kind], |row| {
            row.get::<_, String>(0)
        })?
        .collect::<Result<Vec<_>, _>>()?;
    rows.into_iter()
        .map(|value| serde_json::from_str(&value).map_err(Into::into))
        .collect()
}
fn save(
    db: &Connection,
    ctx: &Context,
    kind: &str,
    name: &str,
    value: &Value,
) -> Result<(), Error> {
    db.execute("INSERT INTO iam_resources(account,partition,kind,name,document) VALUES(?1,?2,?3,?4,?5) ON CONFLICT(account,partition,kind,name) DO UPDATE SET document=excluded.document",params![ctx.account,ctx.partition(),kind,name,value.to_string()])?;
    Ok(())
}
fn remove(db: &Connection, ctx: &Context, kind: &str, name: &str) -> Result<(), Error> {
    db.execute(
        "DELETE FROM iam_resources WHERE account=?1 AND partition=?2 AND kind=?3 AND name=?4",
        params![ctx.account, ctx.partition(), kind, name],
    )?;
    Ok(())
}
fn present(db: &Connection, ctx: &Context, kind: &str, value: &Value) -> Result<Value, Error> {
    let mut result = value.clone();
    for key in [
        "ServiceLinkedRole",
        "InlinePolicies",
        "AttachedPolicies",
        "Groups",
        "ProfileRole",
        "Versions",
        "NextVersion",
        "Document",
    ] {
        result.as_object_mut().expect("IAM entity").remove(key);
    }
    if kind == "Role" {
        result["AssumeRolePolicyDocument"] =
            json!(encoded(required(value, "AssumeRolePolicyDocument")?));
    }
    if kind == "InstanceProfile" {
        result["Roles"] = if let Some(role) = string(value, "ProfileRole") {
            json!([present(db, ctx, "Role", &load(db, ctx, "Role", role)?)?])
        } else {
            json!([])
        };
    }
    if kind == "Policy" {
        let arn = required(value, "Arn")?;
        let mut attached = 0;
        let mut boundaries = 0;
        for kind in ["Role", "User", "Group"] {
            for entity in all(db, ctx, kind)? {
                attached += usize::from(contains(&entity["AttachedPolicies"], arn));
                boundaries +=
                    usize::from(entity["PermissionsBoundary"]["PermissionsBoundaryArn"] == arn);
            }
        }
        result["AttachmentCount"] = json!(attached);
        result["PermissionsBoundaryUsageCount"] = json!(boundaries);
        result["IsAttachable"] = json!(
            !(arn.starts_with(&format!("arn:{}:iam::aws:", ctx.partition()))
                && string(value, "Path")
                    .is_some_and(|path| path.starts_with("/aws-service-role/")))
        );
    }
    Ok(result)
}
fn policy(db: &Connection, ctx: &Context, arn: &str) -> Result<Value, Error> {
    let prefix = format!("arn:{}:iam::aws:policy/", ctx.partition());
    if let Some(path) = arn.strip_prefix(&prefix) {
        let mut value = catalog()
            .get(path)
            .cloned()
            .ok_or_else(|| missing("The managed policy does not exist"))?;
        value["Arn"] = json!(arn);
        value["PolicyId"] = json!(format!(
            "ANPA{}",
            &format!("{:X}", Sha256::digest(path.as_bytes()))[..17]
        ));
        let version = required(&value, "DefaultVersionId")?.to_owned();
        value["Versions"] = json!({version.clone():{"VersionId":version,"IsDefaultVersion":true,"CreateDate":value["UpdateDate"],"Document":value["Document"].to_string()}});
        value["Tags"] = json!([]);
        return Ok(value);
    }
    let value = load(db, ctx, "Policy", arn.rsplit('/').next().unwrap_or(arn))?;
    if value["Arn"] != arn {
        return Err(missing("The policy ARN does not exist"));
    }
    Ok(value)
}
fn mutable_policy(ctx: &Context, value: &Value) -> Result<(), Error> {
    if required(value, "Arn")?.starts_with(&format!("arn:{}:iam::aws:", ctx.partition())) {
        return Err(iam_error(
            "UnmodifiableEntity",
            "AWS-managed policies cannot be changed",
            StatusCode::BAD_REQUEST,
        ));
    }
    Ok(())
}
fn entity_name(ctx: &Context, input: &Value, kind: &str) -> Result<String, Error> {
    if let Some(name) = string(input, &format!("{kind}Name")) {
        return Ok(name.into());
    }
    if kind == "User"
        && let Some(identity) = &ctx.identity
        && let Some(arn) = identity["Arn"].as_str()
        && arn.contains(":user/")
    {
        return Ok(arn.rsplit('/').next().expect("user name").into());
    }
    Err(invalid(format!("Missing {kind}Name")))
}
fn members(input: &Value, prefix: &str) -> Result<Vec<Value>, Error> {
    let mut values: BTreeMap<usize, Value> = BTreeMap::new();
    for (key, value) in input
        .as_object()
        .ok_or_else(|| invalid("Query fields must be an object"))?
    {
        if let Some(tail) = key.strip_prefix(prefix) {
            let (index, field) = tail
                .split_once('.')
                .map(|(index, field)| (index, Some(field)))
                .unwrap_or((tail, None));
            let index = index
                .parse::<usize>()
                .map_err(|_| invalid("Invalid member index"))?;
            if let Some(field) = field {
                let member = values.entry(index).or_insert_with(|| json!({}));
                if !member.is_object() {
                    return Err(invalid("Conflicting Query member fields"));
                }
                member[field] = value.clone();
            } else {
                if values.contains_key(&index) {
                    return Err(invalid("Conflicting Query member fields"));
                }
                values.insert(index, value.clone());
            }
        }
    }
    Ok(values.into_values().collect())
}
fn tags(input: &Value) -> Result<Value, Error> {
    let values = members(input, "Tags.member.")?;
    if values.len() > 50 {
        return Err(invalid("At most 50 tags are allowed"));
    }
    let mut tags = BTreeMap::new();
    for tag in values {
        let key = required(&tag, "Key")?;
        let value = string(&tag, "Value").unwrap_or("");
        if key.len() > 128 || value.len() > 256 {
            return Err(invalid("Invalid tag length"));
        }
        tags.insert(key.to_owned(), value.to_owned());
    }
    Ok(json!(
        tags.into_iter()
            .map(|(key, value)| json!({"Key":key,"Value":value}))
            .collect::<Vec<_>>()
    ))
}
fn page(field: &str, values: Vec<Value>, input: &Value) -> Result<Value, Error> {
    let max = string(input, "MaxItems")
        .unwrap_or("100")
        .parse::<usize>()
        .ok()
        .filter(|max| (1..=1000).contains(max))
        .ok_or_else(|| invalid("MaxItems must be 1 to 1000"))?;
    let offset = string(input, "Marker")
        .unwrap_or("0")
        .parse::<usize>()
        .map_err(|_| invalid("Invalid marker"))?;
    if offset > values.len() {
        return Err(invalid("Invalid marker"));
    }
    let next = offset.saturating_add(max);
    let more = next < values.len();
    let mut result = json!({field:values.into_iter().skip(offset).take(max).collect::<Vec<_>>(),"IsTruncated":more});
    if more {
        result["Marker"] = json!(next.to_string());
    }
    Ok(result)
}
fn contains(values: &Value, target: &str) -> bool {
    values.as_array().is_some_and(|values| {
        values.iter().any(|value| {
            value
                .as_str()
                .is_some_and(|value| value.eq_ignore_ascii_case(target))
        })
    })
}
fn string<'a>(value: &'a Value, key: &str) -> Option<&'a str> {
    value[key].as_str()
}
fn required<'a>(value: &'a Value, key: &str) -> Result<&'a str, Error> {
    string(value, key)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| invalid(format!("Missing {key}")))
}
fn valid_name(name: &str, max: usize) -> Result<(), Error> {
    if name.is_empty()
        || name.len() > max
        || !name
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"+=,.@_-".contains(&c))
    {
        return Err(invalid("Invalid IAM name"));
    }
    Ok(())
}
fn valid_path(path: &str) -> Result<(), Error> {
    if !path.starts_with('/')
        || !path.ends_with('/')
        || path.len() > 512
        || !path.bytes().all(|byte| (0x21..=0x7e).contains(&byte))
    {
        return Err(invalid("Invalid IAM path"));
    }
    Ok(())
}
fn policy_document(value: &str) -> Result<String, Error> {
    let document: Value = serde_json::from_str(value).map_err(|_| {
        iam_error(
            "MalformedPolicyDocument",
            "Policy must be valid JSON",
            StatusCode::BAD_REQUEST,
        )
    })?;
    if !document.is_object()
        || !(document["Statement"].is_array() || document["Statement"].is_object())
    {
        return Err(iam_error(
            "MalformedPolicyDocument",
            "Policy must contain a Statement",
            StatusCode::BAD_REQUEST,
        ));
    }
    Ok(document.to_string())
}
fn duration(input: &Value) -> Result<i64, Error> {
    string(input, "MaxSessionDuration")
        .unwrap_or("3600")
        .parse::<i64>()
        .ok()
        .filter(|value| (3600..=43200).contains(value))
        .ok_or_else(|| invalid("MaxSessionDuration must be 3600 to 43200"))
}
fn identifier(prefix: &str) -> String {
    format!(
        "{prefix}{}",
        &uuid::Uuid::new_v4().simple().to_string().to_uppercase()[..17]
    )
}
fn now() -> String {
    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}
fn encoded(value: &str) -> String {
    percent_encoding::utf8_percent_encode(value, percent_encoding::NON_ALPHANUMERIC).to_string()
}
fn iam_error(code: &str, message: impl Into<String>, status: StatusCode) -> Error {
    Error {
        code: code.into(),
        message: message.into(),
        status,
        details: serde_json::Map::new(),
    }
}
fn invalid(message: impl Into<String>) -> Error {
    iam_error("ValidationError", message, StatusCode::BAD_REQUEST)
}
fn missing(message: &str) -> Error {
    iam_error("NoSuchEntity", message, StatusCode::NOT_FOUND)
}
fn conflict(message: &str) -> Error {
    iam_error("DeleteConflict", message, StatusCode::CONFLICT)
}

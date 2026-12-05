//! ElastiCache users, groups, and native Redis ACLs.
use super::{runtime::*, *};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use tokio::process::Child;

pub(super) const CONTROL: &str = "__aws_mock_control";
const REPLICATION: &str = "__aws_mock_replication";
// Apply these restrictions to every selector as well as the root permissions.
// The native admin category also covers engine-specific cluster mutations. Never
// grant discovery commands here: restricted users retain only their own grants.
// MODULE and REPLCONF additionally protect the local runtime and its private users.
const RESTRICTED: &str = "-acl|setuser -acl|deluser -acl|load -acl|save -config -debug -module -replconf -replicaof -slaveof -psync -sync -shutdown -save -bgsave -bgrewriteaof -migrate -@admin";

pub(super) fn default_user(ctx: &Context) -> Value {
    json!({"UserId":"default","UserName":"default","Engine":"redis","Status":"active","MinimumEngineVersion":"6.0","AccessString":"on ~* &* +@all","Authentication":{"Type":"no-password"},"ARN":arn(ctx,"user","default"),"Tags":{},"Local":{"PasswordHashes":[]}})
}
fn ids(input: &Value, key: &str) -> Result<Vec<String>, Error> {
    members(input, key)?
        .into_values()
        .map(|v| required(&v, "Value").map(str::to_lowercase))
        .collect()
}
fn strings(doc: &Value, key: &str) -> Vec<String> {
    doc[key]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .map(str::to_owned)
        .collect()
}
fn identifier(input: &Value, key: &str) -> Result<String, Error> {
    let id = required(input, key)?.to_ascii_lowercase();
    if id.len() > 40
        || !id.as_bytes()[0].is_ascii_alphabetic()
        || !id.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'-')
        || id.contains("--")
    {
        return Err(invalid(format!(
            "Invalid {key}: use at most 40 ASCII letters, digits and hyphens, starting with a letter, without consecutive hyphens"
        )));
    }
    Ok(id)
}
fn engine(input: &Value, required_engine: bool) -> Result<(), Error> {
    match text(input, "Engine") {
        Some(value)
            if value.eq_ignore_ascii_case("redis") || value.eq_ignore_ascii_case("valkey") =>
        {
            Ok(())
        }
        None if !required_engine => Ok(()),
        _ => Err(Error::unsupported(
            "ElastiCache RBAC supports redis and valkey engines",
        )),
    }
}
fn related(db: &Connection, ctx: &Context, id: &str) -> Result<Vec<Value>, Error> {
    Ok(list(db, ctx, "replicationgroup")?
        .into_iter()
        .filter(|g| {
            strings(g, "UserGroupIds")
                .iter()
                .chain(strings(&g["Local"], "RbacPreviousGroups").iter())
                .any(|v| v == id)
        })
        .collect())
}
fn user_groups(db: &Connection, ctx: &Context, id: &str) -> Result<Vec<String>, Error> {
    list(db, ctx, "usergroup")?
        .into_iter()
        .filter(|g| strings(g, "UserIds").iter().any(|v| v == id))
        .map(|g| required(&g, "UserGroupId").map(str::to_owned))
        .collect()
}
pub(super) fn project(
    db: &Connection,
    ctx: &Context,
    kind: &str,
    mut doc: Value,
) -> Result<Value, Error> {
    let groups = if kind == "user" {
        let mut groups = user_groups(db, ctx, required(&doc, "UserId")?)?;
        groups.extend(strings(&doc["Local"], "DeletingGroups"));
        groups.sort();
        groups.dedup();
        doc["UserGroupIds"] = json!(groups);
        groups
    } else {
        vec![required(&doc, "UserGroupId")?.to_owned()]
    };
    let mut replicas = BTreeSet::new();
    let mut serverless = BTreeSet::new();
    let mut pending = false;
    for id in groups {
        for group in related(db, ctx, &id)? {
            if let Some(name) = text(&group["Local"], "Serverless") {
                serverless.insert(name.to_owned());
            } else {
                replicas.insert(required(&group, "ReplicationGroupId")?.to_owned());
            }
            pending |= group["Local"]["RbacUpdating"] == true;
        }
    }
    if pending && doc["Status"] != "deleting" {
        doc["Status"] = json!("modifying");
    }
    if kind == "usergroup" {
        doc["ReplicationGroups"] = json!(replicas);
        doc["ServerlessCaches"] = json!(serverless);
    }
    Ok(public(doc))
}
fn active(db: &Connection, ctx: &Context, kind: &str, doc: &Value) -> Result<(), Error> {
    if project(db, ctx, kind, doc.clone())?["Status"] != "active" {
        return Err(Error::new(
            if kind == "user" {
                "InvalidUserState"
            } else {
                "InvalidUserGroupState"
            },
            "Resource must be active",
        ));
    }
    Ok(())
}
fn mark(db: &Connection, ctx: &Context, id: &str) -> Result<(), Error> {
    for mut group in related(db, ctx, id)? {
        group["Local"]["RbacUpdating"] = json!(true);
        group["Status"] = json!("modifying");
        group["NodeGroups"][0]["Status"] = json!("modifying");
        save(
            db,
            ctx,
            "replicationgroup",
            required(&group, "ReplicationGroupId")?,
            &group,
        )?;
    }
    Ok(())
}
fn authentication(doc: &mut Value, input: &Value, creating: bool) -> Result<(), Error> {
    let mode = text(input, "AuthenticationMode.Type");
    let top = ids_raw(input, "Passwords")?;
    let nested = ids_raw(input, "AuthenticationMode.Passwords")?;
    let no_password = boolean(input, "NoPasswordRequired", false)?;
    if mode.is_some() && (!top.is_empty() || no_password)
        || !nested.is_empty() && mode.is_none()
        || no_password && !top.is_empty()
    {
        return Err(Error::new(
            "InvalidParameterCombination",
            "Specify one authentication mode",
        ));
    }
    if !creating && mode.is_none() && top.is_empty() && !no_password {
        return Ok(());
    }
    let kind = mode.unwrap_or(if no_password {
        "no-password-required"
    } else {
        "password"
    });
    let passwords = if mode.is_some() { nested } else { top };
    let hashes = match kind {
        "no-password-required" if passwords.is_empty() => vec![],
        "password" => {
            if !(1..=2).contains(&passwords.len()) {
                return Err(invalid("Supply one or two passwords"));
            }
            passwords.iter().map(|password|{
                if !(16..=128).contains(&password.len()) || !password.bytes().all(|c|(32..=126).contains(&c) && !b",\"/@".contains(&c)) {
                    return Err(invalid("Passwords require 16 to 128 printable characters excluding comma, quote, slash and at-sign"));
                }
                Ok(format!("{:x}",Sha256::digest(password.as_bytes())))
            }).collect::<Result<Vec<_>,Error>>()?
        }
        "iam" if passwords.is_empty() => {
            if doc["UserName"] != doc["UserId"] {
                return Err(invalid(
                    "IAM authentication requires identical UserId and UserName",
                ));
            }
            let password = uuid::Uuid::new_v4().simple().to_string();
            let hashes = vec![format!("{:x}", Sha256::digest(password.as_bytes()))];
            doc["Local"]["IamPassword"] = json!(password);
            doc["MinimumEngineVersion"] = json!("7.0");
            hashes
        }
        _ => {
            return Err(invalid(
                "Invalid authentication mode or password combination",
            ));
        }
    };
    if kind != "iam" {
        doc["Local"].as_object_mut().unwrap().remove("IamPassword");
    }
    doc["Authentication"] = if kind == "iam" {
        json!({"Type":"iam"})
    } else if kind == "password" {
        json!({"Type":"password","PasswordCount":hashes.len()})
    } else {
        json!({"Type":"no-password"})
    };
    doc["Local"]["PasswordHashes"] = json!(hashes);
    Ok(())
}
fn ids_raw(input: &Value, key: &str) -> Result<Vec<String>, Error> {
    members(input, key)?
        .into_values()
        .map(|v| required(&v, "Value").map(str::to_owned))
        .collect()
}
fn prepare_user(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let id = identifier(input, "UserId")?;
    let creating = action == "CreateUser";
    engine(input, creating)?;
    let mut doc = if creating {
        absent(db, ctx, "user", &id)?;
        if list(db, ctx, "user")?.len() >= 999 {
            return Err(Error::new(
                "UserQuotaExceeded",
                "At most 1000 users including default",
            ));
        }
        let username = required(input, "UserName")?;
        if username
            .chars()
            .any(|c| c.is_whitespace() || c.is_control())
            || matches!(username, CONTROL | REPLICATION | super::client::TOKEN_USER)
        {
            return Err(invalid("Invalid or reserved UserName"));
        }
        json!({"UserId":id,"UserName":username,"Engine":required(input,"Engine")?.to_ascii_lowercase(),"Status":"active","MinimumEngineVersion":"6.0","ARN":arn(ctx,"user",&id),"Tags":tags(input)?,"Local":{}})
    } else {
        let doc = load(db, ctx, "user", &id)?;
        if id == "default" {
            return Err(invalid("The built-in default user cannot be modified"));
        }
        active(db, ctx, "user", &doc)?;
        doc
    };
    if input.get("AccessString").is_some() && input.get("AppendAccessString").is_some() {
        return Err(Error::new(
            "InvalidParameterCombination",
            "AccessString and AppendAccessString are mutually exclusive",
        ));
    }
    if creating || input.get("AccessString").is_some() {
        doc["AccessString"] = json!(required(input, "AccessString")?);
    }
    if let Some(append) = text(input, "AppendAccessString") {
        doc["AccessString"] = json!(format!("{} {append}", required(&doc, "AccessString")?));
    }
    authentication(&mut doc, input, creating)?;
    rules(&doc)?;
    Ok(doc)
}
fn validate_group(
    db: &Connection,
    ctx: &Context,
    engine: &str,
    ids: &[String],
) -> Result<(), Error> {
    if ids.len() > 100 {
        return Err(invalid("At most 100 users per group"));
    }
    let mut names = BTreeSet::new();
    for id in ids {
        let user = load(db, ctx, "user", id)?;
        active(db, ctx, "user", &user)?;
        if !names.insert(required(&user, "UserName")?.to_owned()) {
            return Err(Error::new(
                "DuplicateUserName",
                "User names must be unique within a group",
            ));
        }
    }
    if engine == "redis" && !names.contains("default") {
        return Err(Error::new(
            "DefaultUserRequired",
            "A Redis user group requires a user named default",
        ));
    }
    Ok(())
}

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
    native: bool,
) -> Result<Value, Error> {
    match action {
        "DescribeUsers" | "DescribeUserGroups" => {
            let (kind, key) = if action == "DescribeUsers" {
                ("user", "User")
            } else {
                ("usergroup", "UserGroup")
            };
            let mut values = if let Some(id) = text(input, &format!("{key}Id")) {
                vec![load(db, ctx, kind, &id.to_lowercase())?]
            } else {
                let mut values = list(db, ctx, kind)?;
                if kind == "user" {
                    values.push(default_user(ctx));
                }
                values
            };
            if let Some(engine) = text(input, "Engine") {
                values
                    .retain(|v| text(v, "Engine").is_some_and(|v| v.eq_ignore_ascii_case(engine)));
            }
            let mut values = values
                .into_iter()
                .map(|v| project(db, ctx, kind, v))
                .collect::<Result<Vec<_>, _>>()?;
            for filter in members(input, "Filters")?.into_values() {
                let property = required(&filter, "Name")?;
                if kind != "user"
                    || !matches!(
                        property,
                        "UserId"
                            | "UserName"
                            | "Engine"
                            | "Status"
                            | "AccessString"
                            | "MinimumEngineVersion"
                            | "ARN"
                    )
                {
                    return Err(invalid("Invalid user filter name"));
                }
                let wanted = ids_raw(&filter, "Values")?;
                if wanted.is_empty() || wanted.iter().any(|v| v.trim().is_empty()) {
                    return Err(invalid("Filters require nonempty values"));
                }
                values.retain(|v| text(v, property).is_some_and(|s| wanted.iter().any(|v| v == s)));
            }
            values.sort_by_key(|v| {
                v[format!("{key}Id")]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned()
            });
            page(ctx, action, input, &format!("{key}s"), values)
        }
        "CreateUserGroup" | "ModifyUserGroup" | "DeleteUserGroup" => {
            let id = identifier(input, "UserGroupId")?;
            let creating = action == "CreateUserGroup";
            engine(input, creating)?;
            let mut doc = if creating {
                absent(db, ctx, "usergroup", &id)?;
                if list(db, ctx, "usergroup")?.len() >= 100 {
                    return Err(Error::new(
                        "UserGroupQuotaExceeded",
                        "At most 100 user groups",
                    ));
                }
                json!({"UserGroupId":id,"Engine":required(input,"Engine")?.to_ascii_lowercase(),"Status":"active","MinimumEngineVersion":"6.0","UserIds":ids(input,"UserIds")?,"ARN":arn(ctx,"usergroup",&id),"Tags":tags(input)?,"PendingChanges":{"UserIdsToAdd":[],"UserIdsToRemove":[]},"ServerlessCaches":[]})
            } else {
                let doc = load(db, ctx, "usergroup", &id)?;
                active(db, ctx, "usergroup", &doc)?;
                if !native && !related(db, ctx, &id)?.is_empty() {
                    return Err(Error::unsupported(
                        "In-use user groups require native dispatch",
                    ));
                }
                doc
            };
            if action == "DeleteUserGroup" {
                if !related(db, ctx, &id)?.is_empty() {
                    return Err(Error::new(
                        "InvalidUserGroupState",
                        "Disassociate the user group before deletion",
                    ));
                }
                remove(db, ctx, "usergroup", &id)?;
                doc["Status"] = json!("deleting");
                return project(db, ctx, "usergroup", doc);
            }
            if !creating {
                let mut users = strings(&doc, "UserIds");
                let remove = ids(input, "UserIdsToRemove")?;
                let add = ids(input, "UserIdsToAdd")?;
                if remove.iter().any(|id| !users.contains(id))
                    || add
                        .iter()
                        .any(|id| users.contains(id) || remove.contains(id))
                {
                    return Err(invalid(
                        "Added users must be new and removed users must belong to the group",
                    ));
                }
                users.retain(|id| !remove.contains(id));
                users.extend(add);
                doc["UserIds"] = json!(users);
            }
            validate_group(
                db,
                ctx,
                required(&doc, "Engine")?,
                &strings(&doc, "UserIds"),
            )?;
            for user in strings(&doc, "UserIds") {
                if doc["Engine"] == "redis" && load(db, ctx, "user", &user)?["Engine"] == "valkey" {
                    return Err(invalid("Redis user groups cannot contain Valkey users"));
                }
            }
            save(db, ctx, "usergroup", &id, &doc)?;
            mark(db, ctx, &id)?;
            project(db, ctx, "usergroup", doc)
        }
        "DeleteUser" => {
            let id = identifier(input, "UserId")?;
            let mut doc = load(db, ctx, "user", &id)?;
            if id == "default" {
                return Err(invalid("The built-in default user cannot be deleted"));
            }
            active(db, ctx, "user", &doc)?;
            let groups = user_groups(db, ctx, &id)?;
            if doc["UserName"] == "default" && !groups.is_empty() {
                return Err(Error::new(
                    "DefaultUserAssociatedToUserGroup",
                    "Replace the default user before deleting it",
                ));
            }
            doc["Local"]["DeletingGroups"] = json!(groups);
            let mut pending = false;
            for name in groups {
                let attached = !related(db, ctx, &name)?.is_empty();
                pending |= attached;
                if !native && attached {
                    return Err(Error::unsupported("In-use users require native dispatch"));
                }
                let mut group = load(db, ctx, "usergroup", &name)?;
                let mut users = strings(&group, "UserIds");
                users.retain(|v| v != &id);
                group["UserIds"] = json!(users);
                save(db, ctx, "usergroup", &name, &group)?;
                mark(db, ctx, &name)?;
            }
            doc["Status"] = json!("deleting");
            if pending {
                save(db, ctx, "user", &id, &doc)?;
            } else {
                remove(db, ctx, "user", &id)?;
            }
            project(db, ctx, "user", doc)
        }
        _ => Err(Error::unsupported(action)),
    }
}

pub(super) async fn dispatch(
    store: &Store,
    caches: &Caches,
    live: &mut HashMap<String, Child>,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let response = if matches!(action, "CreateUser" | "ModifyUser") {
        let doc = prepare_user(&*store.lock()?, ctx, action, input)?;
        if doc["Authentication"]["Type"] == "iam" && caches.identity.is_none() {
            return Err(Error::unsupported(
                "Bind Caches::with_identity to enable IAM authentication",
            ));
        }
        caches.validate_acl(&doc).await?;
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        let id = required(&doc, "UserId")?;
        save(&tx, ctx, "user", id, &doc)?;
        for group in user_groups(&tx, ctx, id)? {
            mark(&tx, ctx, &group)?;
        }
        let result = project(&tx, ctx, "user", doc)?;
        tx.commit()?;
        result
    } else {
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        let result = handle(&tx, ctx, action, input, true)?;
        tx.commit()?;
        result
    };
    if let Err(error) = super::replication::reconcile(store, caches, live).await {
        if error.code != "CacheRuntimeError" {
            return Err(error);
        }
        tracing::warn!(%error,"User permissions remain pending");
    }
    Ok(response)
}

// Redis validates command names, categories, selectors and rule ordering. This
// layer only protects password fields and applies managed-command restrictions.
pub(super) fn rules(user: &Value) -> Result<Vec<String>, Error> {
    let access = required(user, "AccessString")?;
    let mut result = vec!["reset".into()];
    let mut selector = String::new();
    for part in access.split_ascii_whitespace() {
        let rule = part.trim_start_matches('(').trim_end_matches(')');
        if matches!(rule, "nopass" | "resetpass") || rule.starts_with(['>', '<', '#', '!']) {
            return Err(invalid(
                "Passwords belong in authentication fields, not AccessString",
            ));
        }
        if !selector.is_empty() || part.starts_with('(') {
            if !selector.is_empty() {
                selector.push(' ');
            }
            selector.push_str(part);
            if selector.ends_with(')') {
                selector.pop();
                selector.push(' ');
                selector.push_str(RESTRICTED);
                selector.push(')');
                result.push(std::mem::take(&mut selector));
            }
        } else {
            result.push(part.to_owned());
        }
    }
    if !selector.is_empty() || result.len() == 1 {
        return Err(invalid("Invalid or empty AccessString"));
    }
    result.extend(RESTRICTED.split_whitespace().map(str::to_owned));
    result.push("resetpass".into());
    if user["Authentication"]["Type"] == "no-password" {
        result.push("nopass".into());
    } else {
        result.extend(
            strings(&user["Local"], "PasswordHashes")
                .into_iter()
                .map(|v| format!("#{v}")),
        );
    }
    Ok(result)
}

fn desired_users(
    db: &Connection,
    ctx: &Context,
    group: &Value,
    doc: &Value,
) -> Result<Vec<Value>, Error> {
    let groups = strings(group, "UserGroupIds");
    if groups.is_empty() {
        let mut default = default_user(ctx);
        if doc["AuthTokenEnabled"] != true {
            return Ok(vec![default]);
        }
        let mut authenticated = default.clone();
        authenticated["UserId"] = json!(super::client::TOKEN_USER);
        authenticated["UserName"] = json!(super::client::TOKEN_USER);
        authenticated["Authentication"] = json!({"Type":"password"});
        authenticated["Local"]["PasswordHashes"] = json!(
            super::auth::tokens(doc)
                .iter()
                .map(|token| format!("{:x}", Sha256::digest(token.as_bytes())))
                .collect::<Vec<_>>()
        );
        if doc["Local"]["AuthOptional"] != true {
            default["UserId"] = json!("__aws_mock_required");
            default["Authentication"] = authenticated["Authentication"].clone();
            default["Local"] = authenticated["Local"].clone();
        }
        return Ok(vec![default, authenticated]);
    }
    let users = load(db, ctx, "usergroup", &groups[0])?;
    let mut users = strings(&users, "UserIds")
        .iter()
        .map(|id| load(db, ctx, "user", id))
        .collect::<Result<Vec<_>, _>>()?;
    // Valkey groups may omit default. Explicitly disable the native default
    // identity both on startup and when removing it from an attached group.
    if !users.iter().any(|user| user["UserName"] == "default") {
        users.push(json!({"UserId":"__aws_mock_disabled_default","UserName":"default","AccessString":"off -@all","Authentication":{"Type":"password"},"Local":{}}));
    }
    Ok(users)
}
fn acl_line(name: &str, args: &[String]) -> String {
    format!(
        "user {} {}\n",
        json!(name),
        args.iter()
            .map(|v| json!(v).to_string())
            .collect::<Vec<_>>()
            .join(" ")
    )
}
pub(super) fn config(store: &Store, doc: &Value) -> Result<String, Error> {
    let Some(local) = doc["Local"].get("Rbac") else {
        return Ok(String::new());
    };
    let ctx = context(doc)?;
    let db = store.lock()?;
    let group = load(
        &db,
        &ctx,
        "replicationgroup",
        required(doc, "ReplicationGroupId")?,
    )?;
    let control = required(local, "ControlPassword")?;
    let replication = required(local, "ReplicationPassword")?;
    let mut config = acl_line(
        CONTROL,
        &[
            "on".into(),
            "~*".into(),
            "&*".into(),
            "+@all".into(),
            format!(">{control}"),
        ],
    );
    config.push_str(&acl_line(
        REPLICATION,
        &[
            "on".into(),
            "+ping".into(),
            "+psync".into(),
            "+sync".into(),
            "+replconf".into(),
            format!(">{replication}"),
        ],
    ));
    for user in desired_users(&db, &ctx, &group, doc)? {
        config.push_str(&acl_line(required(&user, "UserName")?, &rules(&user)?));
    }
    config.push_str(&format!(
        "masteruser {REPLICATION}\nmasterauth {}\n",
        json!(replication)
    ));
    Ok(config)
}
pub(super) fn prepare_nodes(group: &mut Value, clusters: &mut [Value]) {
    let password = clusters
        .first()
        .and_then(|doc| text(&doc["Local"]["Rbac"], "ReplicationPassword"))
        .map(str::to_owned)
        .unwrap_or_else(|| uuid::Uuid::new_v4().simple().to_string());
    for doc in clusters {
        if doc["Local"].get("Rbac").is_none() {
            doc["Local"]["Rbac"] = json!({"ControlPassword":uuid::Uuid::new_v4().simple().to_string(),"ReplicationPassword":password,"AppliedUsers":{"default":"default"}});
        }
    }
    group["Local"]["RbacUpdating"] = json!(true);
    group["Status"] = json!("modifying");
    group["NodeGroups"][0]["Status"] = json!("modifying");
}
fn association(db: &Connection, ctx: &Context, group: &Value, ids: &[String]) -> Result<(), Error> {
    if ids.len() > 1 {
        return Err(invalid("A replication group supports one user group"));
    }
    if !ids.is_empty() {
        if group["TransitEncryptionEnabled"] != true || group["TransitEncryptionMode"] != "required"
        {
            return Err(invalid("User groups require TLS mode required"));
        }
        let users = load(db, ctx, "usergroup", &ids[0])?;
        active(db, ctx, "usergroup", &users)?;
        if group["Engine"] == "redis" && users["Engine"] == "valkey" {
            return Err(invalid("Redis caches cannot use a Valkey user group"));
        }
    }
    Ok(())
}
pub(super) fn create(
    db: &Connection,
    ctx: &Context,
    group: &mut Value,
    clusters: &mut [Value],
    input: &Value,
) -> Result<(), Error> {
    let ids = ids(input, "UserGroupIds")?;
    if ids.is_empty() {
        return Ok(());
    }
    association(db, ctx, group, &ids)?;
    if group["AuthTokenEnabled"] == true {
        return Err(Error::new(
            "InvalidParameterCombination",
            "AUTH tokens and user groups are mutually exclusive",
        ));
    }
    group["UserGroupIds"] = json!(ids);
    prepare_nodes(group, clusters);
    group["Status"] = json!("creating");
    group["NodeGroups"][0]["Status"] = json!("creating");
    Ok(())
}
pub(super) fn modify(
    db: &Connection,
    ctx: &Context,
    group: &mut Value,
    clusters: &mut [Value],
    input: &Value,
) -> Result<(), Error> {
    let old = strings(group, "UserGroupIds");
    let add = ids(input, "UserGroupIdsToAdd")?;
    let remove = ids(input, "UserGroupIdsToRemove")?;
    let all = boolean(input, "RemoveUserGroups", false)?;
    let mut desired = old.clone();
    if all && (!add.is_empty() || !remove.is_empty()) {
        return Err(Error::new(
            "InvalidParameterCombination",
            "RemoveUserGroups cannot be combined with membership changes",
        ));
    }
    if remove.iter().any(|v| !old.contains(v))
        || add.iter().any(|v| old.contains(v) || remove.contains(v))
    {
        return Err(invalid("Invalid user group membership change"));
    }
    if all {
        desired.clear();
    } else {
        desired.retain(|v| !remove.contains(v));
        desired.extend(add);
    }
    association(db, ctx, group, &desired)?;
    let delete = text(input, "AuthTokenUpdateStrategy") == Some("DELETE");
    if !desired.is_empty()
        && (input.get("AuthToken").is_some() || group["AuthTokenEnabled"] == true && !delete)
    {
        return Err(Error::new(
            "InvalidParameterCombination",
            "Attaching a user group to an AUTH group requires AuthTokenUpdateStrategy=DELETE without AuthToken",
        ));
    }
    if delete && desired.is_empty() {
        return Err(Error::unsupported(
            "AUTH deletion requires RBAC user groups",
        ));
    }
    if old == desired && !delete {
        return Ok(());
    }
    group["UserGroupIds"] = json!(desired);
    group["Local"]["RbacPreviousGroups"] = json!(old);
    prepare_nodes(group, clusters);
    if delete {
        group["AuthTokenEnabled"] = json!(false);
        for doc in clusters {
            doc["AuthTokenEnabled"] = json!(false);
        }
        // Keep previous default-user credentials private until every native node
        // has installed its dedicated control and replication identities.
    }
    Ok(())
}
pub(super) async fn reconcile(
    store: &Store,
    caches: &Caches,
    live: &mut HashMap<String, Child>,
    group: &mut Value,
) -> Result<(), Error> {
    if group["Local"]["RbacUpdating"] != true {
        return Ok(());
    }
    let ctx = context(group)?;
    let mut docs = super::replication::cluster_names(group)?
        .iter()
        .map(|name| load(&*store.lock()?, &ctx, "cluster", name))
        .collect::<Result<Vec<_>, _>>()?;
    // Install private identities everywhere before changing replication or
    // restricting the old default user. These steps can safely resume.
    for doc in &mut docs {
        if caches.start(store, live, doc).await? {
            available(doc);
            save_cluster(store, doc)?;
        }
        if doc["Local"]["Rbac"]["Initialized"] != true {
            // Unmanaged caches previously exposed ACL administration. Remove
            // sessions that might have used either reserved identity before
            // these private credentials were installed.
            for name in [CONTROL, REPLICATION] {
                if acl_users(caches, doc).await?.iter().any(|v| v == name) {
                    command(
                        caches,
                        doc,
                        &["CLIENT".into(), "KILL".into(), "USER".into(), name.into()],
                    )
                    .await?;
                }
            }
        }
        for (name, password, permissions) in [
            (CONTROL, "ControlPassword", vec!["~*", "&*", "+@all"]),
            (
                REPLICATION,
                "ReplicationPassword",
                vec!["+ping", "+psync", "+sync", "+replconf"],
            ),
        ] {
            let mut args = vec![
                "ACL".into(),
                "SETUSER".into(),
                name.into(),
                "reset".into(),
                "on".into(),
                format!(">{}", required(&doc["Local"]["Rbac"], password)?),
            ];
            args.extend(permissions.into_iter().map(str::to_owned));
            command(caches, doc, &args).await?;
        }
        doc["Local"]["Rbac"]["Initialized"] = json!(true);
        save_cluster(store, doc)?;
    }
    for doc in &docs {
        command(
            caches,
            doc,
            &[
                "CONFIG".into(),
                "SET".into(),
                "masteruser".into(),
                REPLICATION.into(),
                "masterauth".into(),
                required(&doc["Local"]["Rbac"], "ReplicationPassword")?.into(),
            ],
        )
        .await?;
    }
    for doc in &mut docs {
        let users = desired_users(&*store.lock()?, &ctx, group, doc)?;
        let mut applied: BTreeMap<String, String> =
            serde_json::from_value(doc["Local"]["Rbac"]["AppliedUsers"].clone())?;
        let desired = users
            .iter()
            .map(|u| {
                Ok((
                    required(u, "UserName")?.to_owned(),
                    required(u, "UserId")?.to_owned(),
                ))
            })
            .collect::<Result<BTreeMap<_, _>, Error>>()?;
        let mut close_default = false;
        for username in acl_users(caches, doc).await? {
            if matches!(username.as_str(), CONTROL | REPLICATION) {
                continue;
            }
            if !desired.contains_key(&username) || applied.get(&username) != desired.get(&username)
            {
                if username == "default" {
                    close_default = true;
                } else {
                    command(caches, doc, &["ACL".into(), "DELUSER".into(), username]).await?;
                }
            }
        }
        for user in &users {
            let mut args = vec![
                "ACL".into(),
                "SETUSER".into(),
                required(user, "UserName")?.into(),
            ];
            args.extend(rules(user)?);
            command(caches, doc, &args).await?;
        }
        // Set the new default ACL before closing old sessions so a connection
        // cannot acquire anonymous permissions between those two operations.
        if close_default {
            command(
                caches,
                doc,
                &[
                    "CLIENT".into(),
                    "KILL".into(),
                    "USER".into(),
                    "default".into(),
                ],
            )
            .await?;
        }
        applied = desired;
        doc["Local"]["Rbac"]["AppliedUsers"] = json!(applied);
        let had_auth_update = doc["Local"].get("PreviousAuthTokens").is_some();
        doc["Local"]
            .as_object_mut()
            .expect("local")
            .remove("PreviousAuthTokens");
        if doc["AuthTokenEnabled"] != true {
            for key in ["AuthToken", "AuthTokens", "AuthOptional"] {
                doc["Local"].as_object_mut().expect("local").remove(key);
            }
        } else if had_auth_update {
            doc["AuthTokenLastModifiedDate"] = json!(chrono::Utc::now().to_rfc3339());
        }
        if doc["AuthTokenEnabled"] == true && !doc["AuthTokenLastModifiedDate"].is_null() {
            group["AuthTokenLastModifiedDate"] = doc["AuthTokenLastModifiedDate"].clone();
        }
        super::transport::bind(caches, doc).await?;
        save_cluster(store, doc)?;
    }
    // Force legacy default-user replication links to reconnect using the new
    // private user, while retaining application sessions for ordinary updates.
    for doc in &docs {
        let connections = command(
            caches,
            doc,
            &[
                "CLIENT".into(),
                "LIST".into(),
                "TYPE".into(),
                "replica".into(),
            ],
        )
        .await?;
        for line in String::from_utf8_lossy(&connections).lines() {
            let fields = line
                .split_whitespace()
                .filter_map(|v| v.split_once('='))
                .collect::<BTreeMap<_, _>>();
            if fields.get("user") == Some(&"default")
                && let Some(id) = fields.get("id")
            {
                command(
                    caches,
                    doc,
                    &["CLIENT".into(), "KILL".into(), "ID".into(), (*id).into()],
                )
                .await?;
            }
        }
    }
    for doc in &docs {
        if !super::cluster::is_primary(group, doc) {
            super::replication::wait_synced(caches, doc).await?;
        }
    }
    let local = group["Local"].as_object_mut().expect("local");
    local.remove("RbacUpdating");
    local.remove("RbacPreviousGroups");
    save(
        &*store.lock()?,
        &ctx,
        "replicationgroup",
        required(group, "ReplicationGroupId")?,
        group,
    )?;
    Ok(())
}

// Do not report a user as deleted while a stalled native node can still accept
// its credentials. A restart applies group membership before clearing tombstones.
pub(super) fn finish_deletions(store: &Store) -> Result<(), Error> {
    let mut db = store.lock()?;
    let docs = {
        let mut statement=db.prepare("SELECT document FROM elasticache_resources WHERE kind='user' AND json_extract(document,'$.Status')='deleting'")?;
        statement
            .query_map([], |row| row.get::<_, String>(0))?
            .map(|row| Ok(serde_json::from_str::<Value>(&row?)?))
            .collect::<Result<Vec<_>, Error>>()?
    };
    let tx = db.transaction()?;
    for doc in docs {
        let ctx = context(&doc)?;
        let mut pending = false;
        for id in strings(&doc["Local"], "DeletingGroups") {
            pending |= related(&tx, &ctx, &id)?
                .iter()
                .any(|g| g["Local"]["RbacUpdating"] == true);
        }
        if !pending {
            remove(&tx, &ctx, "user", required(&doc, "UserId")?)?;
        }
    }
    tx.commit()?;
    Ok(())
}

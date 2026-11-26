use super::*;

pub(super) fn handles(action: &str) -> bool {
    matches!(
        action,
        "CreateGroup"
            | "UpdateGroup"
            | "GetGroup"
            | "DeleteGroup"
            | "ListGroups"
            | "AdminAddUserToGroup"
            | "AdminRemoveUserFromGroup"
            | "AdminListGroupsForUser"
            | "ListUsersInGroup"
    )
}
pub(super) fn control(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let pool_id = required(input, "UserPoolId")?;
    let pool = load(db, ctx, "pool", pool_id)?;
    let pagination = json!({"MaxResults":input.get("Limit").cloned().unwrap_or(json!(60)),"NextToken":input["NextToken"]});
    if action == "ListGroups" {
        return page(
            list(db, ctx, "group", Some(pool_id))?,
            &pagination,
            "Groups",
        );
    }
    if action == "AdminListGroupsForUser" {
        let (id, _) = users::find(db, ctx, &pool, required(input, "Username")?)?;
        return page(for_user(db, ctx, pool_id, &id)?, &pagination, "Groups");
    }
    let name = required(input, "GroupName")?;
    if name.chars().count() > 128 || name.chars().any(|c| c.is_whitespace() || c.is_control()) {
        return Err(invalid("Invalid group name"));
    }
    let id = format!("{pool_id}/{name}");
    let mut group = if action == "CreateGroup" {
        match load(db, ctx, "group", &id) {
            Ok(_) => return Err(Error::new("GroupExistsException", "Group already exists")),
            Err(error) if error.code == "ResourceNotFoundException" => {}
            Err(error) => return Err(error),
        }
        json!({"GroupName":name,"UserPoolId":pool_id,"CreationDate":now()})
    } else {
        load(db, ctx, "group", &id)?
    };
    match action {
        "GetGroup" => Ok(json!({"Group":group})),
        "CreateGroup" | "UpdateGroup" => {
            if let Some(value) = input.get("Description")
                && value.as_str().is_none_or(|s| s.chars().count() > 2048)
            {
                return Err(invalid("Description must contain at most 2048 characters"));
            }
            if let Some(value) = input.get("Precedence")
                && value.as_u64().is_none_or(|v| v > i32::MAX as u64)
            {
                return Err(invalid("Precedence must be a nonnegative 32-bit integer"));
            }
            if let Some(value) = input.get("RoleArn") {
                let role = value
                    .as_str()
                    .ok_or_else(|| invalid("RoleArn must be a string"))?;
                let parts = role.splitn(6, ':').collect::<Vec<_>>();
                if parts.len() != 6
                    || parts[0] != "arn"
                    || !matches!(parts[1], "aws" | "aws-cn" | "aws-us-gov")
                    || parts[2] != "iam"
                    || !parts[3].is_empty()
                    || parts[4].len() != 12
                    || !parts[4].bytes().all(|b| b.is_ascii_digit())
                    || !parts[5].starts_with("role/")
                    || parts[5].len() <= 5
                    || role.chars().any(char::is_whitespace)
                {
                    return Err(invalid("RoleArn must name an IAM role"));
                }
            }
            copy(input, &mut group, &["Description", "RoleArn", "Precedence"]);
            group["LastModifiedDate"] = json!(now());
            save(db, ctx, "group", &id, pool_id, &group)?;
            Ok(json!({"Group":group}))
        }
        "DeleteGroup" => {
            db.execute(
                "DELETE FROM cognito_group_users WHERE pool_id=?1 AND group_name=?2",
                params![pool_id, name],
            )?;
            db.execute("DELETE FROM cognito_resources WHERE account=?1 AND region=?2 AND kind='group' AND id=?3",params![ctx.account,ctx.region,id])?;
            Ok(json!({}))
        }
        "AdminAddUserToGroup" | "AdminRemoveUserFromGroup" => {
            let (user, _) = users::find(db, ctx, &pool, required(input, "Username")?)?;
            if action == "AdminAddUserToGroup" {
                db.execute("INSERT INTO cognito_group_users(pool_id,group_name,user_id) VALUES (?1,?2,?3) ON CONFLICT DO NOTHING",params![pool_id,name,user])?;
            } else {
                db.execute("DELETE FROM cognito_group_users WHERE pool_id=?1 AND group_name=?2 AND user_id=?3",params![pool_id,name,user])?;
            }
            Ok(json!({}))
        }
        "ListUsersInGroup" => {
            let mut statement = db.prepare("SELECT r.document FROM cognito_resources r JOIN cognito_group_users m ON m.user_id=r.id AND m.pool_id=r.pool_id WHERE r.account=?1 AND r.region=?2 AND r.kind='user' AND m.pool_id=?3 AND m.group_name=?4 ORDER BY r.id")?;
            let rows = statement
                .query_map(params![ctx.account, ctx.region, pool_id, name], |r| {
                    r.get::<_, String>(0)
                })?
                .collect::<Result<Vec<_>, _>>()?;
            let users = rows
                .into_iter()
                .map(|row| serde_json::from_str(&row).map_err(Error::from))
                .collect::<Result<Vec<_>, _>>()?;
            page(users, &pagination, "Users")
        }
        _ => Err(Error::unsupported(action)),
    }
}
pub(super) fn for_user(
    db: &Connection,
    ctx: &Context,
    pool: &str,
    user: &str,
) -> Result<Vec<Value>, Error> {
    let mut statement = db.prepare("SELECT r.document FROM cognito_resources r JOIN cognito_group_users m ON m.group_name=json_extract(r.document,'$.GroupName') AND m.pool_id=r.pool_id WHERE r.account=?1 AND r.region=?2 AND r.kind='group' AND m.pool_id=?3 AND m.user_id=?4 ORDER BY r.id")?;
    let rows = statement
        .query_map(params![ctx.account, ctx.region, pool, user], |r| {
            r.get::<_, String>(0)
        })?
        .collect::<Result<Vec<_>, _>>()?;
    rows.into_iter()
        .map(|row| serde_json::from_str(&row).map_err(Error::from))
        .collect()
}
pub(super) fn token_claims(
    db: &Connection,
    ctx: &Context,
    pool: &str,
    user: &str,
    access: &mut Value,
    identity: &mut Value,
) -> Result<(), Error> {
    let mut groups = for_user(db, ctx, pool, user)?;
    groups.sort_by_key(|group| group["Precedence"].as_u64().unwrap_or(u64::MAX));
    if groups.is_empty() {
        return Ok(());
    }
    let names = json!(
        groups
            .iter()
            .map(|group| group["GroupName"].clone())
            .collect::<Vec<_>>()
    );
    access["cognito:groups"] = names.clone();
    identity["cognito:groups"] = names;
    let granting = groups
        .iter()
        .filter(|group| group["RoleArn"].is_string())
        .collect::<Vec<_>>();
    let mut roles = Vec::new();
    for group in &granting {
        if !roles.contains(&group["RoleArn"]) {
            roles.push(group["RoleArn"].clone());
        }
    }
    if !roles.is_empty() {
        identity["cognito:roles"] = json!(roles);
    }
    if let Some(best) = granting.first()
        && granting
            .iter()
            .take_while(|group| group["Precedence"] == best["Precedence"])
            .all(|group| group["RoleArn"] == best["RoleArn"])
    {
        identity["cognito:preferred_role"] = best["RoleArn"].clone();
    }
    Ok(())
}

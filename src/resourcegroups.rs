//! Service-configured capacity pools, with EC2-owned reservation validation.
use crate::{Context, Error, Store, discovery::Discovery};
use axum::{
    body::Bytes,
    http::{HeaderMap, Method, Uri},
    response::{IntoResponse, Response},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};

mod query;
mod settings;
mod events;
pub use events::tick;

const RESOURCE: &str = "AWS::EC2::CapacityReservation";
const POOL: &str = "AWS::EC2::CapacityReservationPool";
const GENERIC: &str = "AWS::ResourceGroups::Generic";

pub(crate) fn migrate(db: &Connection) -> Result<(), Error> {
    db.execute_batch("CREATE TABLE IF NOT EXISTS resource_groups(account TEXT NOT NULL,region TEXT NOT NULL,name TEXT NOT NULL,generation TEXT NOT NULL UNIQUE,document TEXT NOT NULL,PRIMARY KEY(account,region,name));
        CREATE TABLE IF NOT EXISTS resource_group_settings(account TEXT NOT NULL,region TEXT NOT NULL,status TEXT NOT NULL,PRIMARY KEY(account,region));
        CREATE INDEX IF NOT EXISTS resource_group_active_settings ON resource_group_settings(status,account,region);
        CREATE TEMP TABLE resource_group_pages(token TEXT PRIMARY KEY,generation TEXT NOT NULL,filter TEXT NOT NULL,remaining TEXT NOT NULL,last_read INTEGER NOT NULL,ordinal INTEGER NOT NULL);")?;
    Ok(())
}
fn bad(message: impl Into<String>) -> Error {
    Error::new("BadRequestException", message)
}
fn text<'a>(input: &'a Value, field: &str) -> Result<&'a str, Error> {
    input[field]
        .as_str()
        .ok_or_else(|| bad(format!("{field} must be a string")))
}
fn valid_name(name: &str) -> bool {
    (1..=300).contains(&name.len())
        && name
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"_.-".contains(&c))
}
fn arn(ctx: &Context, name: &str) -> String {
    format!(
        "arn:{}:resource-groups:{}:{}:group/{name}",
        ctx.partition(),
        ctx.region,
        ctx.account
    )
}
fn selected(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    if input.get("Group").is_some() && input.get("GroupName").is_some() {
        return Err(bad("Specify Group or GroupName, not both"));
    }
    let group = text(
        input,
        if input.get("Group").is_some() {
            "Group"
        } else {
            "GroupName"
        },
    )?;
    let name = if group.starts_with("arn:") {
        group
            .strip_prefix(&arn(ctx, ""))
            .ok_or_else(|| bad("The group must belong to the calling account and region"))?
    } else {
        group
    };
    if !valid_name(name) {
        return Err(bad("Invalid resource group name"));
    }
    let doc: Option<String> = db
        .query_row(
            "SELECT document FROM resource_groups WHERE account=?1 AND region=?2 AND name=?3",
            params![ctx.account, ctx.region, name],
            |r| r.get(0),
        )
        .optional()?;
    let doc: Value = serde_json::from_str(&doc.ok_or_else(|| {
        let mut e = Error::new("NotFoundException", "The resource group was not found");
        e.status = axum::http::StatusCode::NOT_FOUND;
        e
    })?)?;
    if doc["Group"]["GroupArn"] != arn(ctx, name) {
        return Err(Error::internal("Stored group identity is inconsistent"));
    }
    Ok(doc)
}
/// Reverse lookup for EC2. Only explicitly grouped reservations have pool membership.
pub fn reservation_groups(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let reservation = text(input, "ReservationArn")?;
    reservation_id(ctx, reservation).map_err(bad)?;
    let after = input["After"].as_str().unwrap_or("");
    let limit = input["Limit"].as_i64().filter(|n| (1..=1000).contains(n))
        .ok_or_else(|| bad("Invalid page size"))?;
    let mut statement = db.prepare(
        "SELECT name FROM resource_groups WHERE account=?1 AND region=?2 AND name>?3
         AND EXISTS (SELECT 1 FROM json_each(document,'$.members') WHERE value=?4)
         ORDER BY name LIMIT ?5",
    )?;
    let mut names = statement.query_map(params![ctx.account,ctx.region,after,reservation,limit+1],
        |row| row.get::<_,String>(0))?.collect::<Result<Vec<_>,_>>()?;
    let mut result = json!({});
    if names.len() > limit as usize {
        names.pop();
        result["After"] = json!(names.last());
    }
    result["Groups"] = names.iter().map(|name| json!({"groupArn":arn(ctx,name),"ownerId":ctx.account})).collect();
    Ok(result)
}

/// Read the current pool inside an EC2 admission transaction.
pub fn members(db: &Connection, ctx: &Context, group: &str) -> Result<Vec<String>, Error> {
    if !group.starts_with("arn:") {
        return Err(bad("A capacity reservation group ARN is required"));
    }
    let doc = selected(db, ctx, &json!({"Group":group}))?;
    if doc.get("ResourceQuery").is_some() {
        return Err(bad("A capacity reservation pool is required"));
    }
    Ok(doc["members"]
        .as_array()
        .expect("members")
        .iter()
        .map(|m| m.as_str().expect("member ARN").to_owned())
        .collect())
}
#[cfg(feature = "ssm")]
pub(crate) fn tagged_targets(db: &Connection, ctx: &Context, kind: &str, filters: Vec<Value>) -> Result<Vec<Value>, Error> {
    query::local_search(db, ctx, &json!({"ResourceTypeFilters":[kind],"TagFilters":filters}))
}

/// Resolve native local query membership inside an SSM transaction.
#[cfg(feature = "ssm")]
pub(crate) fn maintenance_targets(
    db: &Connection,
    ctx: &Context,
    group: &str,
    filters: &[&str],
) -> Result<Vec<Value>, Error> {
    let doc = selected(db, ctx, &json!({"Group":group}))?;
    let query = doc.get("ResourceQuery").ok_or_else(|| {
        Error::unsupported("SSM targets require a tag-query resource group")
    })?;
    let mut query = query::parse(query)?;
    // Narrow the owning services before reading tags, especially for AllSupported groups.
    if !filters.is_empty() {
        let types = query["ResourceTypeFilters"].as_array_mut().expect("parsed types");
        if types.iter().any(|v| v == "AWS::AllSupported") {
            query["ResourceTypeFilters"] = json!(filters);
        } else {
            types.retain(|t| filters.iter().any(|f| t == *f));
        }
    }
    query::local_search(db, ctx, &query)
}

fn save(db: &Connection, ctx: &Context, doc: &Value) -> Result<(), Error> {
    db.execute(
        "UPDATE resource_groups SET document=?4 WHERE account=?1 AND region=?2 AND name=?3",
        params![
            ctx.account,
            ctx.region,
            text(&doc["Group"], "Name")?,
            doc.to_string()
        ],
    )?;
    Ok(())
}
fn configuration(input: &Value) -> Result<Value, Error> {
    let items = input
        .as_array()
        .filter(|v| v.len() == 2)
        .ok_or_else(|| bad("A capacity reservation pool Configuration is required"))?;
    let mut found = std::collections::HashSet::new();
    for item in items {
        let kind = text(item, "Type")?;
        if !found.insert(kind) {
            return Err(bad("Configuration types must be distinct"));
        }
        match kind {
            POOL if item.get("Parameters").is_none()
                || item["Parameters"].as_array().is_some_and(Vec::is_empty) => {}
            GENERIC => {
                let parameters = item["Parameters"]
                    .as_array()
                    .filter(|v| v.len() == 1)
                    .ok_or_else(|| bad("The allowed-resource-types parameter is required"))?;
                if parameters[0]["Name"] != "allowed-resource-types"
                    || parameters[0]["Values"] != json!([RESOURCE])
                {
                    return Err(bad("Only CapacityReservation resources are supported"));
                }
            }
            _ => {
                return Err(bad(
                    "Only capacity reservation pool configurations are supported",
                ));
            }
        }
    }
    Ok(
        json!([{"Type":POOL},{"Type":GENERIC,"Parameters":[{"Name":"allowed-resource-types","Values":[RESOURCE]}]}]),
    )
}
fn tags(input: Option<&Value>) -> Result<Value, Error> {
    let Some(input) = input else {
        return Ok(json!({}));
    };
    let values = input
        .as_object()
        .filter(|v| v.len() <= 50)
        .ok_or_else(|| bad("Tags must contain at most 50 entries"))?;
    let pattern = regex::Regex::new(r"^[\p{L}\p{Z}\p{N}_.:/=+\-@]*$").expect("tag pattern");
    for (key, value) in values {
        let value = value
            .as_str()
            .ok_or_else(|| bad("Tag values must be strings"))?;
        if !(1..=128).contains(&key.chars().count())
            || value.chars().count() > 256
            || !pattern.is_match(key)
            || !pattern.is_match(value)
        {
            return Err(bad("Invalid tag key or value"));
        }
    }
    Ok(input.clone())
}
fn create(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let name = text(input, "Name")?;
    if !valid_name(name) || name.to_ascii_lowercase().starts_with("aws") {
        return Err(bad("Invalid or reserved group name"));
    }
    for field in ["Criticality", "Owner", "DisplayName"] {
        if input.get(field).is_some() {
            return Err(bad("Unsupported parameter for this operation"));
        }
    }
    let resource_query = input.get("ResourceQuery");
    if resource_query.is_some() && input.get("Configuration").is_some() {
        return Err(bad("Specify ResourceQuery or Configuration, not both"));
    }
    let configuration = if let Some(query) = resource_query {
        query::parse(query)?;
        None
    } else {
        Some(configuration(&input["Configuration"])?)
    };
    let tags = tags(input.get("Tags"))?;
    let mut group = json!({"Name":name,"GroupArn":arn(ctx,name)});
    if input.get("Description").is_some() {
        let description = text(input, "Description")?;
        if description.chars().count() > 1024
            || !description
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c.is_ascii_whitespace() || "_.-".contains(c))
        {
            return Err(bad("Invalid description"));
        }
        group["Description"] = json!(description);
    }
    if db.query_row(
        "SELECT EXISTS(SELECT 1 FROM resource_groups WHERE account=?1 AND region=?2 AND name=?3)",
        params![ctx.account, ctx.region, name],
        |r| r.get::<_, bool>(0),
    )? {
        return Err(bad("A resource group with this name already exists"));
    }
    let generation = uuid::Uuid::new_v4().to_string();
    let mut response = json!({"Group":group,"Tags":tags});
    if let Some(configuration) = configuration {
        response["GroupConfiguration"] =
            json!({"Configuration":configuration,"Status":"UPDATE_COMPLETE"});
    }
    if let Some(query) = resource_query {
        response["ResourceQuery"] = query.clone();
    }
    let mut doc = response.clone();
    doc["generation"] = json!(generation);
    doc["members"] = json!([]);
    doc["ec2Owner"] = json!(if cfg!(feature = "ec2") {
        "local"
    } else {
        "remote"
    });
    db.execute("INSERT INTO resource_groups(account,region,name,generation,document) VALUES(?1,?2,?3,?4,?5)",params![ctx.account,ctx.region,name,generation,doc.to_string()])?;
    events::state(db, ctx, None, &mut doc, "create")?;
    save(db, ctx, &doc)?;
    Ok(response)
}
fn filter(input: &Value) -> Result<Value, Error> {
    let Some(filters) = input.get("Filters") else {
        return Ok(json!([]));
    };
    let filters = filters
        .as_array()
        .ok_or_else(|| bad("Filters must be a list"))?;
    if filters.is_empty() {
        return Ok(json!([]));
    }
    if filters.len() != 1 || filters[0]["Name"] != "resource-type" {
        return Err(bad("Only one resource-type filter is supported"));
    }
    if !filters[0]["Values"]
        .as_array()
        .is_some_and(|v| (1..=5).contains(&v.len()) && v.iter().all(|v| v == RESOURCE))
    {
        return Err(bad("Invalid resource-type filter"));
    }
    Ok(json!([RESOURCE]))
}
fn list(db: &Connection, doc: &Value, input: &Value) -> Result<Value, Error> {
    let max = input
        .get("MaxResults")
        .map(|v| {
            v.as_u64()
                .filter(|n| (1..=50).contains(n))
                .ok_or_else(|| bad("MaxResults must be between 1 and 50"))
        })
        .transpose()?
        .unwrap_or(50) as usize;
    let filter = filter(input)?.to_string();
    let generation = text(doc, "generation")?;
    let now = chrono::Utc::now().timestamp_millis();
    db.execute(
        "DELETE FROM resource_group_pages WHERE last_read<=?1",
        [now - 900_000],
    )?;
    let ordinal: i64 = db.query_row(
        "SELECT COALESCE(MAX(ordinal),0)+1 FROM resource_group_pages",
        [],
        |r| r.get(0),
    )?;
    let members = doc["members"].as_array().expect("stored members");
    let selected = if input.get("NextToken").is_some() {
        let token = text(input, "NextToken")?;
        let row: Option<(String, String, String)> = db
            .query_row(
                "SELECT generation,filter,remaining FROM resource_group_pages WHERE token=?1",
                [token],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()?;
        let (owner, scope, remaining) =
            row.ok_or_else(|| bad("NextToken is invalid or expired"))?;
        if owner != generation || scope != filter {
            return Err(bad("NextToken does not match the group and filter"));
        }
        db.execute(
            "UPDATE resource_group_pages SET last_read=?2,ordinal=?3 WHERE token=?1",
            params![token, now, ordinal],
        )?;
        serde_json::from_str::<Vec<Value>>(&remaining)?
            .into_iter()
            .filter(|m| members.contains(m))
            .collect::<Vec<_>>()
    } else {
        members.clone()
    };
    let identifiers: Vec<_> = selected
        .iter()
        .take(max)
        .map(|m| json!({"ResourceArn":m,"ResourceType":RESOURCE}))
        .collect();
    let mut result = json!({"ResourceIdentifiers":identifiers,"Resources":identifiers.iter().map(|id|json!({"Identifier":id})).collect::<Vec<_>>()});
    if selected.len() > max {
        db.execute("DELETE FROM resource_group_pages WHERE token IN (SELECT token FROM resource_group_pages ORDER BY ordinal DESC LIMIT -1 OFFSET 255)",[])?;
        let token = STANDARD.encode(uuid::Uuid::new_v4().to_string());
        db.execute("INSERT INTO resource_group_pages(token,generation,filter,remaining,last_read,ordinal) VALUES(?1,?2,?3,?4,?5,?6)",params![token,generation,filter,json!(&selected[max..]).to_string(),now,ordinal+1])?;
        result["NextToken"] = json!(token);
    }
    Ok(result)
}
fn resource_arns(input: &Value) -> Result<Vec<String>, Error> {
    let rows = input["ResourceArns"]
        .as_array()
        .filter(|v| (1..=10).contains(&v.len()))
        .ok_or_else(|| bad("ResourceArns must contain one to ten ARNs"))?;
    let pattern = regex::Regex::new(
        r"^arn:aws(-[a-z]+)*:[a-z0-9-]*:([a-z]{2}(-[a-z]+)+-[0-9])?:([0-9]{12})?:.+$",
    )
    .expect("ARN pattern");
    let mut result = Vec::new();
    for row in rows {
        let value = row
            .as_str()
            .filter(|s| s.len() <= 2048 && pattern.is_match(s))
            .ok_or_else(|| bad("ResourceArns must contain valid resource ARNs"))?;
        if !result.iter().any(|s| s == value) {
            result.push(value.to_owned());
        }
    }
    Ok(result)
}
fn reservation_id<'a>(ctx: &Context, arn: &'a str) -> Result<&'a str, &'static str> {
    let parts: Vec<_> = arn.splitn(6, ':').collect();
    if parts.len() != 6
        || parts[1] != ctx.partition()
        || parts[2] != "ec2"
        || !parts[5].starts_with("capacity-reservation/")
    {
        return Err("ResourceArnValidationException");
    }
    if parts[3] != ctx.region {
        return Err("ValidationException");
    }
    let id = &parts[5]["capacity-reservation/".len()..];
    if parts[4] != ctx.account
        || !id.strip_prefix("cr-").is_some_and(|v| {
            v.len() == 17
                && v.bytes()
                    .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
        })
    {
        return Err("ResourceGroupsValidationException");
    }
    Ok(id)
}
async fn active(
    store: &Store,
    ctx: &Context,
    owner: &str,
    id: &str,
    arn: &str,
    discovery: Option<&Discovery>,
) -> Result<bool, Error> {
    if owner == "local" {
        #[cfg(feature = "ec2")]
        {
            let db = store.lock()?;
            let document:Option<String>=db.query_row("SELECT document FROM ec2_resources WHERE account=?1 AND region=?2 AND kind='capacity-reservation' AND id=?3",params![ctx.account,ctx.region,id],|r|r.get(0)).optional()?;
            let Some(document) = document else {
                return Ok(false);
            };
            let r: Value = serde_json::from_str(&document)?;
            if r["capacityReservationArn"] != arn || r["ownerId"] != ctx.account {
                return Err(Error::internal(
                    "Reservation lookup returned an inconsistent identity",
                ));
            }
            let now = chrono::Utc::now();
            let date = |field: &str| {
                r[field]
                    .as_str()
                    .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
            };
            return Ok((r["state"] == "active"
                || r["state"] == "scheduled" && date("startDate").is_some_and(|d| d <= now))
                && !date("endDate").is_some_and(|d| d <= now));
        }
        #[cfg(not(feature = "ec2"))]
        return Err(Error::new(
            "ServiceDisabled",
            "This group requires its original local EC2 module",
        ));
    }
    let _ = store;
    let discovery = discovery
        .ok_or_else(|| Error::new("ServiceDisabled", "EC2 service discovery is required"))?;
    let response = discovery
        .query(
            ctx,
            "ec2",
            &[
                ("Action", "DescribeCapacityReservations"),
                ("Version", "2016-11-15"),
                ("CapacityReservationId.1", id),
            ],
        )
        .await;
    let response = match response {
        Err(e) if e.code == "InvalidCapacityReservationId.NotFound" => return Ok(false),
        r => r?,
    };
    let xml = roxmltree::Document::parse(&response).map_err(|e| Error::internal(e.to_string()))?;
    let set = xml
        .descendants()
        .find(|n| n.has_tag_name("capacityReservationSet"))
        .ok_or_else(|| Error::internal("Missing reservation response"))?;
    let rows: Vec<_> = set.children().filter(|n| n.has_tag_name("item")).collect();
    if rows.len() != 1 {
        return Err(Error::internal(
            "Reservation lookup returned an inconsistent identity",
        ));
    }
    let field = |key| {
        rows[0]
            .children()
            .find(|n| n.has_tag_name(key))
            .and_then(|n| n.text())
    };
    if field("capacityReservationArn") != Some(arn)
        || field("ownerId") != Some(ctx.account.as_str())
    {
        return Err(Error::internal(
            "Reservation lookup returned an inconsistent identity",
        ));
    }
    Ok(field("state") == Some("active"))
}
/// Calls to EC2 complete outside the group transaction; generation checks fence deletion/recreation.
pub async fn handle(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
    discovery: Option<&Discovery>,
) -> Result<Value, Error> {
    if !input.is_object() {
        return Err(bad("A JSON object is required"));
    }
    if action == "SearchResources" || action == "ListGroupResources" {
        let doc = if action == "ListGroupResources" {
            Some(selected(&*store.lock()?, ctx, input)?)
        } else {
            None
        };
        let resource_query = if let Some(doc) = &doc {
            doc.get("ResourceQuery")
        } else {
            Some(&input["ResourceQuery"])
        };
        if let Some(resource_query) = resource_query {
            let parsed = query::parse(resource_query)?;
            let mut rows = query::search(store, ctx, &parsed, discovery).await?;
            if let Some(filters) = input.get("Filters") {
                let filters = filters
                    .as_array()
                    .ok_or_else(|| bad("Filters must be an array"))?;
                for filter in filters {
                    if filter["Name"] != "resource-type"
                        || !filter["Values"]
                            .as_array()
                            .is_some_and(|v| !v.is_empty() && v.iter().all(Value::is_string))
                    {
                        return Err(bad("Invalid resource-type filter"));
                    }
                    rows.retain(|r| {
                        filter["Values"]
                            .as_array()
                            .unwrap()
                            .contains(&r["ResourceType"])
                    });
                }
            }
            let mut db = store.lock()?;
            let tx = db.transaction()?;
            if let Some(original) = &doc {
                let current = selected(&tx, ctx, input)?;
                if current["generation"] != original["generation"]
                    || current["ResourceQuery"] != original["ResourceQuery"]
                {
                    return Err(bad("Group query changed during lookup"));
                }
            }
            let scope = json!([
                action,
                doc.as_ref().map(|d| &d["generation"]),
                parsed,
                input.get("Filters")
            ])
            .to_string();
            let mut result = query::response(
                query::page(&tx, ctx, &scope, input, rows)?,
                "ResourceIdentifiers",
            );
            if action == "ListGroupResources" {
                result["Resources"] = json!(
                    result["ResourceIdentifiers"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|id| json!({"Identifier":id}))
                        .collect::<Vec<_>>()
                );
            }
            result["QueryErrors"] = json!([]);
            tx.commit()?;
            return Ok(result);
        }
    }
    if action == "GroupResources" {
        text(input, "Group")?;
        let arns = resource_arns(input)?;
        let original = selected(&*store.lock()?, ctx, input)?;
        if original.get("ResourceQuery").is_some() {
            return Err(bad("Query group membership is managed by resource tags"));
        }
        let mut succeeded = Vec::new();
        let mut failed = Vec::new();
        for arn in arns {
            let failure = match reservation_id(ctx, &arn) {
                Err(code) => Some(code),
                Ok(id) => {
                    if active(
                        store,
                        ctx,
                        text(&original, "ec2Owner")?,
                        id,
                        &arn,
                        discovery,
                    )
                    .await?
                    {
                        None
                    } else {
                        Some("ResourceGroupsValidationException")
                    }
                }
            };
            if let Some(code) = failure {
                failed.push(json!({"ResourceArn":arn,"ErrorCode":code,"ErrorMessage":"The reservation identity or state does not allow membership"}));
            } else {
                succeeded.push(arn);
            }
        }
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        let mut doc = selected(&tx, ctx, input)?;
        if doc["generation"] != original["generation"] {
            return Err(bad("The group was replaced during reservation validation"));
        }
        let members = doc["members"].as_array_mut().expect("members");
        for arn in &succeeded {
            let value = json!(arn);
            if !members.contains(&value) {
                members.push(value);
            }
        }
        let before = events::pool(&original);
        let after = events::pool(&doc);
        events::membership(&tx, ctx, &mut doc, &before, &after)?;
        settings::record(&mut doc, "GROUP", &succeeded, &failed);
        save(&tx, ctx, &doc)?;
        tx.commit()?;
        return Ok(json!({"Succeeded":succeeded,"Failed":failed,"Pending":[]}));
    }
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let original = if matches!(action, "UpdateGroup" | "UpdateGroupQuery" | "PutGroupConfiguration" | "UngroupResources") {
        Some(selected(&tx, ctx, input)?)
    } else { None };
    let result = match action {
        "GetAccountSettings" | "UpdateAccountSettings" => settings::account(&tx, ctx, action, input)?,
        "ListGroupingStatuses" => settings::statuses(&tx, ctx, input)?,
        "CreateGroup" => create(&tx, ctx, input)?,
        "GetGroup" => json!({"Group":selected(&tx,ctx,input)?["Group"]}),
        "ListGroups" => query::groups(&tx, ctx, input)?,
        "GetGroupQuery" | "UpdateGroupQuery" => {
            let mut doc = selected(&tx, ctx, input)?;
            if doc.get("ResourceQuery").is_none() {
                return Err(bad("Service-configured groups have no resource query"));
            }
            if action == "UpdateGroupQuery" {
                query::parse(&input["ResourceQuery"])?;
                doc["ResourceQuery"] = input["ResourceQuery"].clone();
                save(&tx, ctx, &doc)?;
            }
            json!({"GroupQuery":{"GroupName":doc["Group"]["Name"],"ResourceQuery":doc["ResourceQuery"]}})
        }
        "GetGroupConfiguration" => {
            json!({"GroupConfiguration":selected(&tx,ctx,input)?["GroupConfiguration"]})
        }
        "PutGroupConfiguration" => {
            let mut doc = selected(&tx, ctx, input)?;
            if doc.get("ResourceQuery").is_some() {
                return Err(bad("Query groups cannot have a service configuration"));
            }
            doc["GroupConfiguration"]["Configuration"] = configuration(&input["Configuration"])?;
            save(&tx, ctx, &doc)?;
            json!({})
        }
        "UpdateGroup" => {
            let mut doc = selected(&tx, ctx, input)?;
            for field in ["Criticality", "Owner", "DisplayName"] {
                if input.get(field).is_some() {
                    return Err(bad("Unsupported parameter for this operation"));
                }
            }
            if input.get("Description").is_some() {
                let description = text(input, "Description")?;
                if description.chars().count() > 1024
                    || !description.chars().all(|c| {
                        c.is_ascii_alphanumeric() || c.is_ascii_whitespace() || "_.-".contains(c)
                    })
                {
                    return Err(bad("Invalid description"));
                }
                doc["Group"]["Description"] = json!(description);
            }
            save(&tx, ctx, &doc)?;
            json!({"Group":doc["Group"]})
        }
        "GetTags" | "Tag" | "Untag" => {
            let arn = text(input, "Arn")?;
            if !arn.starts_with("arn:") {
                return Err(bad("A group ARN is required"));
            }
            let mut doc = selected(&tx, ctx, &json!({"Group":arn}))?;
            let result = match action {
                "Tag" => {
                    let added = tags(Some(&input["Tags"]))?;
                    for (key, value) in added.as_object().expect("tags") {
                        doc["Tags"][key] = value.clone();
                    }
                    tags(Some(&doc["Tags"]))?;
                    json!({"Arn":arn,"Tags":doc["Tags"]})
                }
                "Untag" => {
                    let keys = input["Keys"]
                        .as_array()
                        .ok_or_else(|| bad("Keys must be a list"))?;
                    for key in keys {
                        let key = key
                            .as_str()
                            .ok_or_else(|| bad("Tag keys must be strings"))?;
                        tags(Some(&json!({key:""})))?;
                        doc["Tags"].as_object_mut().expect("tags").remove(key);
                    }
                    json!({"Arn":arn,"Keys":keys})
                }
                _ => json!({"Arn":arn,"Tags":doc["Tags"]}),
            };
            if action != "GetTags" {
                save(&tx, ctx, &doc)?;
            }
            result
        }
        "UngroupResources" => {
            text(input, "Group")?;
            let requested = resource_arns(input)?;
            let mut doc = selected(&tx, ctx, input)?;
            if doc.get("ResourceQuery").is_some() {
                return Err(bad("Query group membership is managed by resource tags"));
            }
            let members = doc["members"].as_array_mut().expect("members");
            let mut succeeded = Vec::new();
            let mut failed = Vec::new();
            for arn in requested {
                if let Some(index) = members.iter().position(|v| v == &arn) {
                    members.remove(index);
                    succeeded.push(arn);
                } else {
                    failed.push(json!({"ResourceArn":arn,"ErrorCode":"ResourceNotFoundException","ErrorMessage":"The resource is not a member of this group"}));
                }
            }
            let before = events::pool(original.as_ref().unwrap());
            let after = events::pool(&doc);
            events::membership(&tx, ctx, &mut doc, &before, &after)?;
            settings::record(&mut doc, "UNGROUP", &succeeded, &failed);
            save(&tx, ctx, &doc)?;
            json!({"Succeeded":succeeded,"Failed":failed,"Pending":[]})
        }
        "DeleteGroup" => {
            let mut doc = selected(&tx, ctx, input)?;
            events::state(&tx, ctx, None, &mut doc, "delete")?;
            tx.execute(
                "DELETE FROM resource_group_pages WHERE generation=?1",
                [text(&doc, "generation")?],
            )?;
            tx.execute(
                "DELETE FROM resource_groups WHERE generation=?1",
                [text(&doc, "generation")?],
            )?;
            json!({"Group":doc["Group"]})
        }
        "ListGroupResources" => list(&tx, &selected(&tx, ctx, input)?, input)?,
        _ => return Err(Error::unsupported(action)),
    };
    if let Some(old) = original {
        if action != "UngroupResources" {
            let mut doc = selected(&tx, ctx, input)?;
            events::state(&tx, ctx, Some(&old), &mut doc, "update")?;
            save(&tx, ctx, &doc)?;
        }
    }
    tx.commit()?;
    Ok(result)
}

pub fn is_request(uri: &Uri, headers: &HeaderMap) -> bool {
    let credential = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.split("Credential=").nth(1))
        .map(str::to_owned)
        .or_else(|| {
            url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
                .find(|(k, _)| k == "X-Amz-Credential")
                .map(|(_, v)| v.into_owned())
        });
    credential.as_deref().and_then(|s| s.split('/').nth(3)) == Some("resource-groups")
}
pub async fn http(
    store: &Store,
    ctx: &Context,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    body: Bytes,
    discovery: Option<&Discovery>,
) -> Response {
    let result = async {
        let mut ctx = ctx.clone();
        ctx.resolve_credentials_discovered(store, discovery, headers, uri)
            .await?;
        if body.len() > 1024 * 1024 {
            return Err(bad("Request exceeds 1 MiB"));
        }
        let mut input: Value = if body.is_empty() {
            json!({})
        } else {
            serde_json::from_slice(&body)
                .map_err(|_| bad("The request must contain a JSON object"))?
        };
        if !input.is_object() {
            return Err(bad("The request must contain a JSON object"));
        }
        if method == Method::POST && uri.path() == "/" {
            match headers.get("x-amz-target").and_then(|v| v.to_str().ok()) {
                Some("Local.ReservationGroups") => return reservation_groups(&*store.lock()?, &ctx, &input),
                Some("Local.CapacityPoolMembers") => {
                    let group = text(&input, "Group")?;
                    return Ok(json!({"members": members(&*store.lock()?, &ctx, group)?}));
                }
                _ => {}
            }
        }
        if uri.path() == "/groups-list" {
            for (key, value) in
                url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
            {
                match key.as_ref() {
                    "maxResults" => {
                        input["MaxResults"] = json!(
                            value
                                .parse::<u64>()
                                .map_err(|_| bad("Invalid maxResults"))?
                        )
                    }
                    "nextToken" => input["NextToken"] = json!(value),
                    _ => {}
                }
            }
        }
        let action = if let Some(encoded) = uri
            .path()
            .strip_prefix("/resources/")
            .and_then(|s| s.strip_suffix("/tags"))
        {
            let arn = percent_encoding::percent_decode_str(encoded)
                .decode_utf8()
                .map_err(|_| bad("Invalid ARN encoding"))?;
            input["Arn"] = json!(arn);
            match *method {
                Method::GET => "GetTags",
                Method::PUT => "Tag",
                Method::PATCH => "Untag",
                _ => return Err(bad("Invalid tagging method")),
            }
        } else {
            if method != Method::POST {
                return Err(bad("Resource Groups requires POST"));
            }
            match uri.path() {
                "/start-tag-sync-task" | "/get-tag-sync-task" | "/list-tag-sync-tasks" | "/cancel-tag-sync-task" => {
                    return Err(Error::unsupported("AppRegistry application tag-sync is not supported"));
                }
                "/get-account-settings" => "GetAccountSettings",
                "/update-account-settings" => "UpdateAccountSettings",
                "/list-grouping-statuses" => "ListGroupingStatuses",
                "/groups" => "CreateGroup",
                "/groups-list" => "ListGroups",
                "/resources/search" => "SearchResources",
                "/update-group-query" => "UpdateGroupQuery",
                "/get-group" => "GetGroup",
                "/delete-group" => "DeleteGroup",
                "/group-resources" => "GroupResources",
                "/list-group-resources" => "ListGroupResources",
                "/get-group-query" => "GetGroupQuery",
                "/get-group-configuration" => "GetGroupConfiguration",
                "/put-group-configuration" => "PutGroupConfiguration",
                "/update-group" => "UpdateGroup",
                "/ungroup-resources" => "UngroupResources",
                _ => return Err(Error::unsupported("Resource Groups path")),
            }
        };
        handle(store, &ctx, action, &input, discovery).await
    }
    .await;
    let mut response = match result {
        Ok(value) => {
            let status = if uri.path() == "/put-group-configuration" {
                axum::http::StatusCode::ACCEPTED
            } else {
                axum::http::StatusCode::OK
            };
            (status, axum::Json(value)).into_response()
        }
        Err(mut e) => {
            if e.code == "InternalError" {
                e.code = "InternalServerErrorException".into();
            }
            let code = e.code.clone();
            let mut response = (
                e.status,
                axum::Json(json!({"Message":e.message,"__type":code})),
            )
                .into_response();
            if let Ok(value) = code.parse() {
                response.headers_mut().insert("x-amzn-errortype", value);
            }
            response
        }
    };
    response.headers_mut().insert(
        "x-amzn-requestid",
        crate::request_metadata::id().parse().expect("request ID"),
    );
    response
}
/// Embed Resource Groups; discovery supplies its independent EC2 dependency.
pub fn router(
    data: impl AsRef<std::path::Path>,
    discovery: Option<Discovery>,
) -> Result<axum::Router, Box<dyn std::error::Error>> {
    use axum::extract::{DefaultBodyLimit, State};
    use std::sync::Arc;
    let state = (Arc::new(Store::open(data.as_ref())?), discovery);
    #[cfg(feature = "eventbridge")]
    let worker = (Arc::downgrade(&state.0), state.1.clone());
    #[cfg(feature = "eventbridge")]
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(std::time::Duration::from_secs(1));
        loop {
            interval.tick().await;
            let Some(store) = worker.0.upgrade() else { break };
            if let Err(error) = tick(&store, worker.1.as_ref()).await {
                tracing::warn!(%error, "Resource Groups membership reconciliation failed");
            }
        }
    });
    Ok(axum::Router::new()
        .fallback(
            |State((store, discovery)): State<(Arc<Store>, Option<Discovery>)>,
             method: Method,
             uri: Uri,
             headers: HeaderMap,
             body: Bytes| async move {
                let ctx = Context::from_request(&headers, &uri, "");
                http(
                    &store,
                    &ctx,
                    &method,
                    &uri,
                    &headers,
                    body,
                    discovery.as_ref(),
                )
                .await
            },
        )
        .layer(DefaultBodyLimit::max(1024 * 1024))
        .with_state(state))
}
#[cfg(test)]
mod tests;

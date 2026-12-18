//! Persistent local STS role, session, and federation credentials.
#[cfg(feature = "sts")]
mod authorization;
#[cfg(feature = "sts")]
mod session_policy;
#[cfg(feature = "sts")]
mod web_identity;
#[cfg(all(feature = "sts", feature = "discovery"))]
mod discovered;
#[cfg(all(feature = "sts", feature = "discovery"))]
pub use discovered::handle as handle_discovered;
#[cfg(all(feature = "sts", feature = "discovery"))]
mod ecs;
#[cfg(all(feature = "sts", feature = "discovery"))]
pub use ecs::handle as ecs_credentials;
#[cfg(all(feature = "sts", feature = "discovery"))]
mod ec2;
#[cfg(all(feature = "sts", feature = "discovery"))]
pub use ec2::handle as ec2_credentials;
#[cfg(feature = "sts")]
mod lambda;
#[cfg(feature = "sts")]
mod service;
#[cfg(all(feature = "sts", any(feature = "sns", feature = "sqs", feature = "scheduler", feature = "logs", feature = "stepfunctions")))]
pub(crate) use service::identity as service_identity;
#[cfg(all(feature = "sts", feature = "discovery"))]
pub use service::resolve as resolve_service_role;
#[cfg(feature = "sts")]
pub use lambda::handle as lambda_credentials;
use crate::{Context, Error};
#[cfg(feature = "sts")]
use crate::Store;
use axum::http::StatusCode;
use base64::{Engine, engine::general_purpose::STANDARD};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use std::collections::BTreeMap;
#[cfg(feature = "sts")]
use std::collections::BTreeSet;
#[cfg(feature = "sts")]
pub use web_identity::assume_role_with_web_identity;
#[cfg(all(feature = "sts", feature = "discovery"))]
pub use web_identity::assume_role_with_web_identity_discovered;

/// STS also supports JSON envelopes for Query requests that explicitly accept JSON.
pub fn respond(action: &str, query: bool, headers: &axum::http::HeaderMap, result: Result<Value, Error>) -> axum::response::Response {
    use axum::response::IntoResponse;
    let accepts_json = headers.get_all("accept").iter().filter_map(|value| value.to_str().ok()).any(|value| {
        value.split(',').any(|media| {
            let mut parts = media.split(';').map(str::trim);
            parts.next().is_some_and(|kind| kind.eq_ignore_ascii_case("application/json"))
                && !parts.any(|parameter| parameter.strip_prefix("q=").is_some_and(|q| q.parse::<f32>().unwrap_or(0.0) <= 0.0))
        })
    });
    if !query || !accepts_json {
        return crate::protocol::respond("sts", action, query, result);
    }
    let request_id = crate::request_metadata::id();
    let (status, body) = match result {
        Ok(body) => (StatusCode::OK, json!({
            format!("{action}Response"): {
                format!("{action}Result"): body,
                "ResponseMetadata": { "RequestId": request_id }
            }
        })),
        Err(error) => (error.status, json!({
            "Error": {
                "Type": if error.status.is_server_error() { "Receiver" } else { "Sender" },
                "Code": error.code,
                "Message": error.message
            },
            "RequestId": request_id
        })),
    };
    (status, [("x-amzn-requestid", request_id)], axum::Json(body)).into_response()
}

/// Handle an STS Query action using locally resolved caller credentials.
#[cfg(feature = "sts")]
pub fn handle(store: &Store, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    handle_inner(store, ctx, action, input, None, false)
}

#[cfg(feature = "sts")]
fn handle_inner(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
    discovered_role: Option<&Value>,
    remote_policies: bool,
) -> Result<Value, Error> {
    crate::iam_identity::identity_id(ctx)?;
    let root = ctx.identity.is_none().then(|| Context {
        identity: Some(json!({"Account":ctx.account,"Arn":format!("arn:{}:iam::{}:root",ctx.partition(),ctx.account),"UserId":ctx.account})),
        ..ctx.clone()
    });
    let ctx = root.as_ref().unwrap_or(ctx);
    let identity = ctx.identity.as_ref().expect("resolved caller");
    if action == "GetCallerIdentity" {
        return Ok(json!({"Account":identity["Account"],"Arn":identity["Arn"],"UserId":identity["UserId"]}));
    }
    if !matches!(
        action,
        "AssumeRole" | "GetSessionToken" | "GetFederationToken"
    ) {
        return Err(Error::unsupported(action));
    }
    for (key, _) in input
        .as_object()
        .ok_or_else(|| invalid("Invalid Query parameters"))?
    {
        if matches!(key.as_str(), "SerialNumber" | "TokenCode")
            || (action == "GetSessionToken" && (key == "Policy" || key.starts_with("PolicyArns.")))
            || key.starts_with("ProvidedContexts.")
        {
            return Err(Error::unsupported(
                "STS MFA, GetSessionToken policies, or provided contexts",
            ));
        }
    }
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let source: Option<String> = tx
        .query_row(
            "SELECT document FROM local_credentials WHERE id=?1",
            [&ctx.access_key],
            |row| row.get(0),
        )
        .optional()?;
    let source: Option<Value> = source
        .map(|value| serde_json::from_str(&value))
        .transpose()?;
    // Independent STS owners resolve session metadata without exporting key material.
    let source = source.as_ref().unwrap_or(identity);
    let temporary = source.get("SessionToken").is_some() || source.get("SessionType").is_some();
    let root = identity["Arn"]
        .as_str()
        .is_some_and(|arn| arn.ends_with(":root"));
    let mut session = json!({"Account":ctx.account,"Partition":ctx.partition(),"Status":"Active"});
    let (duration, mut result) = match action {
        "AssumeRole" => {
            if source["SessionType"] == "Federation" {
                return Err(denied("Federation credentials cannot assume roles"));
            }
            if source["SessionType"] == "Role"
                && (!source["SessionTags"].is_object() || !source["TransitiveTagKeys"].is_array())
            {
                return Err(Error::unsupported("Role chaining without session tag metadata from the credential owner"));
            }
            let role_arn = required(input, "RoleArn")?;
            let role = if let Some(role) = discovered_role {
                role.clone()
            } else {
                #[cfg(feature = "sts")]
                if remote_role(&tx, role_arn)? {
                    return Err(Error::new(
                        "ServiceDisabled",
                        "This role requires IAM service discovery",
                    ));
                }
                role(&tx, ctx.partition(), role_arn)?
            };
            let name = required(input, "RoleSessionName")?;
            valid_name(name, 64)?;
            let duration = duration(input, 3600, 43200)?;
            if duration > role["MaxSessionDuration"].as_i64().unwrap_or(3600) {
                return Err(invalid(
                    "DurationSeconds exceeds the role maximum session duration",
                ));
            }
            if source["SessionType"] == "Role" && duration > 3600 {
                return Err(invalid("Role chaining is limited to one hour"));
            }
            if let Some(external) = string(input, "ExternalId")
                && (!(2..=1224).contains(&external.len())
                    || !external
                        .bytes()
                        .all(|c| c.is_ascii_alphanumeric() || b"+=,.@:/_-".contains(&c)))
            {
                return Err(invalid("Invalid ExternalId"));
            }
            let source_identity =
                string(input, "SourceIdentity").or_else(|| string(source, "SourceIdentity"));
            if let Some(source_identity) = source_identity {
                valid_name(source_identity, 64)?;
                if source_identity.starts_with("aws:") {
                    return Err(invalid("SourceIdentity cannot start with aws:"));
                }
                if string(source, "SourceIdentity")
                    .is_some_and(|existing| existing != source_identity)
                {
                    return Err(invalid(
                        "SourceIdentity cannot be changed during role chaining",
                    ));
                }
                session["SourceIdentity"] = json!(source_identity);
            }
            let mut tags = session_tags(input)?;
            let inherited = source["TransitiveTagKeys"]
                .as_array()
                .cloned()
                .unwrap_or_default();
            for key in &inherited {
                let key = key
                    .as_str()
                    .ok_or_else(|| Error::internal("Invalid stored transitive tag"))?;
                if tags
                    .keys()
                    .any(|candidate| candidate.eq_ignore_ascii_case(key))
                {
                    return Err(invalid("An inherited session tag cannot be overridden"));
                }
                if let Some(value) = source["SessionTags"][key].as_str() {
                    tags.insert(key.into(), value.into());
                }
            }
            if tags.len() > 50 {
                return Err(invalid("A session can have at most 50 tags"));
            }
            let mut transitive: BTreeSet<String> = inherited
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect();
            for (key, value) in input.as_object().expect("Query parameters") {
                if key.starts_with("TransitiveTagKeys.member.") {
                    let value = value
                        .as_str()
                        .ok_or_else(|| invalid("Transitive tag keys must be strings"))?;
                    let key = tags
                        .keys()
                        .find(|key| key.eq_ignore_ascii_case(value))
                        .ok_or_else(|| invalid("A transitive key must name a session tag"))?;
                    transitive.insert(key.clone());
                }
            }
            let mut actions = vec!["sts:AssumeRole"];
            if !tags.is_empty() {
                actions.push("sts:TagSession");
            }
            if source_identity.is_some() {
                actions.push("sts:SetSourceIdentity");
            }
            authorization::check(&tx, ctx, &actions, role_arn, input, Some(&role), source_identity)?;
            let account = role_arn.split(':').nth(4).expect("validated role ARN");
            let role_name = role["RoleName"]
                .as_str()
                .ok_or_else(|| Error::internal("Invalid stored role name"))?;
            let arn = format!(
                "arn:{}:sts::{account}:assumed-role/{role_name}/{name}",
                ctx.partition()
            );
            let user_id = format!(
                "{}:{name}",
                role["RoleId"]
                    .as_str()
                    .ok_or_else(|| Error::internal("Invalid stored role ID"))?
            );
            session["Account"] = json!(account);
            session["Arn"] = json!(arn);
            session["UserId"] = json!(user_id);
            session["RoleArn"] = json!(role_arn);
            session["SessionType"] = json!("Role");
            session["SessionTags"] = json!(tags);
            session["TransitiveTagKeys"] = json!(transitive);
            let mut principal_tags: BTreeMap<String, String> = role["Tags"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|tag| {
                    Some((
                        tag["Key"].as_str()?.to_owned(),
                        tag["Value"].as_str()?.to_owned(),
                    ))
                })
                .collect();
            for (key, value) in tags {
                principal_tags.retain(|old, _| !old.eq_ignore_ascii_case(&key));
                principal_tags.insert(key, value);
            }
            session["PrincipalTags"] = json!(principal_tags);
            let mut result = json!({"AssumedRoleUser":{"Arn":arn,"AssumedRoleId":user_id}});
            if let Some(source_identity) = source_identity {
                result["SourceIdentity"] = json!(source_identity);
            }
            (duration, result)
        }
        "GetSessionToken" | "GetFederationToken" => {
            if temporary {
                return Err(denied("This operation requires long-term credentials"));
            }
            let duration = duration(input, 43200, 129600)?;
            if action == "GetSessionToken" {
                session["Arn"] = identity["Arn"].clone();
                session["UserId"] = identity["UserId"].clone();
                session["SessionType"] = json!("Session");
                (if root { duration.min(3600) } else { duration }, json!({}))
            } else {
                let name = required(input, "Name")?;
                valid_name(name, 32)?;
                let arn = format!(
                    "arn:{}:sts::{}:federated-user/{name}",
                    ctx.partition(),
                    ctx.account
                );
                let id = format!("{}:{name}", ctx.account);
                let tags = session_tags(input)?;
                let mut actions = vec!["sts:GetFederationToken"];
                if !tags.is_empty() {
                    actions.push("sts:TagSession");
                }
                authorization::check(&tx, ctx, &actions, &arn, input, None, None)?;
                session["Arn"] = json!(arn);
                session["UserId"] = json!(id);
                session["SessionType"] = json!("Federation");
                session["IssuerArn"] = identity["Arn"].clone();
                session["IssuerId"] = identity["UserId"].clone();
                session["SessionTags"] = json!(tags);
                session["PrincipalTags"] = session["SessionTags"].clone();
                (
                    if root { duration.min(3600) } else { duration },
                    json!({"FederatedUser":{"Arn":arn,"FederatedUserId":id}}),
                )
            }
        }
        _ => unreachable!(),
    };
    #[cfg(feature = "sts")]
    if discovered_role.is_some() {
        // Binding and credentials commit together. Store no IAM role snapshots.
        tx.execute(
            "INSERT OR IGNORE INTO sts_remote_roles(arn) VALUES(?1)",
            [required(input, "RoleArn")?],
        )?;
    }
    if action != "GetSessionToken" {
        session_policy::apply(&tx, input, &mut session, remote_policies)?;
        if session.get("SessionPolicy").is_none() && session.get("SessionPolicyArns").is_none() {
            result["PackedPolicySize"] = json!(0);
        }
    }
    result["Credentials"] = issue(&tx, &mut session, duration)?;
    tx.commit()?;
    Ok(result)
}

fn issue(db: &Connection, session: &mut Value, duration: i64) -> Result<Value, Error> {
    let id = format!(
        "ASIA{}",
        &uuid::Uuid::new_v4().simple().to_string().to_uppercase()[..16]
    );
    let secret = format!(
        "{}{}",
        uuid::Uuid::new_v4().simple(),
        uuid::Uuid::new_v4().simple()
    )[..40]
        .to_owned();
    let token = STANDARD.encode(
        [
            uuid::Uuid::new_v4().as_bytes().as_slice(),
            uuid::Uuid::new_v4().as_bytes().as_slice(),
        ]
        .concat(),
    );
    let expiration = chrono::Utc::now() + chrono::Duration::seconds(duration);
    session["AccessKeyId"] = json!(id);
    session["SecretAccessKey"] = json!(secret);
    session["SessionToken"] = json!(token);
    session["Expiration"] = json!(expiration.timestamp());
    db.execute(
        "INSERT INTO local_credentials(id,account,document) VALUES(?1,?2,?3)",
        params![id, required(session, "Account")?, session.to_string()],
    )?;
    Ok(
        json!({"AccessKeyId":id,"SecretAccessKey":secret,"SessionToken":token,"Expiration":expiration.to_rfc3339_opts(chrono::SecondsFormat::Secs,true)}),
    )
}

/// Issue the credentials EC2 makes available to one local instance profile.
#[cfg(feature = "ec2")]
pub fn instance_credentials(
    db: &Connection,
    ctx: &Context,
    role_arn: &str,
    instance: &str,
) -> Result<Value, Error> {
    let service = if ctx.partition() == "aws-cn" {
        "ec2.amazonaws.com.cn"
    } else {
        "ec2.amazonaws.com"
    };
    let source_arn = format!(
        "arn:{}:ec2:{}:{}:instance/{instance}",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    service_credentials(db, ctx, role_arn, service, &source_arn, instance)
}

#[cfg(any(feature = "ec2", feature = "ecs"))]
pub(crate) fn service_credentials(
    db: &Connection,
    ctx: &Context,
    role_arn: &str,
    service: &str,
    source_arn: &str,
    session_name: &str,
) -> Result<Value, Error> {
    let role = role(db, ctx.partition(), role_arn)?;
    let mut session = service_session(ctx, &role, service, source_arn, session_name)?;
    issue(db, &mut session, 21600)
}

#[cfg(any(feature = "ec2", feature = "ecs", feature = "sts"))]
fn service_session(
    ctx: &Context,
    role: &Value,
    service: &str,
    source_arn: &str,
    session_name: &str,
) -> Result<Value, Error> {
    let role_arn = required(role, "Arn")?;
    let source = json!({"Service":service,"SourceArn":source_arn,"SourceAccount":ctx.account});
    let identity = json!({"Account":ctx.account});
    trust(
        role,
        ctx,
        &identity,
        &source,
        &json!({"RoleSessionName":session_name}),
        "sts:AssumeRole",
        None,
    )?;
    let name = required(role, "RoleName")?;
    let tags = role["Tags"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|v| {
            Some((
                v["Key"].as_str()?.to_owned(),
                v["Value"].as_str()?.to_owned(),
            ))
        })
        .collect::<BTreeMap<_, _>>();
    Ok(
        json!({"Account":ctx.account,"Partition":ctx.partition(),"Status":"Active","Arn":format!("arn:{}:sts::{}:assumed-role/{name}/{session_name}",ctx.partition(),ctx.account),"UserId":format!("{}:{session_name}",required(role,"RoleId")?),"RoleArn":role_arn,"SessionType":"Role","SessionSourceArn":source_arn,"ServicePrincipal":service,"PrincipalTags":tags,"SessionTags":{},"TransitiveTagKeys":[]}),
    )
}

#[cfg(feature = "sts")]
fn remote_role(db: &Connection, arn: &str) -> Result<bool, Error> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sts_remote_roles WHERE arn=?1)",
        [arn],
        |row| row.get(0),
    )?)
}

fn role_name<'a>(partition: &str, arn: &'a str) -> Result<(&'a str, &'a str), Error> {
    let fields: Vec<_> = arn.splitn(6, ':').collect();
    if fields.len() != 6
        || fields[0] != "arn"
        || fields[1] != partition
        || fields[2] != "iam"
        || !fields[3].is_empty()
        || fields[4].len() != 12
        || !fields[4].bytes().all(|c| c.is_ascii_digit())
        || !fields[5].starts_with("role/")
    {
        return Err(invalid("Invalid RoleArn"));
    }
    Ok((fields[4], fields[5].rsplit('/').next().expect("role name")))
}

pub(crate) fn role(db: &Connection, partition: &str, arn: &str) -> Result<Value, Error> {
    let (account, name) = role_name(partition, arn)?;
    let exists: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='iam_resources')",
        [],
        |row| row.get(0),
    )?;
    let document: Option<String> = if exists {
        db.query_row("SELECT document FROM iam_resources WHERE account=?1 AND partition=?2 AND kind='Role' AND name=?3",params![account,partition,name],|row|row.get(0)).optional()?
    } else {
        None
    };
    let document: Value = serde_json::from_str(
        &document.ok_or_else(|| denied("The requested local role does not exist"))?,
    )?;
    if document["Arn"] != arn {
        return Err(denied("The requested local role does not exist"));
    }
    Ok(document)
}
fn trust(
    role: &Value,
    ctx: &Context,
    identity: &Value,
    source: &Value,
    input: &Value,
    action: &str,
    source_identity: Option<&str>,
) -> Result<(), Error> {
    let policy: Value = serde_json::from_str(
        role["AssumeRolePolicyDocument"]
            .as_str()
            .ok_or_else(|| Error::internal("Missing role trust policy"))?,
    )?;
    let statements = if let Some(statements) = policy["Statement"].as_array() {
        statements.clone()
    } else {
        vec![policy["Statement"].clone()]
    };
    let principal = string(source, "RoleArn")
        .or_else(|| string(identity, "Arn"))
        .unwrap_or_default();
    let mut allowed = false;
    for statement in statements {
        let actions = statement
            .get("Action")
            .or_else(|| statement.get("NotAction"))
            .map(strings)
            .transpose()?
            .unwrap_or_default();
        let matched = actions
            .iter()
            .any(|pattern| wildcard(&pattern.to_lowercase(), &action.to_lowercase()));
        if matched == statement.get("NotAction").is_some() {
            continue;
        }
        let definition = statement
            .get("Principal")
            .or_else(|| statement.get("NotPrincipal"));
        let matched = if let Some(definition) = definition {
            if definition == "*" {
                true
            } else if let Some(provider) = string(source, "Federated") {
                definition
                    .get("Federated")
                    .map(strings)
                    .transpose()?
                    .unwrap_or_default()
                    .iter()
                    .any(|value| value == provider)
            } else if let Some(service) = string(source, "Service") {
                definition
                    .get("Service")
                    .map(strings)
                    .transpose()?
                    .unwrap_or_default()
                    .iter()
                    .any(|v| v == service)
            } else {
                let principals = definition
                    .get("AWS")
                    .map(strings)
                    .transpose()?
                    .unwrap_or_default();
                principals.iter().any(|value| {
                    value == "*"
                        || value == principal
                        || value == &ctx.account
                        || value == &format!("arn:{}:iam::{}:root", ctx.partition(), ctx.account)
                        || string(identity, "Arn") == Some(value)
                })
            }
        } else {
            false
        };
        if matched == statement.get("NotPrincipal").is_some() {
            continue;
        }
        if let Some(conditions) = statement.get("Condition")
            && !conditions_match(
                conditions,
                ctx,
                identity,
                source,
                input,
                principal,
                source_identity,
            )?
        {
            continue;
        }
        match statement["Effect"].as_str() {
            Some("Deny") => {
                return Err(denied(
                    "The role trust policy explicitly denies this session",
                ));
            }
            Some("Allow") => allowed = true,
            _ => return Err(invalid("Invalid role trust policy effect")),
        }
    }
    if !allowed {
        return Err(denied("The role trust policy does not allow this session"));
    }
    Ok(())
}
fn conditions_match(
    conditions: &Value,
    ctx: &Context,
    identity: &Value,
    source: &Value,
    input: &Value,
    principal: &str,
    source_identity: Option<&str>,
) -> Result<bool, Error> {
    let request_tags = session_tags(input)?;
    for (operator, entries) in conditions
        .as_object()
        .ok_or_else(|| invalid("Invalid trust policy conditions"))?
    {
        for (key, expected) in entries
            .as_object()
            .ok_or_else(|| invalid("Invalid trust condition values"))?
        {
            let actual = if let Some(prefix) = string(source, "WebIdentityIssuer")
                && let Some(claim) = key.strip_prefix(&format!("{prefix}:"))
            {
                if !matches!(claim, "aud" | "oaud" | "sub" | "email" | "amr") {
                    return Err(Error::unsupported(&format!(
                        "STS web identity claim {claim}"
                    )));
                }
                source["WebIdentityClaims"]
                    .get(claim)
                    .map(strings)
                    .transpose()?
            } else {
                match key.to_ascii_lowercase().as_str() {
                    "aws:principalarn" => {
                        if source.get("Service").is_some() || source.get("Federated").is_some() {
                            None
                        } else {
                            Some(principal.to_owned())
                        }
                    }
                    "aws:sourcearn" => string(source, "SourceArn").map(str::to_owned),
                    "aws:sourceaccount" => string(source, "SourceAccount").map(str::to_owned),
                    "aws:principalservicename" => string(source, "Service").map(str::to_owned),
                    "aws:principalisawsservice" => {
                        Some(source.get("Service").is_some().to_string())
                    }
                    "aws:principalaccount" => Some(
                        string(source, "Federated")
                            .and_then(|arn| arn.split(':').nth(4))
                            .unwrap_or(&ctx.account)
                            .to_owned(),
                    ),
                    "aws:userid" => string(identity, "UserId").map(str::to_owned),
                    "aws:multifactorauthpresent" => {
                        (source.get("SessionToken").is_some() || source.get("SessionType").is_some())
                            .then(|| "false".into())
                    }
                    "sts:externalid" => string(input, "ExternalId").map(str::to_owned),
                    "sts:rolesessionname" => string(input, "RoleSessionName").map(str::to_owned),
                    "sts:sourceidentity" => source_identity.map(str::to_owned),
                    _ if key.to_ascii_lowercase().starts_with("aws:requesttag/") => request_tags
                        .iter()
                        .find(|(tag, _)| tag.eq_ignore_ascii_case(&key[15..]))
                        .map(|(_, value)| value.clone()),
                    _ if key.to_ascii_lowercase().starts_with("aws:principaltag/") => {
                        source["PrincipalTags"]
                            .as_object()
                            .and_then(|tags| {
                                tags.iter()
                                    .find(|(tag, _)| tag.eq_ignore_ascii_case(&key[17..]))
                            })
                            .and_then(|(_, value)| value.as_str())
                            .map(str::to_owned)
                    }
                    _ => {
                        return Err(Error::unsupported(&format!(
                            "STS trust condition key {key}"
                        )));
                    }
                }
                .map(|value| vec![value])
            };
            let (quantifier, operator) = if let Some(op) = operator.strip_prefix("ForAnyValue:") {
                ("any", op)
            } else if let Some(op) = operator.strip_prefix("ForAllValues:") {
                ("all", op)
            } else {
                ("default", operator.as_str())
            };
            let if_exists = operator.ends_with("IfExists");
            let op = operator.strip_suffix("IfExists").unwrap_or(operator);
            let expected = strings(expected)?;
            if actual.is_none() && if_exists {
                continue;
            }
            let negative = matches!(
                op,
                "StringNotEquals" | "StringNotLike" | "ArnNotEquals" | "ArnNotLike"
            );
            if !matches!(
                op,
                "Null"
                    | "Bool"
                    | "StringEquals"
                    | "StringNotEquals"
                    | "ArnEquals"
                    | "ArnNotEquals"
                    | "StringLike"
                    | "StringNotLike"
                    | "ArnLike"
                    | "ArnNotLike"
            ) {
                return Err(Error::unsupported(&format!(
                    "STS trust condition operator {operator}"
                )));
            }
            let matched = if op == "Null" {
                expected
                    .iter()
                    .any(|value| value == if actual.is_none() { "true" } else { "false" })
            } else {
                let matches = |actual: &String| {
                    let found = expected.iter().any(|value| {
                        if matches!(
                            op,
                            "StringLike" | "StringNotLike" | "ArnLike" | "ArnNotLike"
                        ) {
                            wildcard(value, actual)
                        } else {
                            value == actual
                        }
                    });
                    found != negative
                };
                match actual.as_ref() {
                    Some(values)
                        if quantifier == "all" || (quantifier == "default" && negative) =>
                    {
                        values.iter().all(matches)
                    }
                    Some(values) => values.iter().any(matches),
                    None => quantifier == "all" || (quantifier == "default" && negative),
                }
            };
            if !matched {
                return Ok(false);
            }
        }
    }
    Ok(true)
}
fn session_tags(input: &Value) -> Result<BTreeMap<String, String>, Error> {
    let mut members: BTreeMap<usize, Value> = BTreeMap::new();
    for (key, value) in input
        .as_object()
        .ok_or_else(|| invalid("Invalid Query input"))?
    {
        if let Some(tail) = key.strip_prefix("Tags.member.") {
            let (index, field) = tail
                .split_once('.')
                .ok_or_else(|| invalid("Invalid session tag"))?;
            let index = index
                .parse::<usize>()
                .map_err(|_| invalid("Invalid session tag index"))?;
            if !matches!(field, "Key" | "Value") {
                return Err(invalid("Invalid session tag field"));
            }
            members.entry(index).or_insert_with(|| json!({}))[field] = value.clone();
        }
    }
    if members.len() > 50 {
        return Err(invalid("A session can have at most 50 tags"));
    }
    let mut tags: BTreeMap<String, String> = BTreeMap::new();
    for member in members.into_values() {
        let key = required(&member, "Key")?;
        let value = string(&member, "Value").unwrap_or_default();
        if key.len() > 128
            || value.len() > 256
            || key.to_lowercase().starts_with("aws:")
            || tags
                .keys()
                .any(|existing| existing.eq_ignore_ascii_case(key))
        {
            return Err(invalid("Invalid or duplicate session tag"));
        }
        tags.insert(key.into(), value.into());
    }
    Ok(tags)
}
fn strings(value: &Value) -> Result<Vec<String>, Error> {
    if let Some(value) = value.as_str() {
        return Ok(vec![value.into()]);
    }
    value
        .as_array()
        .ok_or_else(|| invalid("Policy values must be strings or string arrays"))?
        .iter()
        .map(|value| {
            value
                .as_str()
                .map(str::to_owned)
                .ok_or_else(|| invalid("Policy values must be strings"))
        })
        .collect()
}
fn wildcard(pattern: &str, value: &str) -> bool {
    let (pattern, value) = (pattern.as_bytes(), value.as_bytes());
    let (mut p, mut v, mut star, mut retry) = (0, 0, None, 0);
    while v < value.len() {
        if p < pattern.len() && (pattern[p] == b'?' || pattern[p] == value[v]) {
            p += 1;
            v += 1;
        } else if p < pattern.len() && pattern[p] == b'*' {
            star = Some(p);
            p += 1;
            retry = v;
        } else if let Some(index) = star {
            retry += 1;
            v = retry;
            p = index + 1;
        } else {
            return false;
        }
    }
    while p < pattern.len() && pattern[p] == b'*' {
        p += 1;
    }
    p == pattern.len()
}
#[cfg(feature = "sts")]
fn duration(input: &Value, default: i64, max: i64) -> Result<i64, Error> {
    let value = string(input, "DurationSeconds")
        .map(|value| {
            value
                .parse::<i64>()
                .map_err(|_| invalid("Invalid DurationSeconds"))
        })
        .transpose()?
        .unwrap_or(default);
    if !(900..=max).contains(&value) {
        return Err(invalid(format!("DurationSeconds must be 900 to {max}")));
    }
    Ok(value)
}
#[cfg(feature = "sts")]
fn valid_name(value: &str, max: usize) -> Result<(), Error> {
    if !(2..=max).contains(&value.len())
        || !value
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"+=,.@_-".contains(&c))
    {
        return Err(invalid("Invalid STS name"));
    }
    Ok(())
}
fn string<'a>(value: &'a Value, key: &str) -> Option<&'a str> {
    value[key].as_str()
}
fn required<'a>(value: &'a Value, key: &str) -> Result<&'a str, Error> {
    string(value, key)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| invalid(format!("Missing {key}")))
}
fn invalid(message: impl Into<String>) -> Error {
    Error::new("ValidationError", message)
}
fn denied(message: &str) -> Error {
    Error {
        code: "AccessDenied".into(),
        message: message.into(),
        status: StatusCode::FORBIDDEN,
        details: serde_json::Map::new(),
    }
}

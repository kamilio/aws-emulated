//! Parameter actions authorize the named resource; path reads authorize the path.
use super::*;
use crate::{iam_identity, iam_policy};

fn resources<'a>(action: &str, input: &'a Value) -> Result<Vec<&'a str>, Error> {
    let names = match action {
        "GetParameters" | "DeleteParameters" => input["Names"]
            .as_array()
            .ok_or_else(|| invalid("Missing Names"))?
            .iter()
            .map(|name| {
                name.as_str()
                    .ok_or_else(|| invalid("Invalid parameter name"))
            })
            .collect::<Result<Vec<_>, _>>()?,
        "GetParametersByPath" => vec![required(input, "Path")?],
        "AddTagsToResource" | "RemoveTagsFromResource" | "ListTagsForResource" => {
            vec![required(input, "ResourceId")?]
        }
        "DescribeParameters" => vec!["*"],
        _ => vec![input["Name"].as_str().unwrap_or("*")],
    };
    Ok(names
        .into_iter()
        .filter(|name| {
            !matches!(action, "GetParameter" | "GetParameters")
                || !name.starts_with(reference::PREFIX)
        })
        .collect())
}

#[cfg(feature = "discovery")]
pub(super) async fn resolve(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
    services: Option<&crate::discovery::Discovery>,
) -> Result<Context, Error> {
    let mut ctx = ctx.clone();
    if !resources(action, input)?.is_empty()
        && let Some(snapshot) =
            iam_identity::resolve(store, &ctx, services, "ssm_iam_sources").await?
    {
        ctx.identity.as_mut().expect("caller")["_SsmPolicySnapshot"] = snapshot;
    }
    Ok(ctx)
}

pub(super) fn check(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<(), Error> {
    let Some(id) = iam_identity::identity_id(ctx)? else {
        return Ok(());
    };
    let names = resources(action, input)?;
    if names.is_empty() {
        return Ok(());
    }
    let remote: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM ssm_iam_sources WHERE account=?1 AND partition=?2 AND identity_id=?3 AND source='iam')",
        params![ctx.account, ctx.partition(), id], |row| row.get(0))?;
    let snapshot = if remote {
        ctx.identity
            .as_ref()
            .and_then(|v| v.get("_SsmPolicySnapshot"))
            .cloned()
            .ok_or_else(|| iam_identity::access_denied(ctx, &format!("ssm:{action}"), "*"))?
    } else {
        iam_identity::snapshot(db, ctx, id)?
    };
    for requested in names {
        // Selectors choose a value version, not a distinct IAM resource.
        let (arn, name) = if requested.starts_with("arn:") {
            let (prefix, name) = requested
                .split_once(":parameter/")
                .ok_or_else(|| invalid("Invalid parameter ARN"))?;
            let name = name.split(':').next().expect("name");
            (format!("{prefix}:parameter/{name}"), name)
        } else {
            let name = requested.split(':').next().expect("name");
            let account = if name.starts_with("/aws/service/") {
                ""
            } else {
                &ctx.account
            };
            let arn = if name == "*" {
                "*".into()
            } else {
                format!(
                    "arn:{}:ssm:{}:{account}:parameter/{}",
                    ctx.partition(),
                    ctx.region,
                    name.trim_matches('/')
                )
            };
            (arn, name)
        };
        let mut conditions = iam_policy::context(ctx, &snapshot["Entity"]);
        conditions.insert(
            "aws:resourceaccount".into(),
            json!(arn.split(':').nth(4).unwrap_or(&ctx.account)),
        );
        let parameter = load(db, ctx, name).or_else(|error| {
            if requested.starts_with("arn:") {
                load(db, ctx, &format!("/{name}"))
            } else {
                Err(error)
            }
        });
        match parameter {
            Ok(parameter) => {
                for tag in parameter["Tags"].as_array().into_iter().flatten() {
                    if let Some(key) = tag["Key"].as_str() {
                        for prefix in ["aws:resourcetag/", "ssm:resourcetag/"] {
                            conditions.insert(
                                format!("{prefix}{}", key.to_lowercase()),
                                tag["Value"].clone(),
                            );
                        }
                    }
                }
            }
            Err(error) if error.code == "ParameterNotFound" => {}
            Err(error) => return Err(error),
        }
        let mut keys = Vec::new();
        for tag in input["Tags"].as_array().into_iter().flatten() {
            if let Some(key) = tag["Key"].as_str() {
                conditions.insert(
                    format!("aws:requesttag/{}", key.to_lowercase()),
                    tag["Value"].clone(),
                );
                keys.push(json!(key));
            }
        }
        keys.extend(input["TagKeys"].as_array().into_iter().flatten().cloned());
        if !keys.is_empty() {
            conditions.insert("aws:tagkeys".into(), json!(keys));
        }
        if action == "PutParameter" {
            conditions.insert("ssm:overwrite".into(), json!(input["Overwrite"] == true));
            conditions.insert(
                "ssm:policies".into(),
                json!(
                    input
                        .get("Policies")
                        .is_some_and(|policies| policies != "[]")
                ),
            );
        }
        if action == "GetParametersByPath" {
            conditions.insert("ssm:recursive".into(), json!(input["Recursive"] == true));
        }
        let action = format!("ssm:{action}");
        if !snapshot["Entity"].is_object()
            || !iam_policy::grants(
                &snapshot,
                ctx,
                &action,
                &arn,
                &conditions,
                &Value::Null,
                false,
            )?
        {
            return Err(iam_identity::access_denied(ctx, &action, &arn));
        }
    }
    Ok(())
}

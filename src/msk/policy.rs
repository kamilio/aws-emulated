use super::{Context, Error, bad, cluster, missing, required};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};

pub(super) fn control(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let arn = required(input, "clusterArn")?;
    let info = cluster(db, ctx, arn).map_err(|error| {
        if action == "PutClusterPolicy" && error.code == "NotFoundException" {
            bad("The specified cluster does not exist")
        } else {
            error
        }
    })?;
    if action == "PutClusterPolicy" && info["state"] == "DELETING" {
        return Err(bad("Cannot update the policy of a deleting cluster"));
    }
    let saved: Option<(String, String)> = db
        .query_row(
            "SELECT version,policy FROM msk_cluster_policies WHERE cluster_arn=?1",
            [arn],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    match action {
        "GetClusterPolicy" => {
            let (version, policy) = saved.ok_or_else(missing)?;
            Ok(json!({"currentVersion":version,"policy":policy}))
        }
        "DeleteClusterPolicy" => {
            saved.ok_or_else(missing)?;
            db.execute(
                "DELETE FROM msk_cluster_policies WHERE cluster_arn=?1",
                [arn],
            )?;
            Ok(json!({}))
        }
        "PutClusterPolicy" => {
            let policy = document(required(input, "policy")?)?;
            let expected = saved.as_ref().map(|(version, _)| version.as_str());
            if input
                .get("currentVersion")
                .is_some_and(|version| !version.is_string())
                || input["currentVersion"].as_str() != expected
            {
                return Err(bad(
                    "The supplied currentVersion does not match the cluster policy",
                ));
            }
            let version = uuid::Uuid::new_v4().simple().to_string();
            db.execute(
                "INSERT INTO msk_cluster_policies(cluster_arn,version,policy) VALUES(?1,?2,?3)
                 ON CONFLICT(cluster_arn) DO UPDATE SET version=excluded.version,policy=excluded.policy",
                params![arn,version,policy],
            )?;
            Ok(json!({"currentVersion":version}))
        }
        _ => Err(Error::unsupported(action)),
    }
}

fn strings(value: &Value) -> bool {
    match value {
        Value::String(value) => !value.is_empty(),
        Value::Array(values) => {
            !values.is_empty()
                && values
                    .iter()
                    .all(|value| value.as_str().is_some_and(|value| !value.is_empty()))
        }
        _ => false,
    }
}

fn document(policy: &str) -> Result<String, Error> {
    if policy.len() > 20 * 1024 {
        return Err(bad("Cluster policies must be at most 20 KiB"));
    }
    let value: Value =
        serde_json::from_str(policy).map_err(|_| bad("Policy must be valid JSON"))?;
    if !value.is_object()
        || value
            .get("Version")
            .is_some_and(|version| !matches!(version.as_str(), Some("2008-10-17" | "2012-10-17")))
    {
        return Err(bad("Invalid policy document"));
    }
    let statements = match &value["Statement"] {
        Value::Array(statements) if !statements.is_empty() => statements.as_slice(),
        statement @ Value::Object(_) => std::slice::from_ref(statement),
        _ => return Err(bad("Policy must contain a nonempty Statement")),
    };
    for statement in statements {
        if !statement.is_object() || !matches!(statement["Effect"].as_str(), Some("Allow" | "Deny"))
        {
            return Err(bad("Policy statements require an Allow or Deny Effect"));
        }
        for (positive, negative) in [("Action", "NotAction"), ("Resource", "NotResource")] {
            if statement.get(positive).is_some() == statement.get(negative).is_some()
                || !strings(statement.get(positive).unwrap_or(&statement[negative]))
            {
                return Err(bad(format!(
                    "Specify exactly one nonempty {positive} or {negative}"
                )));
            }
        }
        if statement.get("Principal").is_some() == statement.get("NotPrincipal").is_some() {
            return Err(bad("Specify exactly one Principal or NotPrincipal"));
        }
        let principal = statement
            .get("Principal")
            .unwrap_or(&statement["NotPrincipal"]);
        if principal != "*"
            && principal.as_object().is_none_or(|values| {
                values.is_empty()
                    || values.iter().any(|(kind, value)| {
                        !matches!(
                            kind.as_str(),
                            "AWS" | "Service" | "Federated" | "CanonicalUser"
                        ) || !strings(value)
                    })
            })
        {
            return Err(bad("Invalid policy principal"));
        }
        if statement.get("Sid").is_some_and(|sid| !sid.is_string())
            || statement.get("Condition").is_some_and(|condition| {
                condition
                    .as_object()
                    .is_none_or(|operators| operators.values().any(|value| !value.is_object()))
            })
        {
            return Err(bad("Invalid policy Sid or Condition"));
        }
    }
    Ok(value.to_string())
}

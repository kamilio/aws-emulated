use super::*;
use std::collections::BTreeMap;

#[allow(clippy::too_many_arguments)]
pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    name: &str,
    qualifier: &str,
    method: &Method,
    statement_id: Option<&str>,
    query: &BTreeMap<String, String>,
    input: &Value,
) -> Result<Response, Error> {
    let stored: Option<(String,String)> = db.query_row(
        "SELECT document,revision FROM lambda_policies WHERE account=?1 AND region=?2 AND name=?3 AND qualifier=?4",
        params![ctx.account,ctx.region,name,qualifier], |r|Ok((r.get(0)?,r.get(1)?)),
    ).optional()?;
    let mut document: Value = stored
        .as_ref()
        .map(|(document, _)| serde_json::from_str(document))
        .transpose()?
        .unwrap_or_else(|| json!({"Version":"2012-10-17","Id":"default","Statement":[]}));
    let statements = document["Statement"]
        .as_array_mut()
        .expect("policy statements");
    let response = match (method.as_str(), statement_id) {
        ("GET", None) => {
            let (document, revision) =
                stored.ok_or_else(|| not_found("The resource you requested does not exist"))?;
            return Ok(axum::Json(json!({"Policy":document,"RevisionId":revision})).into_response());
        }
        ("POST", None) => {
            let statement = statement(ctx, name, qualifier, input)?;
            if statements
                .iter()
                .any(|value| value["Sid"] == statement["Sid"])
            {
                return Err(conflict("The statement ID already exists"));
            }
            let expected = input
                .get("RevisionId")
                .map(|value| {
                    value
                        .as_str()
                        .ok_or_else(|| invalid("RevisionId must be a string"))
                })
                .transpose()?;
            check_revision(stored.as_ref(), expected)?;
            let response = (
                StatusCode::CREATED,
                axum::Json(json!({"Statement":statement.to_string()})),
            )
                .into_response();
            statements.push(statement);
            response
        }
        ("DELETE", Some(id)) => {
            if stored.is_none() {
                return Err(not_found("Policy not found"));
            }
            check_revision(stored.as_ref(), query.get("RevisionId").map(String::as_str))?;
            let position = statements
                .iter()
                .position(|statement| statement["Sid"] == id)
                .ok_or_else(|| not_found("Statement not found"))?;
            statements.remove(position);
            StatusCode::NO_CONTENT.into_response()
        }
        _ => return Err(Error::unsupported("Lambda policy operation")),
    };
    if statements.is_empty() {
        db.execute("DELETE FROM lambda_policies WHERE account=?1 AND region=?2 AND name=?3 AND qualifier=?4",params![ctx.account,ctx.region,name,qualifier])?;
    } else {
        let document = document.to_string();
        if document.len() > 20 * 1024 {
            return Err(Error::new(
                "PolicyLengthExceededException",
                "The function resource policy exceeds 20 KiB",
            ));
        }
        db.execute("INSERT INTO lambda_policies(account,region,name,qualifier,document,revision) VALUES(?1,?2,?3,?4,?5,?6) ON CONFLICT(account,region,name,qualifier) DO UPDATE SET document=excluded.document,revision=excluded.revision",params![ctx.account,ctx.region,name,qualifier,document,uuid::Uuid::new_v4().to_string()])?;
    }
    Ok(response)
}

fn check_revision(stored: Option<&(String, String)>, expected: Option<&str>) -> Result<(), Error> {
    if expected.is_some_and(|expected| stored.is_none_or(|(_, revision)| revision != expected)) {
        return Err(precondition(
            "RevisionId does not match the function policy",
        ));
    }
    Ok(())
}

fn account(value: &str) -> bool {
    value.len() == 12 && value.bytes().all(|b| b.is_ascii_digit())
}

fn principal(ctx: &Context, value: &str) -> Result<Value, Error> {
    if value == "*" {
        return Ok(json!("*"));
    }
    if account(value) {
        return Ok(json!({"AWS":format!("arn:{}:iam::{value}:root",ctx.partition())}));
    }
    if value.len() > 2048 || value.chars().any(char::is_whitespace) {
        return Err(invalid("Invalid principal"));
    }
    let arn = value.splitn(6, ':').collect::<Vec<_>>();
    if arn.len() == 6
        && arn[0] == "arn"
        && (arn[1] == "aws" || arn[1].starts_with("aws-"))
        && arn[3].is_empty()
        && account(arn[4])
        && ((arn[2] == "iam"
            && (arn[5] == "root"
                || ["role/", "user/"].iter().any(|prefix| {
                    arn[5]
                        .strip_prefix(prefix)
                        .is_some_and(|name| !name.is_empty() && !name.contains('*'))
                })))
            || (arn[2] == "sts"
                && ["assumed-role/", "federated-user/"].iter().any(|prefix| {
                    arn[5]
                        .strip_prefix(prefix)
                        .is_some_and(|name| !name.is_empty() && !name.contains('*'))
                })))
    {
        return Ok(json!({"AWS":value}));
    }
    if value.contains('.')
        && value.split('.').all(|label| {
            !label.is_empty()
                && label
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-')
        })
    {
        return Ok(json!({"Service":value}));
    }
    Err(invalid("Invalid principal"))
}

fn statement(ctx: &Context, name: &str, qualifier: &str, input: &Value) -> Result<Value, Error> {
    let id = required(input, "StatementId")?;
    if id.len() > 100
        || !id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        return Err(invalid("Invalid statement ID"));
    }
    let action = required(input, "Action")?;
    if action.len() > 10000
        || (action != "*"
            && action != "lambda:*"
            && !action
                .strip_prefix("lambda:")
                .is_some_and(|a| !a.is_empty() && a.bytes().all(|b| b.is_ascii_alphabetic())))
    {
        return Err(invalid("Invalid Lambda action"));
    }
    let mut result = json!({"Sid":id,"Effect":"Allow","Action":action,"Principal":principal(ctx,required(input,"Principal")?)?,"Resource":function_arn(ctx,name,qualifier)});
    let mut conditions = json!({});
    for (field, operator, key) in [
        ("SourceArn", "ArnLike", "AWS:SourceArn"),
        ("SourceAccount", "StringEquals", "AWS:SourceAccount"),
        ("PrincipalOrgID", "StringEquals", "aws:PrincipalOrgID"),
        (
            "EventSourceToken",
            "StringEquals",
            "lambda:EventSourceToken",
        ),
        (
            "FunctionUrlAuthType",
            "StringEquals",
            "lambda:FunctionUrlAuthType",
        ),
    ] {
        if input.get(field).is_none() {
            continue;
        }
        let value = required(input, field)?;
        let valid = match field {
            "SourceAccount" => account(value),
            "PrincipalOrgID" => value.strip_prefix("o-").is_some_and(|id| {
                (10..=32).contains(&id.len())
                    && id
                        .bytes()
                        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
            }),
            "EventSourceToken" => {
                value.len() <= 256
                    && value
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
            }
            "FunctionUrlAuthType" => matches!(value, "NONE" | "AWS_IAM"),
            "SourceArn" => {
                let parts = value.splitn(6, ':').collect::<Vec<_>>();
                value.len() <= 10000
                    && parts.len() == 6
                    && parts[0] == "arn"
                    && (parts[1] == "aws" || parts[1].starts_with("aws-"))
                    && !parts[2].is_empty()
                    && parts[2]
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b == b'-')
                    && (parts[4].is_empty() || account(parts[4]))
                    && !parts[5].is_empty()
                    && !value.chars().any(char::is_whitespace)
            }
            _ => unreachable!(),
        };
        if !valid {
            return Err(invalid(&format!("Invalid {field}")));
        }
        conditions[operator][key] = json!(value);
    }
    if let Some(value) = input.get("InvokedViaFunctionUrl") {
        let value = value
            .as_bool()
            .ok_or_else(|| invalid("InvokedViaFunctionUrl must be boolean"))?;
        conditions["Bool"]["lambda:InvokedViaFunctionUrl"] = json!(value.to_string());
    }
    if !conditions.as_object().expect("conditions").is_empty() {
        result["Condition"] = conditions;
    }
    Ok(result)
}

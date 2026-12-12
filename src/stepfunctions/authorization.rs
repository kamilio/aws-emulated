//! Step Functions uses current IAM policies and the unqualified machine ARN.
use super::*;
use crate::{iam_identity, iam_policy};

#[cfg(feature = "discovery")]
pub(super) async fn resolve(store: &Store, ctx: &Context, services: Option<&crate::discovery::Discovery>) -> Result<Context, Error> {
    let mut ctx = ctx.clone();
    if let Some(snapshot) = iam_identity::resolve(store, &ctx, services, "stepfunctions_iam_sources").await? {
        ctx.identity.as_mut().expect("caller")["_StatesPolicySnapshot"] = snapshot;
    }
    Ok(ctx)
}

pub(super) fn check(db: &Connection, ctx: &Context, action: &str, input: &Value) -> Result<(), Error> {
    let mut caller = ctx.clone();
    let snapshot = if let Some(id) = iam_identity::identity_id(ctx)? {
        let remote: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM stepfunctions_iam_sources WHERE account=?1 AND partition=?2 AND identity_id=?3 AND source='iam')",params![ctx.account,ctx.partition(),id],|r|r.get(0))?;
        let snapshot = if remote {
            ctx.identity.as_ref().and_then(|v|v.get("_StatesPolicySnapshot")).cloned()
                .ok_or_else(||iam_identity::access_denied(ctx,"states:IAM policy lookup","*"))?
        } else { iam_identity::snapshot(db, ctx, id)? };
        if !snapshot["Entity"].is_object() { return Err(iam_identity::access_denied(ctx,"states:IAM policy lookup","*")); }
        snapshot
    } else {
        if caller.identity.is_none() {
            caller.identity = Some(json!({"Arn":format!("arn:{}:iam::{}:root",ctx.partition(),ctx.account),"UserId":ctx.account}));
        }
        json!({"Entity":caller.identity,"Policies":[],"Boundary":null})
    };
    let ctx = &caller;
    let mut conditions = iam_policy::context(ctx, &snapshot["Entity"]);
    let mut keys = Vec::new();
    if matches!(action,"CreateStateMachine" | "CreateActivity" | "TagResource") {
        for (key, value) in tags(input.get("tags"))? {
            conditions.insert(format!("aws:requesttag/{}",key.to_lowercase()),json!(value));
            keys.push(json!(key));
        }
    }
    if action == "UntagResource" { keys.extend(input["tagKeys"].as_array().into_iter().flatten().cloned()); }
    if !keys.is_empty() { conditions.insert("aws:tagkeys".into(),json!(keys)); }
    let mut resources = match action {
        "CreateStateMachine" => vec![arn(ctx,"stateMachine",required(input,"name")?)],
        "CreateActivity" => vec![arn(ctx,"activity",required(input,"name")?)],
        "DescribeActivity" | "DeleteActivity" | "GetActivityTask" => vec![required(input,"activityArn")?.into()],
        "DescribeExecution" | "DescribeStateMachineForExecution" | "GetExecutionHistory" | "StopExecution" | "RedriveExecution" | "ListMapRuns" => vec![required(input,"executionArn")?.into()],
        "DescribeMapRun" | "UpdateMapRun" => vec![required(input,"mapRunArn")?.into()],
        "ListTagsForResource" | "TagResource" | "UntagResource" => vec![required(input,"resourceArn")?.into()],
        "DeleteStateMachineVersion" => vec![required(input,"stateMachineVersionArn")?.into()],
        "DescribeStateMachineAlias" | "DeleteStateMachineAlias" | "UpdateStateMachineAlias" => vec![required(input,"stateMachineAliasArn")?.into()],
        "CreateStateMachineAlias" => Vec::new(),
        "ListExecutions" if input.get("mapRunArn").is_some() => vec![required(input,"mapRunArn")?.into()],
        "DescribeStateMachine" | "UpdateStateMachine" | "DeleteStateMachine" | "StartExecution" | "StartSyncExecution" | "ListExecutions" | "ListStateMachineAliases" | "ListStateMachineVersions" | "PublishStateMachineVersion" => vec![required(input,"stateMachineArn")?.into()],
        _ => vec!["*".into()],
    };
    if matches!(action,"CreateStateMachineAlias" | "UpdateStateMachineAlias") {
        for route in input["routingConfiguration"].as_array().into_iter().flatten() {
            resources.push(required(route,"stateMachineVersionArn")?.into());
        }
    }
    let mut selected: BTreeMap<String, Vec<Value>> = BTreeMap::new();
    for resource in resources {
        let parts = resource.splitn(8, ':').collect::<Vec<_>>();
        if parts.len() == 8 && parts[5] == "stateMachine" {
            selected.entry(parts[..7].join(":")).or_default().push(json!(parts[7]));
        } else { selected.entry(resource).or_default(); }
    }
    for (resource, qualifiers) in selected {
        let mut conditions = conditions.clone();
        if !qualifiers.is_empty() { conditions.insert("states:statemachinequalifier".into(),json!(qualifiers)); }
        conditions.insert("aws:resourceaccount".into(),json!(resource.split(':').nth(4).unwrap_or(&ctx.account)));
        let parts = resource.split(':').collect::<Vec<_>>();
        if parts.len() >= 7 && parts[1] == ctx.partition() && parts[2] == "states" && parts[3] == ctx.region && parts[4] == ctx.account {
            let table = match parts[5] {
                "activity" => Some("stepfunctions_activities"),
                "stateMachine" | "execution" | "express" => Some("stepfunctions_machines"),
                _ => None,
            };
            if let Some(table) = table {
                let name = parts[6].split('/').next().expect("name");
                let tags: Option<String> = db.query_row(&format!("SELECT tags FROM {table} WHERE account=?1 AND region=?2 AND name=?3"),params![ctx.account,ctx.region,name],|r|r.get(0)).optional()?;
                if let Some(tags) = tags {
                    for (key,value) in serde_json::from_str::<BTreeMap<String,Value>>(&tags)? {
                        conditions.insert(format!("aws:resourcetag/{}",key.to_lowercase()),value);
                    }
                }
            }
        }
        let check = |action: &str, resource: &str, conditions: &BTreeMap<String,Value>| {
            let cross = resource != "*" && resource.split(':').nth(4) != Some(&ctx.account);
            if !iam_policy::grants(&snapshot,ctx,action,resource,conditions,&Value::Null,cross)? {
                return Err(iam_identity::access_denied(ctx,action,resource));
            }
            Ok(())
        };
        check(&format!("states:{action}"),&resource,&conditions)?;
        if matches!(action,"CreateActivity" | "CreateStateMachine") && input["tags"].as_array().is_some_and(|v|!v.is_empty()) {
            check("states:TagResource",&resource,&conditions)?;
        }
        if matches!(action,"CreateStateMachine" | "UpdateStateMachine") && input["publish"] == true {
            check("states:PublishStateMachineVersion",&resource,&conditions)?;
        }
        if matches!(action,"CreateStateMachine" | "UpdateStateMachine" | "TestState") && let Some(role) = input["roleArn"].as_str() {
            let mut conditions = conditions.clone();
            conditions.insert("iam:passedtoservice".into(),json!("states.amazonaws.com"));
            conditions.insert("iam:associatedresourcearn".into(),json!(resource));
            check("iam:PassRole",role,&conditions)?;
        }
        if action == "TestState" && input["revealSecrets"] == true { check("states:RevealSecrets","*",&conditions)?; }
    }
    Ok(())
}

use super::*;

pub(super) fn is_activity(resource: &str) -> bool {
    let parts: Vec<_> = resource.split(':').collect();
    parts.get(2) == Some(&"states") && parts.get(5) == Some(&"activity")
}
pub(super) fn get(db: &Connection, ctx: &Context, resource_arn: &str) -> Result<Value, Error> {
    let name = resource(ctx, resource_arn, "activity")?;
    let raw: String = db.query_row("SELECT document FROM stepfunctions_activities WHERE account=?1 AND region=?2 AND name=?3",params![ctx.account,ctx.region,name],|row|row.get(0)).optional()?.ok_or_else(||Error::new("ActivityDoesNotExist", "Activity does not exist"))?;
    Ok(serde_json::from_str(&raw)?)
}
fn token<'a>(runtime: &'a Value, task: &str) -> Option<&'a str> {
    if runtime["task"] == task {
        return runtime["token"].as_str();
    }
    runtime["group"]["active"]
        .as_array()?
        .iter()
        .find_map(|child| token(&child["runtime"], task))
}
fn claim(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let activity = required(input, "activityArn")?;
    get(db, ctx, activity)?;
    let worker = match input.get("workerName") {
        None | Some(Value::Null) => "",
        Some(value) => value
            .as_str()
            .ok_or_else(|| invalid("workerName must be a string"))?,
    };
    if worker.chars().count() > 80 {
        return Err(invalid("workerName exceeds 80 characters"));
    }
    let clock = now();
    let row = db.query_row("SELECT t.id,t.execution,t.input,e.runtime,c.timeout_seconds,c.heartbeat_seconds FROM stepfunctions_tasks t JOIN stepfunctions_callbacks c ON c.task=t.id JOIN stepfunctions_executions e ON e.arn=t.execution WHERE t.resource=?1 AND c.submitted IS NULL AND t.outcome IS NULL AND e.status='RUNNING' AND COALESCE(json_extract(e.document,'$.redriveDate'),e.created)+COALESCE(json_extract(json_extract(e.snapshot,'$.definition'),'$.TimeoutSeconds'),31536000)>?2 ORDER BY t.rowid LIMIT 1",params![activity,clock],|row|Ok((row.get::<_,String>(0)?,row.get::<_,String>(1)?,row.get::<_,String>(2)?,row.get::<_,String>(3)?,row.get::<_,i64>(4)?,row.get::<_,Option<i64>>(5)?))).optional()?;
    let Some((task, execution, input, runtime, timeout, heartbeat)) = row else {
        return Ok(json!({"taskToken":""}));
    };
    let runtime: Value = serde_json::from_str(&runtime)?;
    let token =
        token(&runtime, &task).ok_or_else(|| Error::internal("Activity task token is missing"))?;
    let deadline = clock + timeout as f64;
    let next = clock + heartbeat.unwrap_or(timeout) as f64;
    db.execute(
        "UPDATE stepfunctions_tasks SET claimed=1,deadline=?2 WHERE id=?1",
        params![task, deadline],
    )?;
    db.execute(
        "UPDATE stepfunctions_callbacks SET submitted=?2,heartbeat=?3 WHERE task=?1",
        params![task, clock, heartbeat.map(|seconds| clock + seconds as f64)],
    )?;
    metrics::claimed(db, ctx, &task, activity)?;
    executions::task_history(
        db,
        &execution,
        activity,
        "Started",
        json!({"workerName":worker}),
        ctx,
    )?;
    db.execute(
        "UPDATE stepfunctions_executions SET available=MIN(available,?2) WHERE arn=?1",
        params![execution, next],
    )?;
    Ok(json!({"taskToken":token,"input":input}))
}
pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    match action {
        "CreateActivity" => {
            let n = required(input, "name")?;
            name(n)?;
            let initial_tags = tags(input.get("tags"))?;
            if let Some(encryption) = input.get("encryptionConfiguration")
                && encryption["type"] != "AWS_OWNED_KEY"
            {
                return Err(Error::unsupported("Activity customer-managed encryption"));
            }
            let activity = arn(ctx, "activity", n);
            let doc = match get(db, ctx, &activity) {
                Ok(doc) => doc,
                Err(error) if error.code == "ActivityDoesNotExist" => {
                    let doc = json!({"activityArn":activity,"name":n,"creationDate":now(),"encryptionConfiguration":{"type":"AWS_OWNED_KEY"}});
                    db.execute("INSERT INTO stepfunctions_activities(account,region,name,document,tags) VALUES(?1,?2,?3,?4,?5)",params![ctx.account,ctx.region,n,doc.to_string(),serde_json::to_string(&initial_tags)?])?;
                    doc
                }
                Err(error) => return Err(error),
            };
            Ok(json!({"activityArn":doc["activityArn"],"creationDate":doc["creationDate"]}))
        }
        "DescribeActivity" => get(db, ctx, required(input, "activityArn")?),
        "DeleteActivity" => {
            let n = resource(ctx, required(input, "activityArn")?, "activity")?;
            db.execute(
                "DELETE FROM stepfunctions_activities WHERE account=?1 AND region=?2 AND name=?3",
                params![ctx.account, ctx.region, n],
            )?;
            Ok(json!({}))
        }
        "ListActivities" => {
            let mut statement = db.prepare("SELECT document FROM stepfunctions_activities WHERE account=?1 AND region=?2 ORDER BY name")?;
            let mut activities = Vec::new();
            for raw in statement.query_map(params![ctx.account, ctx.region], |row| {
                row.get::<_, String>(0)
            })? {
                let doc: Value = serde_json::from_str(&raw?)?;
                activities.push(json!({"activityArn":doc["activityArn"],"name":doc["name"],"creationDate":doc["creationDate"]}));
            }
            page(ctx, action, input, activities, "activities")
        }
        "GetActivityTask" => claim(db, ctx, input),
        "TagResource" | "UntagResource" | "ListTagsForResource" => {
            let activity = required(input, "resourceArn")?;
            let doc = get(db, ctx, activity)?;
            let n = required(&doc, "name")?;
            let raw: String = db.query_row("SELECT tags FROM stepfunctions_activities WHERE account=?1 AND region=?2 AND name=?3",params![ctx.account,ctx.region,n],|row|row.get(0))?;
            let mut saved: BTreeMap<String, String> = serde_json::from_str(&raw)?;
            if action == "ListTagsForResource" {
                return Ok(
                    json!({"tags":saved.into_iter().map(|(key,value)|json!({"key":key,"value":value})).collect::<Vec<_>>()}),
                );
            }
            if action == "TagResource" {
                saved.extend(tags(Some(&input["tags"]))?);
            } else {
                for key in input["tagKeys"]
                    .as_array()
                    .ok_or_else(|| invalid("tagKeys is required"))?
                {
                    saved.remove(
                        key.as_str()
                            .ok_or_else(|| invalid("Tag key must be a string"))?,
                    );
                }
            }
            if saved.len() > 50 {
                return Err(invalid("At most 50 tags"));
            }
            db.execute("UPDATE stepfunctions_activities SET tags=?4 WHERE account=?1 AND region=?2 AND name=?3",params![ctx.account,ctx.region,n,serde_json::to_string(&saved)?])?;
            Ok(json!({}))
        }
        _ => Err(Error::unsupported(action)),
    }
}

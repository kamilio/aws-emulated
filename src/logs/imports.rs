//! CloudTrail Lake imports share the Logs transfer worker and persist each batch atomically.
use super::*;
mod list;

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    match action {
        "DescribeImportTasks" | "DescribeImportTaskBatches" => {
            list::describe(db, ctx, action, input)
        }
        "CancelImportTask" => {
            let id = required(input, "importId")?;
            let raw: String = db
                .query_row(
                    "SELECT document FROM logs_imports WHERE id=?1 AND account=?2 AND region=?3",
                    params![id, ctx.account, ctx.region],
                    |r| r.get(0),
                )
                .optional()?
                .ok_or_else(|| Error::new("ResourceNotFoundException", "Import task not found"))?;
            let mut doc: Value = serde_json::from_str(&raw)?;
            if doc["importStatus"] != "IN_PROGRESS" {
                return Err(Error::new(
                    "InvalidOperationException",
                    "Import is no longer active",
                ));
            }
            finish(db, id, "CANCELLED", None)?;
            doc["importStatus"] = json!("CANCELLED");
            doc["lastUpdatedTime"] = json!(now());
            doc.as_object_mut().unwrap().retain(|key, _| {
                matches!(
                    key.as_str(),
                    "importId"
                        | "importStatus"
                        | "importStatistics"
                        | "creationTime"
                        | "lastUpdatedTime"
                )
            });
            Ok(doc)
        }
        #[cfg(feature = "cloudtrail")]
        "CreateImportTask" => create(db, ctx, input),
        _ => Err(Error::unsupported(
            "CloudTrail Lake imports require the CloudTrail module",
        )),
    }
}

fn finish(db: &Connection, id: &str, status: &str, error: Option<&str>) -> Result<(), Error> {
    let patch = json!({"importStatus":status,"lastUpdatedTime":now(),"errorMessage":error});
    db.execute("UPDATE logs_imports SET status=?2,document=json_patch(document,?3) WHERE id=?1 AND status='IN_PROGRESS'",params![id,status,patch.to_string()])?;
    let batch = json!({"status":status,"errorMessage":error});
    db.execute("UPDATE logs_import_batches SET status=?2,document=json_patch(document,?3) WHERE task=?1 AND status='IN_PROGRESS'",params![id,status,batch.to_string()])?;
    Ok(())
}

#[cfg(feature = "cloudtrail")]
fn create(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let source = required(input, "importSourceArn")?;
    let Some((prefix, uuid)) = source.split_once(":eventdatastore/") else {
        return Err(invalid("Invalid import source ARN"));
    };
    if !prefix.starts_with("arn:")
        || !prefix.contains(":cloudtrail:")
        || uuid::Uuid::parse_str(uuid).is_err()
    {
        return Err(invalid("Invalid event data store ARN"));
    }
    let role = required(input, "importRoleArn")?;
    let prefix = format!("arn:{}:iam::{}:role/", ctx.partition(), ctx.account);
    if !role
        .strip_prefix(&prefix)
        .is_some_and(|s| !s.is_empty() && !s.contains([' ', ':']))
    {
        return Err(invalid("Expected an import role in this account"));
    }
    let raw: String = db
        .query_row(
            "SELECT document FROM cloudtrail_stores WHERE arn=?1 AND account=?2 AND region=?3",
            params![source, ctx.account, ctx.region],
            |r| r.get(0),
        )
        .optional()?
        .ok_or_else(|| {
            Error::new(
                "ResourceNotFoundException",
                "CloudTrail event data store not found",
            )
        })?;
    let lake: Value = serde_json::from_str(&raw)?;
    if lake["Status"] != "ENABLED" {
        return Err(Error::new(
            "InvalidOperationException",
            "CloudTrail event data store must be enabled",
        ));
    }
    let created = now();
    let oldest = created
        - lake["RetentionPeriod"]
            .as_i64()
            .ok_or_else(|| invalid("Missing store retention"))?
            * 86400000;
    let filter = &input["importFilter"];
    if !filter.is_null() && !filter.is_object() {
        return Err(invalid("Invalid import filter"));
    }
    let time = |key: &str, default: i64| {
        filter.get(key).map_or(Ok(default), |v| {
            v.as_i64()
                .ok_or_else(|| invalid("Expected timestamp in milliseconds"))
        })
    };
    let start = time("startEventTime", oldest)?;
    let end = time("endEventTime", created)?;
    if start < oldest || start > end || end > created {
        return Err(invalid(
            "Import range must be within event data store retention",
        ));
    }
    let active: i64 = db.query_row(
        "SELECT count(*) FROM logs_imports WHERE account=?1 AND status='IN_PROGRESS'",
        [&ctx.account],
        |r| r.get(0),
    )?;
    if active >= 3 {
        return Err(Error::new(
            "ThrottlingException",
            "At most three concurrent imports per account",
        ));
    }
    let name = format!("/aws/cloudtrail/{}", uuid);
    create_group(db, ctx, &name, "STANDARD", false, None, &json!({}), false).map_err(|e| {
        if e.code == "ResourceAlreadyExistsException" {
            Error::new("ConflictException", "Import destination already exists")
        } else {
            e
        }
    })?;
    let (group_id, group) = group(db, ctx, &name)?;
    let id = uuid::Uuid::new_v4().to_string();
    dispatch(
        db,
        ctx,
        "CreateLogStream",
        &json!({"logGroupName":name,"logStreamName":id}),
    )?;
    let response =
        json!({"importId":id,"importDestinationArn":group["logGroupArn"],"creationTime":created});
    let mut doc = response.clone();
    doc["importSourceArn"] = json!(source);
    doc["importStatus"] = json!("IN_PROGRESS");
    doc["importStatistics"] = json!({"bytesImported":0});
    doc["lastUpdatedTime"] = json!(created);
    if filter.is_object() {
        doc["importFilter"] = filter.clone()
    }
    db.execute("INSERT INTO logs_imports(id,account,region,source,group_id,created,status,document,start,end,high_water) VALUES(?1,?2,?3,?4,?5,?6,'IN_PROGRESS',?7,?8,?9,(SELECT coalesce(max(rowid),0) FROM cloudtrail_store_events))",params![id,ctx.account,ctx.region,source,group_id,created,doc.to_string(),start,end])?;
    batch(db, &id, 1)?;
    Ok(response)
}

#[cfg(feature = "cloudtrail")]
fn batch(db: &Connection, id: &str, number: i64) -> Result<(), Error> {
    db.execute("INSERT INTO logs_import_batches(task,number,status,document) VALUES(?1,?2,'IN_PROGRESS',?3)",params![id,number,json!({"batchId":format!("{id}-{number}"),"status":"IN_PROGRESS"}).to_string()])?;
    Ok(())
}

#[cfg(feature = "cloudtrail")]
pub(super) fn tick(store: &Store) -> Result<(), Error> {
    let ids = {
        let db = store.lock()?;
        let mut stmt=db.prepare_cached("SELECT id FROM logs_imports WHERE status='IN_PROGRESS' AND created<=?1 ORDER BY created,id")?;
        stmt.query_map([now() - 500], |r| r.get::<_, String>(0))?
            .collect::<Result<Vec<_>, _>>()?
    };
    for id in ids {
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        match step(&tx, &id) {
            Ok(()) => tx.commit()?,
            Err(e) => {
                tx.rollback()?;
                if e.status.is_server_error() {
                    tracing::warn!(%e, %id, "Logs import batch will retry");
                    continue;
                }
                let tx = db.transaction()?;
                finish(&tx, &id, "FAILED", Some(&e.message))?;
                tx.commit()?;
            }
        }
    }
    Ok(())
}

#[cfg(feature = "cloudtrail")]
fn step(db: &Connection, id: &str) -> Result<(), Error> {
    let Some((account,region,group_id,source,start,end,high_water,mut time,mut cursor,number))=db.query_row(
 "SELECT account,region,group_id,source,start,end,high_water,cursor_time,cursor_id,batch FROM logs_imports WHERE id=?1 AND status='IN_PROGRESS'",[id],
 |r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,String>(2)?,r.get::<_,String>(3)?,r.get::<_,i64>(4)?,r.get::<_,i64>(5)?,r.get::<_,i64>(6)?,r.get::<_,f64>(7)?,r.get::<_,i64>(8)?,r.get::<_,i64>(9)?))).optional()? else{return Ok(())};
    let ctx = Context {
        account,
        region,
        endpoint: String::new(),
        identity: None,
        access_key: String::new(),
    };
    let name: String = db
        .query_row(
            "SELECT name FROM logs_groups WHERE id=?1",
            [group_id],
            |r| r.get(0),
        )
        .optional()?
        .ok_or_else(group_not_found)?;
    if !db.query_row(
        "SELECT EXISTS(SELECT 1 FROM cloudtrail_stores WHERE arn=?1 AND deleted IS NULL)",
        [&source],
        |r| r.get::<_, bool>(0),
    )? {
        return Err(invalid("Source event data store removed"));
    }
    let mut stmt=db.prepare_cached("SELECT time,rowid,document FROM cloudtrail_store_events WHERE arn=?1 AND time>=max(?2,?5) AND time<=?3 AND rowid<=?4 AND (time,rowid)>(?5,?6) ORDER BY time,rowid LIMIT 101")?;
    let mut rows = stmt.query(params![
        source,
        start as f64 / 1000.,
        end as f64 / 1000.,
        high_water,
        time,
        cursor
    ])?;
    let mut events = Vec::new();
    let mut bytes = 0;
    let mut first = None;
    let mut more = false;
    while let Some(row) = rows.next()? {
        let stamp: f64 = row.get(0)?;
        let ms = (stamp * 1000.).round() as i64;
        let message: String = row.get(2)?;
        if events.len() == 100
            || bytes + message.len() + 26 * (events.len() + 1) > 1048576
            || ms - *first.get_or_insert(ms) >= 86400000
        {
            more = true;
            break;
        }
        bytes += message.len();
        time = stamp;
        cursor = row.get(1)?;
        events.push(json!({"timestamp":ms,"message":message}));
    }
    drop(rows);
    if !events.is_empty() {
        let result = events::put(
            db,
            &ctx,
            &json!({"logGroupName":name,"logStreamName":id,"logEvents":events}),
            Vec::new(),
            true,
        )?;
        if result.get("rejectedLogEventsInfo").is_some() {
            return Err(invalid("Imported events outside destination retention"));
        }
    }
    db.execute("UPDATE logs_imports SET document=json_set(document,'$.importStatistics.bytesImported',json_extract(document,'$.importStatistics.bytesImported')+?2,'$.lastUpdatedTime',?3),cursor_time=?4,cursor_id=?5,batch=batch+1 WHERE id=?1",params![id,bytes as i64,now(),time,cursor])?;
    if more {
        db.execute("UPDATE logs_import_batches SET status='COMPLETED',document=json_set(document,'$.status','COMPLETED') WHERE task=?1 AND number=?2",params![id,number])?;
        batch(db, id, number + 1)
    } else {
        finish(db, id, "COMPLETED", None)
    }
}

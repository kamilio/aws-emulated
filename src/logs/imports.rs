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
        "CreateImportTask" => {
            let snapshot = crate::cloudtrail::imports::read(
                db,
                ctx,
                &json!({"source":required(input,"importSourceArn")?}),
            )?;
            create(db, ctx, input, &snapshot, false)
        }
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

#[cfg(feature = "discovery")]
pub(super) async fn create_discovered(
    store: &Store,
    ctx: &Context,
    input: &Value,
    services: &crate::discovery::Discovery,
) -> Result<Value, Error> {
    let snapshot = services
        .json(
            ctx,
            "cloudtrail",
            "AwsEmulatedCloudTrail.ReadImport",
            &json!({"source":required(input,"importSourceArn")?}),
        )
        .await?;
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    authorization::check(&tx, ctx, "CreateImportTask", input)?;
    let result = create(&tx, ctx, input, &snapshot, true)?;
    tx.commit()?;
    Ok(result)
}

#[cfg(feature = "discovery")]
fn create(
    db: &Connection,
    ctx: &Context,
    input: &Value,
    snapshot: &Value,
    remote: bool,
) -> Result<Value, Error> {
    let source = required(input, "importSourceArn")?;
    let uuid = source.rsplit('/').next().unwrap();
    let lake = &snapshot["lake"];
    let high_water = snapshot["highWater"]
        .as_i64()
        .ok_or_else(|| invalid("Missing import snapshot"))?;
    let role = required(input, "importRoleArn")?;
    let prefix = format!("arn:{}:iam::{}:role/", ctx.partition(), ctx.account);
    if !role
        .strip_prefix(&prefix)
        .is_some_and(|s| !s.is_empty() && !s.contains([' ', ':']))
    {
        return Err(invalid("Expected an import role in this account"));
    }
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
    db.execute("INSERT INTO logs_imports(id,account,region,source,group_id,created,status,document,start,end,high_water,remote) VALUES(?1,?2,?3,?4,?5,?6,'IN_PROGRESS',?7,?8,?9,?10,?11)",params![id,ctx.account,ctx.region,source,group_id,created,doc.to_string(),start,end,high_water,remote])?;
    batch(db, &id, 1)?;
    Ok(response)
}

#[cfg(feature = "discovery")]
fn batch(db: &Connection, id: &str, number: i64) -> Result<(), Error> {
    db.execute("INSERT INTO logs_import_batches(task,number,status,document) VALUES(?1,?2,'IN_PROGRESS',?3)",params![id,number,json!({"batchId":format!("{id}-{number}"),"status":"IN_PROGRESS"}).to_string()])?;
    Ok(())
}

#[cfg(feature = "discovery")]
struct Pending {
    id: String,
    ctx: Context,
    number: i64,
    request: Value,
}

#[cfg(feature = "discovery")]
fn pending(store: &Store, remote: bool) -> Result<Vec<Pending>, Error> {
    let db = store.lock()?;
    let mut stmt=db.prepare_cached("SELECT id,account,region,batch,source,start,end,high_water,cursor_time,cursor_id
        FROM logs_imports WHERE remote=?1 AND status='IN_PROGRESS' AND created<=?2 ORDER BY created,id")?;
    Ok(stmt.query_map(params![remote,now()-500],|r|Ok(Pending{
        id:r.get(0)?,
        ctx:Context{account:r.get(1)?,region:r.get(2)?,endpoint:String::new(),identity:None,access_key:String::new()},
        number:r.get(3)?,
        request:json!({"source":r.get::<_,String>(4)?,"start":r.get::<_,i64>(5)?,"end":r.get::<_,i64>(6)?,
            "highWater":r.get::<_,i64>(7)?,"time":(r.get::<_,f64>(8)?*1000.).round() as i64,"cursor":r.get::<_,i64>(9)?}),
    }))?.collect::<Result<Vec<_>,_>>()?)
}

#[cfg(feature = "cloudtrail")]
pub(super) fn tick(store: &Store) -> Result<(), Error> {
    for item in pending(store, false)? {
        apply(store, &item, None)?;
    }
    Ok(())
}

#[cfg(feature = "discovery")]
pub(super) async fn poll(store: &std::sync::Weak<Store>, services: &crate::discovery::Discovery) {
    use futures_util::StreamExt;
    loop {
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        let Some(owner) = store.upgrade() else { break };
        let items = match pending(&owner, true) {
            Ok(items) => items,
            Err(error) => {
                tracing::warn!(%error,"Cannot list pending imports");
                continue;
            }
        };
        drop(owner);
        futures_util::stream::iter(items)
            .for_each_concurrent(8, |item| async move {
                let page = services
                    .json(
                        &item.ctx,
                        "cloudtrail",
                        "AwsEmulatedCloudTrail.ReadImport",
                        &item.request,
                    )
                    .await;
                if let Some(store) = store.upgrade()
                    && let Err(error) = apply(&store, &item, Some(page))
                {
                    tracing::warn!(%error,"Logs import checkpoint will retry");
                }
            })
            .await;
    }
}

#[cfg(feature = "discovery")]
fn apply(store: &Store, item: &Pending, remote: Option<Result<Value, Error>>) -> Result<(), Error> {
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    // A cancellation or another worker can advance the task during the owner read.
    let name: Option<Option<String>> = tx
        .query_row(
            "SELECT g.name FROM logs_imports i LEFT JOIN logs_groups g ON g.id=i.group_id
        WHERE i.id=?1 AND i.batch=?2 AND i.status='IN_PROGRESS'",
            params![item.id, item.number],
            |r| r.get(0),
        )
        .optional()?;
    let Some(name) = name else { return Ok(()) };
    let page = match remote {
        Some(result) => result,
        #[cfg(feature = "cloudtrail")]
        None => crate::cloudtrail::imports::read(&tx, &item.ctx, &item.request),
        #[cfg(not(feature = "cloudtrail"))]
        None => return Ok(()),
    };
    match page.and_then(|page| step(&tx, item, name.ok_or_else(group_not_found)?, page)) {
        Ok(()) => tx.commit()?,
        Err(e) => {
            tx.rollback()?;
            if e.status.is_server_error() || e.code == "ServiceDisabled" {
                tracing::warn!(%e,id=%item.id,"Logs import batch will retry");
                return Ok(());
            }
            let tx = db.transaction()?;
            finish(&tx, &item.id, "FAILED", Some(&e.message))?;
            tx.commit()?;
        }
    }
    Ok(())
}

#[cfg(feature = "discovery")]
fn step(db: &Connection, item: &Pending, name: String, page: Value) -> Result<(), Error> {
    let Pending {
        id, ctx, number, ..
    } = item;
    let events = page["events"]
        .as_array()
        .ok_or_else(|| invalid("Missing import events"))?;
    let time = page["time"]
        .as_i64()
        .ok_or_else(|| invalid("Missing import timestamp"))?;
    let cursor = page["cursor"]
        .as_i64()
        .ok_or_else(|| invalid("Missing import cursor"))?;
    let more = page["more"]
        .as_bool()
        .ok_or_else(|| invalid("Missing import batch status"))?;
    let bytes = events
        .iter()
        .filter_map(|e| e["message"].as_str())
        .map(str::len)
        .sum::<usize>();
    if !events.is_empty() {
        let result = events::put(
            db,
            ctx,
            &json!({"logGroupName":name,"logStreamName":id,"logEvents":events}),
            Vec::new(),
            true,
        )?;
        if result.get("rejectedLogEventsInfo").is_some() {
            return Err(invalid("Imported events outside destination retention"));
        }
    }
    db.execute("UPDATE logs_imports SET document=json_set(document,'$.importStatistics.bytesImported',json_extract(document,'$.importStatistics.bytesImported')+?2,'$.lastUpdatedTime',?3),cursor_time=?4,cursor_id=?5,batch=batch+1 WHERE id=?1",params![id,bytes as i64,now(),time as f64 / 1000.,cursor])?;
    if more {
        db.execute("UPDATE logs_import_batches SET status='COMPLETED',document=json_set(document,'$.status','COMPLETED') WHERE task=?1 AND number=?2",params![id,number])?;
        batch(db, id, number + 1)
    } else {
        finish(db, id, "COMPLETED", None)
    }
}

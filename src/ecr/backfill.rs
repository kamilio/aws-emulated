use super::*;

const ID: &str = "replicationBackfillId";

fn start(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let destination = &input["destination"];
    let region = required(destination, "region")?;
    let config = replication::configuration(db, ctx)?;
    if destination["registryId"] != ctx.account
        || !config["rules"].as_array().into_iter().flatten().any(|r| {
            r["destinations"]
                .as_array()
                .is_some_and(|ds| ds.contains(destination))
        })
    {
        return Err(invalid(
            "Destination is not in the replication configuration",
        ));
    }
    let (active,duplicate):(i64,bool)=db.query_row(
        "SELECT count(*),count(*) FILTER (WHERE json_extract(document,'$.destination.region')=?3)>0
         FROM ecr_backfills WHERE account=?1 AND region=?2 AND json_extract(document,'$.endedAt') IS NULL",
         params![ctx.account,ctx.region,region],|r|Ok((r.get(0)?,r.get(1)?)))?;
    if duplicate {
        return Err(Error::new(
            "ReplicationBackfillInProgressException",
            "Destination already has an active backfill",
        ));
    }
    if active >= 10 {
        return Err(Error::new(
            "LimitExceededException",
            "Registry already has 10 active backfills",
        ));
    }
    let id = uuid::Uuid::new_v4().to_string();
    let mut job = json!({ID:id,"destination":destination,"status":"PREPARING","startedAt":now()});
    db.execute(
        "INSERT INTO ecr_backfills(id,account,region,document) VALUES(?1,?2,?3,?4)",
        params![id, ctx.account, ctx.region, job.to_string()],
    )?;
    // Snapshot the source identity, not just its name: a recreated repository is a different source.
    let mut repos = db.prepare(
        "SELECT id,name FROM ecr_repositories WHERE account=?1 AND region=?2 ORDER BY name",
    )?;
    let mut queue=db.prepare("INSERT INTO ecr_backfill_images(job,source,name,digest,tag)
      SELECT ?1,i.repository,?2,i.digest,t.tag FROM ecr_images i LEFT JOIN ecr_image_tags t
      ON i.repository=t.repository AND i.digest=t.digest WHERE i.repository=?3 AND NOT EXISTS(SELECT 1 FROM ecr_storage s WHERE s.repository=i.repository AND s.digest=i.digest AND s.activated IS NULL) ORDER BY i.pushed,i.digest,t.tag")?;
    for row in repos.query_map(params![ctx.account, ctx.region], |r| {
        Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?))
    })? {
        let (source, name) = row?;
        if replication::destinations(&config, &name, false)?.contains(region) {
            queue.execute(params![id, name, source])?;
        }
    }
    job["registryId"] = json!(ctx.account);
    Ok(job)
}

pub(super) fn api(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if action == "StartReplicationBackfill" {
        return start(db, ctx, input);
    }
    if action == "ListReplicationBackfills" {
        let mut query = input.clone();
        if query.get("maxResults").is_none() {
            query["maxResults"] = json!(50);
        }
        if query["maxResults"].as_u64().is_some_and(|n| n > 50) {
            return Err(invalid("maxResults must not exceed 50"));
        }
        let mut stmt = db.prepare(
            "SELECT document FROM ecr_backfills WHERE account=?1 AND region=?2 ORDER BY id",
        )?;
        let jobs = stmt
            .query_map(params![ctx.account, ctx.region], |r| r.get::<_, String>(0))?
            .map(|row| Ok(serde_json::from_str(&row?)?))
            .collect::<Result<Vec<Value>, Error>>()?;
        let mut result = page(ctx, action, &query, Value::Null, jobs, ID)?;
        result["registryId"] = json!(ctx.account);
        result["backfills"] = result.as_object_mut().unwrap().remove("values").unwrap();
        return Ok(result);
    }
    let id = required(input, ID)?;
    let stored: String = db
        .query_row(
            "SELECT document FROM ecr_backfills WHERE id=?1 AND account=?2 AND region=?3",
            params![id, ctx.account, ctx.region],
            |r| r.get(0),
        )
        .optional()?
        .ok_or_else(|| {
            Error::new(
                "ReplicationBackfillNotFoundException",
                "Backfill does not exist",
            )
        })?;
    let mut job: Value = serde_json::from_str(&stored)?;
    if action == "StopReplicationBackfill" {
        if !matches!(job["status"].as_str(), Some("PREPARING" | "IN_PROGRESS")) {
            return Err(Error::new(
                "ReplicationBackfillInvalidStatusException",
                "Backfill is not running",
            ));
        }
        job["status"] = json!("STOPPING");
        save(db, &job)?;
        job.as_object_mut().unwrap().remove("progress");
    } else {
        let filter = input
            .get("resultStatusFilter")
            .map(|_| required(input, "resultStatusFilter"))
            .transpose()?;
        if filter.is_some_and(|f| !matches!(f, "FAILED" | "COMPLETE")) {
            return Err(invalid("Invalid resultStatusFilter"));
        }
        let limit = input
            .get("maxResults")
            .map(|n| {
                n.as_u64()
                    .filter(|n| (1..=1000).contains(n))
                    .ok_or_else(|| invalid("Invalid maxResults"))
            })
            .transpose()?
            .unwrap_or(100);
        let mut after = 0;
        if let Some(token) = input.get("nextToken") {
            let decoded = token
                .as_str()
                .and_then(|s| URL_SAFE_NO_PAD.decode(s).ok())
                .and_then(|b| serde_json::from_slice::<(String, Option<String>, i64)>(&b).ok())
                .filter(|(job_id, status, seq)| {
                    job_id == id && status.as_deref() == filter && *seq > 0
                })
                .ok_or_else(|| invalid("Invalid nextToken"))?;
            after = decoded.2;
        }
        if job.get("endedAt").is_some() {
            let mut stmt=db.prepare("SELECT seq,name,digest,tag,status,failure FROM ecr_backfill_images
                WHERE job=?1 AND seq>?2 AND status IS NOT NULL AND (?3 IS NULL OR status=?3) ORDER BY seq LIMIT ?4")?;
            let mut rows = stmt.query(params![id, after, filter, limit as i64 + 1])?;
            let mut results = Vec::new();
            while let Some(row) = rows.next()? {
                if results.len() == limit as usize {
                    job["nextToken"] =
                        json!(URL_SAFE_NO_PAD.encode(serde_json::to_vec(&(id, filter, after))?));
                    break;
                }
                after = row.get(0)?;
                let mut item = json!({"repositoryName":row.get::<_,String>(1)?,"imageId":{"imageDigest":row.get::<_,String>(2)?},"status":row.get::<_,String>(4)?});
                if let Some(tag) = row.get::<_, Option<String>>(3)? {
                    item["imageId"]["imageTag"] = json!(tag);
                }
                if let Some(code) = row.get::<_, Option<String>>(5)? {
                    item["failureCode"] = json!(code);
                }
                results.push(item);
            }
            job["results"] = json!(results);
        }
    }
    job["registryId"] = json!(ctx.account);
    Ok(job)
}

fn save(db: &Connection, job: &Value) -> Result<(), Error> {
    db.execute(
        "UPDATE ecr_backfills SET document=?1 WHERE id=?2",
        params![job.to_string(), required(job, ID)?],
    )?;
    Ok(())
}

// One bounded transaction per job leaves room for stop requests and other services.
pub fn advance_backfills(store: &Store, endpoint: &str) -> Result<(), Error> {
    let jobs = {
        let db = store.lock()?;
        db.execute(
            "DELETE FROM ecr_backfills WHERE json_extract(document,'$.endedAt')<?1",
            [now() - 90. * 86400.],
        )?;
        let mut stmt = db.prepare(
            "SELECT id FROM ecr_backfills WHERE json_extract(document,'$.endedAt') IS NULL",
        )?;
        stmt.query_map([], |r| r.get::<_, String>(0))?
            .collect::<Result<Vec<_>, _>>()?
    };
    for id in jobs {
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        let (account, region, document): (String, String, String) = tx.query_row(
            "SELECT account,region,document FROM ecr_backfills WHERE id=?1",
            [&id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )?;
        let ctx = Context {
            account,
            region,
            endpoint: endpoint.into(),
            identity: None,
            access_key: String::new(),
        };
        let mut job: Value = serde_json::from_str(&document)?;
        match required(&job, "status")? {
            "STOPPING" => job["status"] = json!("STOPPED"),
            "PREPARING" => {
                let total: i64 = tx.query_row(
                    "SELECT count(*) FROM ecr_backfill_images WHERE job=?1",
                    [&id],
                    |r| r.get(0),
                )?;
                job["progress"] = json!({"totalReplicationCount":total,"completedReplicationCount":0,"failedReplicationCount":0,"failureCodes":[]});
                job["status"] = json!("IN_PROGRESS");
            }
            "IN_PROGRESS" => {
                let target = Context {
                    region: required(&job["destination"], "region")?.into(),
                    ..ctx.clone()
                };
                batch(&tx, &target, &id, &mut job)?;
            }
            _ => continue,
        }
        if job["status"] != "IN_PROGRESS" {
            job["endedAt"] = json!(now());
            #[cfg(feature = "eventbridge")]
            notify(&tx, &ctx, &job)?;
            tx.execute(
                "DELETE FROM ecr_backfill_images WHERE job=?1 AND status IS NULL",
                [&id],
            )?;
        }
        save(&tx, &job)?;
        tx.commit()?;
    }
    Ok(())
}

fn batch(db: &Connection, target: &Context, id: &str, job: &mut Value) -> Result<(), Error> {
    let mut stmt=db.prepare("SELECT seq,source,name,digest,tag FROM ecr_backfill_images WHERE job=?1 AND status IS NULL ORDER BY seq LIMIT 32")?;
    let items = stmt
        .query_map([id], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, Option<String>>(4)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    let mut ok = job["progress"]["completedReplicationCount"]
        .as_u64()
        .unwrap_or_default();
    let mut failed = job["progress"]["failedReplicationCount"]
        .as_u64()
        .unwrap_or_default();
    for (seq, source, name, digest, tag) in items {
        let exists: bool = db.query_row(
            "SELECT EXISTS(SELECT 1 FROM ecr_images WHERE repository=?1 AND digest=?2)
               AND (?3 IS NULL OR EXISTS(SELECT 1 FROM ecr_image_tags WHERE repository=?1 AND digest=?2 AND tag=?3))",
            params![source, digest,tag],
            |r| r.get(0),
        )?;
        let failure = if exists {
            replication::replicate(db, target, &name, source, &digest, tag.as_deref())?
        } else {
            Some("ImageNotFoundException".into())
        };
        let status = if let Some(code) = &failure {
            failed += 1;
            let codes = job["progress"]["failureCodes"].as_array_mut().unwrap();
            if !codes.iter().any(|c| c == code) {
                codes.push(json!(code));
            }
            "FAILED"
        } else {
            ok += 1;
            "COMPLETE"
        };
        db.execute(
            "UPDATE ecr_backfill_images SET status=?1,failure=?2 WHERE seq=?3",
            params![status, failure, seq],
        )?;
        if ok + failed >= 100 && failed >= ok {
            job["status"] = json!("FAILED");
            job["failureCode"] = json!("FailureThresholdExceeded");
            break;
        }
    }
    job["progress"]["completedReplicationCount"] = json!(ok);
    job["progress"]["failedReplicationCount"] = json!(failed);
    if job["status"] == "IN_PROGRESS" && job["progress"]["totalReplicationCount"] == ok + failed {
        job["status"] = json!("COMPLETE");
    }
    Ok(())
}

#[cfg(feature = "eventbridge")]
fn notify(db: &Connection, ctx: &Context, job: &Value) -> Result<(), Error> {
    let timestamp = |field: &str| -> Result<String, Error> {
        let seconds = job[field]
            .as_f64()
            .ok_or_else(|| Error::internal("Missing backfill timestamp"))?;
        chrono::DateTime::from_timestamp_millis((seconds * 1000.).round() as i64)
            .map(|t| t.to_rfc3339_opts(chrono::SecondsFormat::Millis, true))
            .ok_or_else(|| Error::internal("Invalid backfill timestamp"))
    };
    let mut detail = json!({
        "destination":{"region":job["destination"]["region"],"registry-id":ctx.account},
        "replication-backfill-id":job[ID],"status":job["status"],
        "started-at":timestamp("startedAt")?,"ended-at":timestamp("endedAt")?
    });
    if let Some(p) = job.get("progress") {
        detail["progress"] = json!({"number-of-replications":p["totalReplicationCount"],
            "number-of-replications-completed":p["completedReplicationCount"],
            "number-of-replications-failed":p["failedReplicationCount"],"failure-codes":p["failureCodes"]});
    }
    if let Some(code) = job.get("failureCode") {
        detail["failure-code"] = code.clone();
    }
    let event = json!({"version":"0","id":uuid::Uuid::new_v4().to_string(),"detail-type":"ECR Replication Backfill",
        "source":"aws.ecr","account":ctx.account,"time":timestamp("endedAt")?,"region":ctx.region,"resources":[],"detail":detail});
    crate::eventbridge::route(db, ctx, "default", &event, false, 0)?;
    Ok(())
}

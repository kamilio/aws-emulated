use super::*;
use std::collections::BTreeSet;

fn positive(value: &Value, name: &str) -> Result<i64, Error> {
    value[name]
        .as_i64()
        .filter(|n| (1..=i32::MAX as i64).contains(n))
        .ok_or_else(|| invalid(format!("{name} must be a positive 32-bit integer")))
}
fn parse(text: &str) -> Result<Value, Error> {
    if !(100..=30720).contains(&text.len()) {
        return Err(invalid("Lifecycle policy must contain 100 to 30720 bytes"));
    }
    let document: Value =
        serde_json::from_str(text).map_err(|_| invalid("Invalid lifecycle policy JSON"))?;
    let rules = document["rules"]
        .as_array()
        .filter(|rules| !rules.is_empty() && rules.len() <= 50)
        .ok_or_else(|| invalid("Lifecycle policy requires 1 to 50 rules"))?;
    let mut priorities = BTreeSet::new();
    let mut prefixes = BTreeSet::new();
    let mut untagged = BTreeSet::new();
    let mut any = BTreeSet::new();
    let mut ordered = rules.iter().collect::<Vec<_>>();
    ordered.sort_by_key(|r| r["rulePriority"].as_i64());
    for rule in ordered {
        let priority = positive(rule, "rulePriority")?;
        if !priorities.insert(priority) {
            return Err(invalid("Duplicate rulePriority"));
        }
        let transition = match rule["action"]["type"].as_str() {
            Some("expire") if rule["action"].as_object().is_some_and(|a| a.len() == 1) => false,
            Some("transition")
                if rule["action"]["targetStorageClass"] == "archive"
                    && rule["action"].as_object().is_some_and(|a| a.len() == 2) =>
            {
                true
            }
            _ => return Err(invalid("Invalid lifecycle action or target storage class")),
        };
        let selection = &rule["selection"];
        let fields = selection
            .as_object()
            .ok_or_else(|| invalid("Lifecycle selection must be an object"))?;
        if fields.keys().any(|key| {
            !matches!(
                key.as_str(),
                "tagStatus"
                    | "tagPrefixList"
                    | "tagPatternList"
                    | "countType"
                    | "countUnit"
                    | "countNumber"
                    | "storageClass"
            )
        }) {
            return Err(invalid("Unknown lifecycle selection field"));
        }
        let archived = match selection.get("storageClass") {
            None => false,
            Some(v) if v == "standard" => false,
            Some(v) if v == "archive" => true,
            _ => return Err(invalid("Invalid storageClass")),
        };
        let count = positive(selection, "countNumber")?;
        match selection["countType"].as_str() {
            Some("imageCountMoreThan") if !archived && !fields.contains_key("countUnit") => (),
            Some("sinceImagePushed" | "sinceImagePulled")
                if !archived && selection["countUnit"] == "days" =>
            {
                ()
            }
            Some("sinceImageTransitioned")
                if archived && !transition && count >= 90 && selection["countUnit"] == "days" =>
            {
                ()
            }
            _ => return Err(invalid("Invalid lifecycle storage class, action, or count")),
        }
        let status = required(selection, "tagStatus")?;
        if any.contains(&archived) {
            return Err(invalid(
                "The any rule must have the highest rulePriority number in its storage class",
            ));
        }
        match status {
            "tagged" => (),
            "untagged" => {
                if !untagged.insert(archived) {
                    return Err(invalid("Only one rule may select untagged images"));
                }
            }
            "any" => {
                any.insert(archived);
            }
            _ => return Err(invalid("Invalid lifecycle tagStatus")),
        }
        let mut filters = 0;
        for field in ["tagPrefixList", "tagPatternList"] {
            if let Some(values) = selection.get(field) {
                let values = values
                    .as_array()
                    .filter(|v| !v.is_empty())
                    .ok_or_else(|| invalid("Lifecycle tag filters must be nonempty arrays"))?;
                if field == "tagPrefixList" && values.len() > 10 {
                    return Err(invalid("At most 10 tag prefixes are allowed"));
                }
                filters += 1;
                let mut own = BTreeSet::new();
                for value in values {
                    let value = value
                        .as_str()
                        .filter(|v| !v.is_empty())
                        .ok_or_else(|| invalid("Invalid lifecycle tag filter"))?;
                    if field == "tagPatternList" && value.matches('*').count() > 4 {
                        return Err(invalid("Tag patterns allow at most four wildcards"));
                    }
                    if field == "tagPrefixList"
                        && own.insert(value)
                        && !prefixes.insert((archived, value))
                    {
                        return Err(invalid("Tag prefixes must be unique across rules"));
                    }
                }
            }
        }
        if (status == "tagged" && filters != 1) || (status != "tagged" && filters != 0) {
            return Err(invalid(
                "Tagged rules require exactly one tag filter list; other rules must omit both",
            ));
        }
    }
    Ok(document)
}

pub(super) fn api(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let name = required(input, "repositoryName")?;
    let (repository, _) = repository(db, ctx, name)?;
    let (text, evaluated) = if action == "PutLifecyclePolicy" {
        let document = parse(required(input, "lifecyclePolicyText")?)?;
        let text = document.to_string();
        db.execute("INSERT INTO ecr_lifecycle(repository,document) VALUES(?1,?2) ON CONFLICT(repository) DO UPDATE SET document=excluded.document", params![repository,text])?;
        (text, None)
    } else {
        let value: Option<(String, f64)> = db
            .query_row(
                "SELECT document,evaluated FROM ecr_lifecycle WHERE repository=?1",
                [repository],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        let (text, evaluated) = value.ok_or_else(|| {
            Error::new(
                "LifecyclePolicyNotFoundException",
                "No lifecycle policy exists for this repository",
            )
        })?;
        if action == "DeleteLifecyclePolicy" {
            db.execute(
                "DELETE FROM ecr_lifecycle WHERE repository=?1",
                [repository],
            )?;
        }
        (text, Some(evaluated))
    };
    let mut result =
        json!({"registryId":ctx.account,"repositoryName":name,"lifecyclePolicyText":text});
    if let Some(evaluated) = evaluated {
        result["lastEvaluatedAt"] = json!(evaluated);
    }
    Ok(result)
}

/// Apply supported image-retention policies atomically. Embedded services can call
/// this periodically; the CLI runs it once per second.
pub fn expire(store: &Store) -> Result<usize, Error> {
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let policies = {
        let mut stmt =
            tx.prepare("SELECT repository,document FROM ecr_lifecycle ORDER BY repository")?;
        stmt.query_map([], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?)))?
            .collect::<Result<Vec<_>, _>>()?
    };
    let timestamp = now();
    let previews = {
        let mut stmt =
            tx.prepare("SELECT repository,policy FROM ecr_previews WHERE results IS NULL")?;
        stmt.query_map([], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?)))?
            .collect::<Result<Vec<_>, _>>()?
    };
    for (repository, text) in previews {
        let items = evaluate(&tx, repository, &parse(&text)?, timestamp)?;
        tx.execute(
            "UPDATE ecr_previews SET results=?2 WHERE repository=?1",
            params![repository, serde_json::to_string(&items)?],
        )?;
    }
    let mut expired = 0;
    for (repository, text) in policies {
        let document = parse(&text)?;
        for item in evaluate(&tx, repository, &document, timestamp)? {
            let digest = required(&item, "imageDigest")?;
            // Evaluation checked references once for the whole snapshot in this transaction.
            if item["action"]["type"] == "TRANSITION" {
                images::archive(&tx, repository, digest)?;
            } else {
                images::delete_unreferenced(&tx, repository, digest)?;
                replication::deleted(&tx, repository, digest, None)?;
                expired += 1;
            }
        }
        tx.execute(
            "UPDATE ecr_lifecycle SET evaluated=?2 WHERE repository=?1",
            params![repository, timestamp],
        )?;
    }
    tx.commit()?;
    Ok(expired + process_artifacts(&mut db)?)
}

// Recheck the subject after restart or a restore. A missing subject only
// triggers removal if we previously observed its deletion in this repository.
fn process_artifacts(db: &mut Connection) -> Result<usize, Error> {
    let mut tx = db.transaction()?;
    let pending = {
        let mut stmt = tx.prepare_cached(
            "SELECT repository,digest,subject FROM ecr_pending_artifacts WHERE due<=?1 ORDER BY due LIMIT 128"
        )?;
        stmt.query_map([now()], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    let mut expired = 0;
    let mut failure = None;
    for (id, digest, subject) in pending {
        let item = tx.savepoint()?;
        let result = apply_artifact(&item, id, &digest, &subject);
        match result {
            Ok(removed) => {
                item.execute(
                    "DELETE FROM ecr_pending_artifacts WHERE repository=?1 AND digest=?2",
                    params![id, digest],
                )?;
                item.commit()?;
                expired += usize::from(removed);
            }
            Err(error) => {
                drop(item);
                tx.execute(
                    "UPDATE ecr_pending_artifacts SET due=?3 WHERE repository=?1 AND digest=?2",
                    params![id, digest, now() + 5.0],
                )?;
                if !matches!(
                    error.code.as_str(),
                    "ImageReferencedByManifestList"
                        | "ImageStorageClassUpdateNotSupportedException"
                ) {
                    failure.get_or_insert(error);
                }
            }
        }
    }
    tx.commit()?;
    failure.map_or(Ok(expired), Err)
}

fn apply_artifact(db: &Connection, id: i64, digest: &str, subject: &str) -> Result<bool, Error> {
    let exists: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM ecr_images WHERE repository=?1 AND digest=?2)",
        params![id, subject],
        |row| row.get(0),
    )?;
    if !exists {
        images::remove_local(db, id, digest)?;
        replication::deleted(db, id, digest, None)?;
        return Ok(true);
    }
    if images::archived(db, id, subject)? && !images::archived(db, id, digest)? {
        images::transition(db, id, digest, "ARCHIVE")?;
        #[cfg(feature = "eventbridge")]
        {
            let (ctx, name) = db.query_row(
                "SELECT account,region,name FROM ecr_repositories WHERE id=?1",
                [id],
                |row| {
                    Ok((
                        Context {
                            account: row.get(0)?,
                            region: row.get(1)?,
                            endpoint: String::new(),
                            identity: None,
                            access_key: String::new(),
                        },
                        row.get::<_, String>(2)?,
                    ))
                },
            )?;
            events::storage(db, &ctx, id, &name, digest, "ARCHIVE")?;
        }
    }
    Ok(false)
}

fn evaluate(
    db: &Connection,
    repository: i64,
    document: &Value,
    timestamp: f64,
) -> Result<Vec<Value>, Error> {
    let mut rules = document["rules"]
        .as_array()
        .expect("validated policy")
        .iter()
        .collect::<Vec<_>>();
    rules.sort_by_key(|rule| rule["rulePriority"].as_i64().expect("priority"));
    let images = {
        let mut stmt = db.prepare("SELECT digest,pushed,pulled,archived,activated FROM ecr_images
            LEFT JOIN ecr_image_pulls USING(repository,digest) LEFT JOIN ecr_storage USING(repository,digest)
            WHERE repository=?1 ORDER BY coalesce(activated,pushed) DESC,digest")?;
        stmt.query_map([repository], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, f64>(1)?,
                r.get::<_, Option<f64>>(2)?,
                r.get::<_, Option<f64>>(3)?,
                r.get::<_, Option<f64>>(4)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    let mut tags = BTreeMap::<String, Vec<String>>::new();
    {
        let mut stmt =
            db.prepare("SELECT digest,tag FROM ecr_image_tags WHERE repository=?1 ORDER BY tag")?;
        for row in stmt.query_map([repository], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        })? {
            let (digest, tag) = row?;
            tags.entry(digest).or_default().push(tag);
        }
    }
    let mut protected = BTreeSet::new();
    let mut marked = BTreeMap::new();
    for rule in rules {
        let selection = &rule["selection"];
        let selected = images
            .iter()
            .filter(|(digest, _, _, archived, activated)| {
                if (selection["storageClass"] == "archive")
                    != (archived.is_some() && activated.is_none())
                {
                    return false;
                }
                let tags = tags.get(digest).map_or(&[][..], Vec::as_slice);
                match selection["tagStatus"].as_str().expect("tag status") {
                    "any" => true,
                    "untagged" => tags.is_empty(),
                    _ => {
                        if let Some(patterns) = selection["tagPatternList"].as_array() {
                            patterns.iter().all(|p| {
                                tags.iter()
                                    .any(|t| images::wildcard(p.as_str().expect("pattern"), t))
                            })
                        } else {
                            selection["tagPrefixList"]
                                .as_array()
                                .expect("prefixes")
                                .iter()
                                .all(|p| {
                                    tags.iter()
                                        .any(|t| t.starts_with(p.as_str().expect("prefix")))
                                })
                        }
                    }
                }
            })
            .collect::<Vec<_>>();
        let count = selection["countNumber"].as_i64().expect("count");
        for (index, (digest, pushed, pulled, archived, activated)) in selected.iter().enumerate() {
            let expire = if selection["countType"] == "imageCountMoreThan" {
                index as i64 >= count
            } else {
                let age = match selection["countType"].as_str() {
                    Some("sinceImagePulled") => {
                        pulled.unwrap_or(*pushed).max(activated.unwrap_or(0.))
                    }
                    Some("sinceImageTransitioned") => archived.expect("archive selection"),
                    _ => activated.unwrap_or(*pushed),
                };
                age < timestamp - count as f64 * 86400.0
            };
            if expire && !protected.contains(digest) {
                marked.insert(digest.clone(), rule);
            }
        }
        // Higher-priority tag selection protects images even when that rule retains them.
        protected.extend(selected.into_iter().map(|(digest, ..)| digest));
    }

    let mut results = Vec::new();
    if marked.is_empty() {
        return Ok(results);
    }
    let mut references = BTreeSet::new();
    let mut stmt=db.prepare("SELECT json_extract(ref.value,'$.digest'),s.archived IS NOT NULL AND s.activated IS NULL
        FROM ecr_images i LEFT JOIN ecr_storage s USING(repository,digest),json_each(json_extract(i.manifest,'$.manifests')) ref WHERE i.repository=?1 AND json_extract(i.manifest,'$.manifests') IS NOT NULL")?;
    for row in stmt.query_map([repository], |r| {
        Ok((r.get::<_, String>(0)?, r.get::<_, bool>(1)?))
    })? {
        let (digest, archived) = row?;
        if !archived
            || marked
                .get(&digest)
                .is_some_and(|rule| rule["action"]["type"] == "expire")
        {
            references.insert(digest);
        }
    }
    for (digest, pushed, _, archived, activated) in images.into_iter().rev() {
        let Some(rule) = marked.get(&digest) else {
            continue;
        };
        if references.contains(&digest) {
            continue;
        }
        let action = if rule["action"]["type"] == "transition" {
            json!({"type":"TRANSITION","targetStorageClass":"ARCHIVE"})
        } else {
            json!({"type":"EXPIRE"})
        };
        results.push(json!({"imageTags":tags.remove(&digest).unwrap_or_default(),"imageDigest":digest,
            "imagePushedAt":pushed,"action":action,"appliedRulePriority":rule["rulePriority"],
            "storageClass":if archived.is_some() && activated.is_none(){"ARCHIVE"}else{"STANDARD"}}));
    }
    Ok(results)
}

pub(super) fn preview(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let name = required(input, "repositoryName")?;
    let (id, _) = repository(db, ctx, name)?;
    let mut response =
        json!({"registryId":ctx.account,"repositoryName":name,"status":"IN_PROGRESS"});
    if action == "StartLifecyclePolicyPreview" {
        let text = if input.get("lifecyclePolicyText").is_some() {
            let text = required(input, "lifecyclePolicyText")?;
            parse(text)?;
            text.to_owned()
        } else {
            db.query_row(
                "SELECT document FROM ecr_lifecycle WHERE repository=?1",
                [id],
                |r| r.get::<_, String>(0),
            )
            .optional()?
            .ok_or_else(|| {
                Error::new(
                    "LifecyclePolicyNotFoundException",
                    "No lifecycle policy exists for this repository",
                )
            })?
        };
        if db.execute("INSERT INTO ecr_previews(repository,policy,started) VALUES(?1,?2,?3)
            ON CONFLICT(repository) DO UPDATE SET policy=excluded.policy,started=excluded.started,results=NULL WHERE results IS NOT NULL",
            params![id,text,now()])?==0{
            return Err(Error::new("LifecyclePolicyPreviewInProgressException","A lifecycle policy preview is already running"));
        }
        response["lifecyclePolicyText"] = json!(text);
        return Ok(response);
    }
    let (text, started, results): (String, f64, Option<String>) = db
        .query_row(
            "SELECT policy,started,results FROM ecr_previews WHERE repository=?1",
            [id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?
        .ok_or_else(|| {
            Error::new(
                "LifecyclePolicyPreviewNotFoundException",
                "No lifecycle policy preview exists",
            )
        })?;
    response["lifecyclePolicyText"] = json!(text);
    let ids = if input.get("imageIds").is_some() {
        if input.get("maxResults").is_some() || input.get("nextToken").is_some() {
            return Err(invalid("imageIds cannot be combined with pagination"));
        }
        let ids = images::ids(input)?;
        for item in ids {
            if item.get("imageTag").is_none() && item.get("imageDigest").is_none() {
                return Err(invalid("Missing image tag or digest"));
            }
            if item
                .get("imageTag")
                .is_some_and(|t| !t.as_str().is_some_and(images::tag))
                || item
                    .get("imageDigest")
                    .is_some_and(|d| !d.as_str().is_some_and(valid_digest))
            {
                return Err(invalid("Invalid image identifier"));
            }
        }
        Some(ids)
    } else {
        None
    };
    if input["maxResults"].as_u64().is_some_and(|n| n > 100) {
        return Err(invalid("maxResults cannot exceed 100"));
    }
    let status = input["filter"]["tagStatus"].as_str().unwrap_or("ANY");
    if !matches!(status, "TAGGED" | "UNTAGGED" | "ANY") {
        return Err(invalid("Invalid tagStatus"));
    }
    let Some(results) = results else {
        return Ok(response);
    };
    let mut items: Vec<Value> = serde_json::from_str(&results)?;
    let transitions = items
        .iter()
        .filter(|item| item["action"]["type"] == "TRANSITION")
        .count();
    response["summary"] = json!({"expiringImageTotalCount":items.len()-transitions,
        "transitioningImageTotalCounts":[{"targetStorageClass":"ARCHIVE","imageTotalCount":transitions}]});
    items.retain(|item| {
        let tags = item["imageTags"].as_array().expect("preview tags");
        (status == "ANY" || (status == "UNTAGGED") == tags.is_empty())
            && ids.is_none_or(|ids| {
                ids.iter().any(|id| {
                    id.get("imageDigest")
                        .is_none_or(|d| d == &item["imageDigest"])
                        && id.get("imageTag").is_none_or(|t| tags.contains(t))
                })
            })
    });
    items.sort_by(|a, b| a["imageDigest"].as_str().cmp(&b["imageDigest"].as_str()));
    let mut data = page(
        ctx,
        action,
        input,
        json!([id, started, status]),
        items,
        "imageDigest",
    )?;
    response["status"] = json!("COMPLETE");
    response["previewResults"] = data["values"].take();
    if data.get("nextToken").is_some() {
        response["nextToken"] = data["nextToken"].take();
    }
    Ok(response)
}

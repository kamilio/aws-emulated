use super::*;
use std::collections::BTreeSet;

pub(super) fn configuration(db: &Connection, ctx: &Context) -> Result<Value, Error> {
    let stored: Option<String> = db
        .query_row(
            "SELECT configuration FROM ecr_replication WHERE account=?1 AND region=?2",
            params![ctx.account, ctx.region],
            |r| r.get(0),
        )
        .optional()?;
    Ok(match stored {
        Some(value) => serde_json::from_str(&value)?,
        None => json!({"rules":[]}),
    })
}

pub(super) fn api(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if action == "DescribeRegistry" {
        return Ok(
            json!({"registryId":ctx.account,"replicationConfiguration":configuration(db,ctx)?}),
        );
    }
    if action == "DescribeImageReplicationStatus" {
        let name = required(input, "repositoryName")?;
        let (id, _) = repository(db, ctx, name)?;
        let digest = images::image_id(db, id, &input["imageId"])?;
        let mut stmt=db.prepare("SELECT region,failure FROM ecr_replication_status WHERE repository=?1 AND digest=?2 ORDER BY region")?;
        let statuses = stmt
            .query_map(params![id, digest], |row| {
                let region: String = row.get(0)?;
                let failure: Option<String> = row.get(1)?;
                let mut status =
                    json!({"region":region,"registryId":ctx.account,"status":"COMPLETE"});
                if let Some(code) = failure {
                    status["status"] = json!("FAILED");
                    status["failureCode"] = json!(code);
                }
                Ok(status)
            })?
            .collect::<Result<Vec<_>, _>>()?;
        let mut image = input["imageId"].clone();
        image["imageDigest"] = json!(digest);
        return Ok(json!({"repositoryName":name,"imageId":image,"replicationStatuses":statuses}));
    }
    let config = &input["replicationConfiguration"];
    let rules = config["rules"]
        .as_array()
        .filter(|r| r.len() <= 25)
        .ok_or_else(|| invalid("Expected up to 25 replication rules"))?;
    let mut regions = BTreeSet::new();
    for rule in rules {
        if rule
            .get("deleteReplication")
            .is_some_and(|v| !v["enabled"].is_boolean())
        {
            return Err(invalid("deleteReplication requires enabled"));
        }
        if let Some(filters) = rule.get("repositoryFilters") {
            for filter in filters
                .as_array()
                .filter(|f| (1..=100).contains(&f.len()))
                .ok_or_else(|| invalid("Expected 1 to 100 repository filters"))?
            {
                let prefix = required(filter, "filter")?;
                if filter["filterType"] != "PREFIX_MATCH"
                    || !(2..=256).contains(&prefix.len())
                    || !prefix.bytes().all(|b| {
                        b.is_ascii_lowercase() || b.is_ascii_digit() || b"._-/".contains(&b)
                    })
                {
                    return Err(invalid("Invalid repository prefix filter"));
                }
            }
        }
        for dest in rule["destinations"]
            .as_array()
            .filter(|d| (1..=100).contains(&d.len()))
            .ok_or_else(|| invalid("Expected 1 to 100 destinations"))?
        {
            let region = required(dest, "region")?;
            if region == ctx.region
                || !(2..=25).contains(&region.len())
                || !region
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
            {
                return Err(invalid("Invalid replication destination region"));
            }
            if required(dest, "registryId")? != ctx.account {
                return Err(Error::unsupported("Cross-account ECR replication"));
            }
            regions.insert(region);
        }
    }
    if regions.len() > 25 {
        return Err(invalid(
            "At most 25 unique replication destinations are allowed",
        ));
    }
    db.execute("INSERT INTO ecr_replication(account,region,configuration) VALUES(?1,?2,?3) ON CONFLICT(account,region) DO UPDATE SET configuration=excluded.configuration",params![ctx.account,ctx.region,config.to_string()])?;
    Ok(json!({"replicationConfiguration":config}))
}

pub(super) fn destinations<'a>(
    config: &'a Value,
    name: &str,
    deleting: bool,
) -> Result<BTreeSet<&'a str>, Error> {
    let mut destinations = BTreeSet::new();
    for rule in config["rules"].as_array().into_iter().flatten() {
        if deleting && rule["deleteReplication"]["enabled"] != true {
            continue;
        }
        if rule["repositoryFilters"].as_array().is_some_and(|filters| {
            !filters
                .iter()
                .any(|f| f["filter"].as_str().is_some_and(|p| name.starts_with(p)))
        }) {
            continue;
        }
        for dest in rule["destinations"].as_array().into_iter().flatten() {
            destinations.insert(required(dest, "region")?);
        }
    }
    Ok(destinations)
}

pub(super) fn deleted(
    db: &Connection,
    source: i64,
    digest: &str,
    tag: Option<&str>,
) -> Result<(), Error> {
    let row:Option<(String,String,String,String)>=db.query_row("SELECT r.account,r.name,c.configuration,r.region FROM ecr_repositories r JOIN ecr_replication c ON r.account=c.account AND r.region=c.region WHERE r.id=?1",[source],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).optional()?;
    let Some((account, name, config, _source_region)) = row else {
        return Ok(());
    };
    for region in destinations(&serde_json::from_str(&config)?, &name, true)? {
        let target: Option<i64> = db
            .query_row(
                "SELECT id FROM ecr_repositories WHERE account=?1 AND region=?2 AND name=?3",
                params![account, region, name],
                |r| r.get(0),
            )
            .optional()?;
        let Some(id) = target else { continue };
        if let Some(tag) = tag {
            let changed = db.execute(
                "DELETE FROM ecr_image_tags WHERE repository=?1 AND digest=?2 AND tag=?3",
                params![id, digest, tag],
            )?;
            if changed == 0 { continue; }
            let remaining: bool = db.query_row(
                "SELECT EXISTS(SELECT 1 FROM ecr_image_tags WHERE repository=?1 AND digest=?2)",
                params![id,digest], |r|r.get(0)
            )?;
            if !remaining && let Err(error) = images::remove_local(db, id, digest)
                && error.code != "ImageReferencedByManifestList" {
                return Err(error);
            }
        } else {
            if let Err(error) = images::remove_local(db, id, digest) {
                if error.code == "ImageReferencedByManifestList" { continue; }
                return Err(error);
            }
            if db.changes() == 0 { continue; }
        }
        #[cfg(feature = "eventbridge")]
        {
            let target = Context {
                account: account.clone(), region: region.to_owned(),
                endpoint: String::new(), access_key: String::new(), identity: None,
            };
            events::replication(db, &target, &_source_region, &name, digest, tag, true)?;
        }
    }
    Ok(())
}

// Only client pushes start replication. A replica never triggers another rule.
pub(super) fn push(
    db: &Connection,
    ctx: &Context,
    name: &str,
    source: i64,
    digest: &str,
    tag: Option<&str>,
) -> Result<(), Error> {
    let config = configuration(db, ctx)?;
    for region in destinations(&config, name, false)? {
        let target = Context {
            region: region.into(),
            ..ctx.clone()
        };
        replicate(db, &target, name, source, digest, tag)?;
    }
    Ok(())
}

pub(super) fn replicate(
    db: &Connection,
    target: &Context,
    name: &str,
    source: i64,
    digest: &str,
    tag: Option<&str>,
) -> Result<Option<String>, Error> {
    db.execute_batch("SAVEPOINT replicate_image")?;
    let failure = templates::for_event(db, target, name, "REPLICATION")
        .and_then(|(id, repo)| copy_image(db, id, &repo, source, digest, tag))
        .err();
    if failure.is_some() {
        db.execute_batch("ROLLBACK TO replicate_image")?;
    }
    db.execute_batch("RELEASE replicate_image")?;
    db.execute("INSERT INTO ecr_replication_status(repository,digest,region,failure) VALUES(?1,?2,?3,?4) ON CONFLICT(repository,digest,region) DO UPDATE SET failure=excluded.failure",params![source,digest,target.region,failure.as_ref().map(|e|&e.code)])?;
    #[cfg(feature = "eventbridge")]
    if failure.is_none() {
        let region: String = db.query_row("SELECT region FROM ecr_repositories WHERE id=?1", [source], |row| row.get(0))?;
        events::replication(db, target, &region, name, digest, tag, false)?;
    }
    Ok(failure.map(|e| e.code))
}

pub(super) fn copy_image(
    db: &Connection,
    id: i64,
    repo: &Value,
    source: i64,
    digest: &str,
    tag: Option<&str>,
) -> Result<(), Error> {
    // Visit index children before their parents, without recursing on the Rust stack.
    let mut pending = vec![(digest.to_owned(), false)];
    while let Some((key, expanded)) = pending.pop() {
        if key != digest && images::resolve(db, id, &key).is_ok() {
            continue;
        }
        let (_, media, body) = images::read(db, source, &key)?;
        let doc: Value = serde_json::from_str(&body)?;
        if let Some(children) = doc["manifests"].as_array() {
            if !expanded {
                pending.push((key, true));
                for child in children {
                    pending.push((required(child, "digest")?.to_owned(), false));
                }
                continue;
            }
        } else {
            for descriptor in std::iter::once(&doc["config"])
                .chain(doc["layers"].as_array().into_iter().flatten())
            {
                blobs::mount(db, source, id, required(descriptor, "digest")?)?;
            }
        }
        let result = images::put(
            db,
            id,
            repo,
            &body,
            Some(&media),
            if key == digest { tag } else { None },
            Some(&key),
        );
        match result {
            Err(e) if e.code == "ImageTagAlreadyExistsException" => {
                // ECR retains the immutable destination tag and replicates the image untagged.
                images::put(db, id, repo, &body, Some(&media), None, Some(&key))?;
            }
            other => {
                other?;
            }
        }
    }
    Ok(())
}

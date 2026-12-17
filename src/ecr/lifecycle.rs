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
    let mut untagged = 0;
    let mut any = None;
    for rule in rules {
        let priority = positive(rule, "rulePriority")?;
        if !priorities.insert(priority) {
            return Err(invalid("Duplicate rulePriority"));
        }
        if rule["action"]["type"] != "expire"
            || rule["action"].as_object().is_none_or(|a| a.len() != 1)
        {
            return Err(Error::unsupported(
                "ECR lifecycle actions other than expire",
            ));
        }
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
        if selection
            .get("storageClass")
            .is_some_and(|v| v != "standard")
        {
            return Err(Error::unsupported("ECR lifecycle archive storage"));
        }
        positive(selection, "countNumber")?;
        match selection["countType"].as_str() {
            Some("imageCountMoreThan") if !fields.contains_key("countUnit") => (),
            Some("sinceImagePushed" | "sinceImagePulled") if selection["countUnit"] == "days" => (),
            Some("sinceImageTransitioned") => {
                return Err(Error::unsupported("ECR lifecycle pull/archive age rules"));
            }
            _ => return Err(invalid("Invalid lifecycle countType/countUnit")),
        }
        let status = required(selection, "tagStatus")?;
        match status {
            "tagged" => (),
            "untagged" => {
                untagged += 1;
                if untagged > 1 {
                    return Err(invalid("Only one rule may select untagged images"));
                }
            }
            "any" => {
                if any.replace(priority).is_some() {
                    return Err(invalid("Only one rule may select any images"));
                }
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
                    if field == "tagPrefixList" && own.insert(value) && !prefixes.insert(value) {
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
    if any.is_some_and(|priority| Some(&priority) != priorities.last()) {
        return Err(invalid(
            "The any rule must have the highest rulePriority number",
        ));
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
    let mut expired = 0;
    for (repository, text) in policies {
        let document = parse(&text)?;
        let mut rules = document["rules"]
            .as_array()
            .expect("validated policy")
            .iter()
            .collect::<Vec<_>>();
        rules.sort_by_key(|rule| rule["rulePriority"].as_i64().expect("priority"));
        let images = {
            let mut stmt = tx.prepare("SELECT digest,pushed,(SELECT pulled FROM ecr_image_pulls p WHERE p.repository=ecr_images.repository AND p.digest=ecr_images.digest) FROM ecr_images WHERE repository=?1 ORDER BY pushed DESC,digest")?;
            stmt.query_map([repository], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, f64>(1)?, r.get::<_, Option<f64>>(2)?))
            })?
            .collect::<Result<Vec<_>, _>>()?
        };
        let mut tags = BTreeMap::<String, Vec<String>>::new();
        {
            let mut stmt =
                tx.prepare("SELECT digest,tag FROM ecr_image_tags WHERE repository=?1")?;
            for row in stmt.query_map([repository], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
            })? {
                let (digest, tag) = row?;
                tags.entry(digest).or_default().push(tag);
            }
        }
        let mut protected = BTreeSet::new();
        let mut marked = BTreeSet::new();
        for rule in rules {
            let selection = &rule["selection"];
            let selected = images
                .iter()
                .filter(|(digest, _, _)| {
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
            for (index, (digest, pushed, pulled)) in selected.iter().enumerate() {
                let expire = if selection["countType"] == "imageCountMoreThan" {
                    index as i64 >= count
                } else {
                    let age = if selection["countType"] == "sinceImagePulled" { pulled.unwrap_or(*pushed) } else { *pushed };
                    age < timestamp - count as f64 * 86400.0
                };
                if expire && !protected.contains(digest) {
                    marked.insert(digest.clone());
                }
            }
            // Higher-priority tag selection protects images even when that rule retains them.
            protected.extend(selected.into_iter().map(|(digest, _, _)| digest));
        }
        for (digest, _, _) in images
            .iter()
            .rev()
            .filter(|(digest, _, _)| marked.contains(digest))
        {
            match images::remove(&tx, repository, digest) {
                Ok(()) => expired += 1,
                Err(error) if error.code == "ImageReferencedByManifestList" => (),
                Err(error) => return Err(error),
            }
        }
        tx.execute(
            "UPDATE ecr_lifecycle SET evaluated=?2 WHERE repository=?1",
            params![repository, timestamp],
        )?;
    }
    tx.commit()?;
    Ok(expired)
}

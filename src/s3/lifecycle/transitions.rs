//! Lifecycle transition validation and in-place version metadata updates.
use super::*;

pub(super) struct Transition {
    pub days: Option<i64>,
    pub date: Option<i64>,
    class: String,
    keep: Option<usize>,
}
impl Transition {
    fn at(&self, since: i64) -> i64 {
        self.date
            .unwrap_or_else(|| after_days(since, self.days.expect("validated days")))
    }
}

fn allowed(source: &str, target: &str) -> bool {
    match source {
        "STANDARD" => priority(target) > 0,
        "STANDARD_IA" => matches!(
            target,
            "INTELLIGENT_TIERING" | "ONEZONE_IA" | "GLACIER_IR" | "GLACIER" | "DEEP_ARCHIVE"
        ),
        "INTELLIGENT_TIERING" => matches!(
            target,
            "ONEZONE_IA" | "GLACIER_IR" | "GLACIER" | "DEEP_ARCHIVE"
        ),
        "ONEZONE_IA" | "GLACIER_IR" => matches!(target, "GLACIER" | "DEEP_ARCHIVE"),
        "GLACIER" => target == "DEEP_ARCHIVE",
        _ => false,
    }
}
fn priority(class: &str) -> u8 {
    match class {
        "STANDARD_IA" => 1,
        "INTELLIGENT_TIERING" => 2,
        "ONEZONE_IA" => 3,
        "GLACIER_IR" => 4,
        "GLACIER" => 5,
        "DEEP_ARCHIVE" => 6,
        _ => 0,
    }
}
fn date(node: Node<'_, '_>) -> Result<i64, Error> {
    let date = chrono::DateTime::parse_from_rfc3339(node.text().unwrap_or_default())
        .map_err(|_| invalid("Transition Date must be an ISO 8601 midnight UTC date"))?;
    if date.offset().local_minus_utc() != 0
        || date.timestamp().rem_euclid(86400) != 0
        || date.timestamp_subsec_nanos() != 0
    {
        return Err(invalid("Transition Date must be midnight UTC"));
    }
    Ok(date.timestamp())
}

pub(super) fn parse(rule: Node<'_, '_>, noncurrent: bool) -> Result<Vec<Transition>, Error> {
    let name = if noncurrent {
        "NoncurrentVersionTransition"
    } else {
        "Transition"
    };
    let mut result = Vec::new();
    for node in rule.children().filter(|n| n.has_tag_name(name)) {
        elements(
            node,
            if noncurrent {
                &["NoncurrentDays", "NewerNoncurrentVersions", "StorageClass"]
            } else {
                &["Days", "Date", "StorageClass"]
            },
            &[],
        )?;
        let class = child_text(node, "StorageClass")
            .filter(|class| priority(class) > 0)
            .ok_or_else(|| invalid("Transition requires a supported StorageClass"))?
            .to_owned();
        let days = child(node, if noncurrent { "NoncurrentDays" } else { "Days" })
            .map(|n| number(n, i64::from(noncurrent), i32::MAX as i64))
            .transpose()?;
        let date = child(node, "Date").map(date).transpose()?;
        if days.is_some() == date.is_some() {
            return Err(invalid("Transition requires exactly one age or date"));
        }
        let keep = child(node, "NewerNoncurrentVersions")
            .map(|n| number(n, 1, 100))
            .transpose()?
            .map(|n| n as usize);
        if keep.is_some() && child(rule, "Filter").is_none() {
            return Err(invalid("NewerNoncurrentVersions requires Filter"));
        }
        result.push(Transition {
            days,
            date,
            class,
            keep,
        });
    }
    if result.iter().any(|t| t.days.is_some()) && result.iter().any(|t| t.date.is_some()) {
        return Err(invalid("Lifecycle transitions cannot mix Days and Date"));
    }
    result.sort_by_key(|t| {
        t.days
            .unwrap_or_else(|| t.date.expect("validated date") / 86400)
    });
    for pair in result.windows(2) {
        let first = &pair[0];
        let next = &pair[1];
        if !allowed(&first.class, &next.class) {
            return Err(invalid(
                "Lifecycle transitions must use distinct supported forward storage classes",
            ));
        }
        let gap = match (first.days, next.days) {
            (Some(a), Some(b)) => b - a,
            _ => (next.date.expect("date") - first.date.expect("date")) / 86400,
        };
        let minimum = match first.class.as_str() {
            "STANDARD_IA" | "ONEZONE_IA" => 30,
            "GLACIER_IR" | "GLACIER" => 90,
            _ => 0,
        };
        if gap < minimum {
            return Err(invalid(
                "Lifecycle transitions must respect minimum storage durations within a rule",
            ));
        }
    }
    Ok(result)
}

pub(super) fn validate_expiration(
    transitions: &[Transition],
    expiration: &Option<Expiration>,
) -> Result<(), Error> {
    for transition in transitions {
        let valid = match expiration {
            Some(Expiration::Days(days)) => transition.days.is_some_and(|t| t < *days),
            Some(Expiration::Date(date)) => transition.date.is_some_and(|t| t < *date),
            _ => true,
        };
        if !valid {
            return Err(invalid(
                "Expiration must use the same time basis and follow every transition in its rule",
            ));
        }
    }
    Ok(())
}

// Include the already achieved class when selecting a conflict winner, so repeating
// a sweep cannot turn a same-day transition into an expiration/delete marker.
pub(super) fn select<'a>(
    rules: &[&'a Rule],
    config: &Value,
    key: &str,
    object: &Object,
    noncurrent: Option<(i64, usize)>,
    at: i64,
) -> Result<Option<(&'a str, i64)>, Error> {
    let mut chosen: Option<(&str, i64)> = None;
    for rule in rules {
        let transitions = if noncurrent.is_some() {
            &rule.noncurrent_transitions
        } else {
            &rule.transitions
        };
        if transitions.is_empty() || !rule.filter.matches(key, object.size, &object.tags)? {
            continue;
        }
        for transition in transitions {
            let due = transition.at(noncurrent.map_or(object.modified, |(since, _)| since));
            if due > at
                || noncurrent
                    .is_some_and(|(_, rank)| transition.keep.is_some_and(|keep| rank < keep))
            {
                continue;
            }
            if object.size < 128 * 1024
                && rule.filter.greater.is_none()
                && rule.filter.less.is_none()
                && !(config["lifecycle_minimum_size"] == "varies_by_storage_class"
                    && matches!(transition.class.as_str(), "GLACIER" | "DEEP_ARCHIVE"))
            {
                continue;
            }
            let source = storage::class(&object.headers);
            if source != transition.class && !allowed(source, &transition.class) {
                continue;
            }
            if chosen.is_none_or(|(class, date)| {
                // Intelligent-Tiering wins a simultaneous IA conflict, but must not
                // prevent a later, explicitly scheduled move to One Zone-IA.
                if due == date
                    && matches!(
                        (class, transition.class.as_str()),
                        ("INTELLIGENT_TIERING", "ONEZONE_IA")
                            | ("ONEZONE_IA", "INTELLIGENT_TIERING")
                    )
                {
                    transition.class == "INTELLIGENT_TIERING"
                } else {
                    (priority(&transition.class), due) > (priority(class), date)
                }
            }) {
                chosen = Some((&transition.class, due));
            }
        }
    }
    Ok(chosen)
}

pub(super) fn apply(
    db: &Connection,
    bucket: &str,
    key: &str,
    config: &Value,
    object: &Object,
    class: &str,
) -> Result<bool, Error> {
    if storage::class(&object.headers) == class {
        return Ok(false);
    }
    let mut headers = object.headers.clone();
    headers.insert(storage::HEADER.into(), class.into());
    db.execute("UPDATE s3_objects SET headers=?4,restored_until=NULL,access_tier=NULL,accessed=?5 WHERE bucket=?1 AND key=?2 AND version=?3", params![bucket, key, object.version, serde_json::to_string(&headers)?,if class=="INTELLIGENT_TIERING" {Some(now())}else{None}])?;
    notifications::emit(
        db,
        bucket,
        key,
        config,
        notifications::Event::Standard("LifecycleTransition"),
        &object.version,
        Some((object.size, &object.etag)),
    )?;
    Ok(true)
}

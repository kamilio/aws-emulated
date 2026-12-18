use super::*;
use chrono::{DateTime, Utc};
use roxmltree::Node;

const MODE: &str = "x-amz-object-lock-mode";
const UNTIL: &str = "x-amz-object-lock-retain-until-date";
const HOLD: &str = "x-amz-object-lock-legal-hold";

pub(super) fn enabled(config: &Value) -> bool {
    config["object-lock"].is_string()
}
fn state(message: &str) -> Error {
    s3_error(StatusCode::CONFLICT, "InvalidBucketState", message)
}
fn denied() -> Error {
    s3_error(
        StatusCode::FORBIDDEN,
        "AccessDenied",
        "The object version is protected by Object Lock",
    )
}
fn malformed(message: &str) -> Error {
    s3_error(StatusCode::BAD_REQUEST, "MalformedXML", message)
}
fn fields(node: Node<'_, '_>, allowed: &[&str]) -> Result<(), Error> {
    let mut seen = BTreeSet::new();
    for child in node.children().filter(Node::is_element) {
        let name = child.tag_name().name();
        if !allowed.contains(&name) || !seen.insert(name) {
            return Err(malformed("Invalid or duplicate Object Lock field"));
        }
    }
    Ok(())
}
fn date(value: &str) -> Result<DateTime<Utc>, Error> {
    DateTime::parse_from_rfc3339(value)
        .map(|v| v.with_timezone(&Utc))
        .map_err(|_| malformed("Retention requires an ISO 8601 date"))
}
fn mode(value: &str) -> Result<(), Error> {
    if !matches!(value, "GOVERNANCE" | "COMPLIANCE") {
        return Err(invalid("Object Lock mode must be GOVERNANCE or COMPLIANCE"));
    }
    Ok(())
}
fn retained(
    mode_value: Option<&str>,
    until: Option<&str>,
    future: bool,
) -> Result<Option<DateTime<Utc>>, Error> {
    match (mode_value, until) {
        (None, None) => Ok(None),
        (Some(value), Some(until)) => {
            mode(value)?;
            let until = date(until)?;
            if future && until <= Utc::now() {
                return Err(invalid("Retention date must be in the future"));
            }
            Ok(Some(until))
        }
        _ => Err(invalid(
            "Object Lock mode and retention date must be supplied together",
        )),
    }
}
pub(super) fn bypass(headers: &HeaderMap) -> Result<bool, Error> {
    match header(headers, "x-amz-bypass-governance-retention") {
        "" | "false" => Ok(false),
        "true" => Ok(true),
        _ => Err(invalid("Invalid governance bypass value")),
    }
}
pub(super) fn configuration(config: &Value, body: &[u8]) -> Result<(), Error> {
    let doc = xml(body)?;
    let root = doc.root_element();
    if !root.has_tag_name("ObjectLockConfiguration") {
        return Err(malformed("Expected ObjectLockConfiguration"));
    }
    fields(root, &["ObjectLockEnabled", "Rule"])?;
    if child_text(root, "ObjectLockEnabled") != Some("Enabled") {
        return Err(invalid("Object Lock must remain Enabled"));
    }
    let versioned = config["versioning"]
        .as_str()
        .and_then(|s| xml(s.as_bytes()).ok())
        .is_some_and(|doc| text(&doc, "Status") == Some("Enabled"));
    if !versioned {
        return Err(state("Object Lock requires versioning to be enabled"));
    }
    if let Some(rule) = root.children().find(|n| n.has_tag_name("Rule")) {
        fields(rule, &["DefaultRetention"])?;
        let retention = rule
            .children()
            .find(|n| n.has_tag_name("DefaultRetention"))
            .ok_or_else(|| malformed("Rule requires DefaultRetention"))?;
        fields(retention, &["Mode", "Days", "Years"])?;
        mode(
            child_text(retention, "Mode")
                .ok_or_else(|| malformed("DefaultRetention requires Mode"))?,
        )?;
        let days = child_text(retention, "Days");
        let years = child_text(retention, "Years");
        if days.is_some() == years.is_some() {
            return Err(invalid(
                "DefaultRetention requires exactly one of Days or Years",
            ));
        }
        let amount = days
            .or(years)
            .and_then(|s| s.parse::<i64>().ok())
            .filter(|n| *n > 0 && *n <= i32::MAX as i64)
            .ok_or_else(|| invalid("Retention duration must be a positive integer"))?;
        let days = amount
            .checked_mul(if years.is_some() { 365 } else { 1 })
            .ok_or_else(|| invalid("Retention duration is too large"))?;
        if chrono::Duration::try_days(days)
            .and_then(|d| Utc::now().checked_add_signed(d))
            .is_none()
        {
            return Err(invalid("Retention duration is too large"));
        }
    }
    Ok(())
}
pub(super) fn prevent_suspension(config: &Value, status: Option<&str>) -> Result<(), Error> {
    if enabled(config) && status != Some("Enabled") {
        return Err(state(
            "Versioning cannot be suspended on an Object Lock bucket",
        ));
    }
    Ok(())
}
pub(super) fn metadata(
    headers: &HeaderMap,
    config: &Value,
    stored: &mut BTreeMap<String, String>,
) -> Result<(), Error> {
    let mut requested = false;
    for name in [MODE, UNTIL, HOLD] {
        if let Some(value) = headers.get(name) {
            requested = true;
            stored.insert(
                name.into(),
                value
                    .to_str()
                    .map_err(|_| invalid("Invalid Object Lock header"))?
                    .into(),
            );
        }
    }
    if !requested {
        return Ok(());
    }
    if !enabled(config) {
        return Err(s3_error(
            StatusCode::BAD_REQUEST,
            "InvalidRequest",
            "Object Lock is not enabled on this bucket",
        ));
    }
    retained(
        stored.get(MODE).map(String::as_str),
        stored.get(UNTIL).map(String::as_str),
        true,
    )?;
    if stored
        .get(HOLD)
        .is_some_and(|v| !matches!(v.as_str(), "ON" | "OFF"))
    {
        return Err(invalid("Legal hold must be ON or OFF"));
    }
    Ok(())
}
pub(super) fn defaults(
    config: &Value,
    headers: &mut BTreeMap<String, String>,
    created: i64,
) -> Result<(), Error> {
    if headers.contains_key(MODE) {
        return Ok(());
    }
    let Some(raw) = config["object-lock"].as_str() else {
        return Ok(());
    };
    let doc = xml(raw.as_bytes())?;
    let Some(retention) = doc
        .descendants()
        .find(|n| n.has_tag_name("DefaultRetention"))
    else {
        return Ok(());
    };
    let mode = child_text(retention, "Mode")
        .ok_or_else(|| Error::internal("Invalid saved default retention"))?;
    let days = if let Some(days) = child_text(retention, "Days") {
        days.parse::<i64>().ok()
    } else {
        child_text(retention, "Years")
            .and_then(|s| s.parse::<i64>().ok())
            .and_then(|n| n.checked_mul(365))
    }
    .ok_or_else(|| Error::internal("Invalid saved default retention duration"))?;
    let until = DateTime::from_timestamp(created, 0)
        .and_then(|created| {
            chrono::Duration::try_days(days).and_then(|d| created.checked_add_signed(d))
        })
        .ok_or_else(|| invalid("Retention date is outside the supported range"))?;
    headers.insert(MODE.into(), mode.into());
    headers.insert(
        UNTIL.into(),
        until.to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
    );
    Ok(())
}
pub(super) fn protect(object: &Object, bypass: bool) -> Result<(), Error> {
    if object.deleted {
        return Ok(());
    }
    if object.headers.get(HOLD).is_some_and(|v| v == "ON") {
        return Err(denied());
    }
    if let Some(until) = retained(
        object.headers.get(MODE).map(String::as_str),
        object.headers.get(UNTIL).map(String::as_str),
        false,
    )? && until > Utc::now()
        && (object.headers.get(MODE).is_some_and(|v| v == "COMPLIANCE") || !bypass)
    {
        return Err(denied());
    }
    Ok(())
}
#[allow(clippy::too_many_arguments)]
pub(super) fn object(
    db: &Connection,
    method: &Method,
    bucket: &str,
    key: &str,
    query: &BTreeMap<String, String>,
    headers: &HeaderMap,
    config: &Value,
    body: &[u8],
) -> Result<Response, Error> {
    if !enabled(config) {
        return Err(s3_error(
            StatusCode::BAD_REQUEST,
            "InvalidRequest",
            "Object Lock is not enabled on this bucket",
        ));
    }
    let retention = query.contains_key("retention");
    if retention && query.contains_key("legal-hold") {
        return Err(invalid("Conflicting Object Lock subresources"));
    }
    let version = query.get("versionId").map(String::as_str);
    let mut object = load_object(db, bucket, key, version, false, None)?
        .filter(|o| !o.deleted)
        .ok_or_else(|| {
            s3_error(
                StatusCode::NOT_FOUND,
                if version.is_some() {
                    "NoSuchVersion"
                } else {
                    "NoSuchKey"
                },
                "The object version does not exist",
            )
        })?;
    let root = if retention { "Retention" } else { "LegalHold" };
    if method == Method::GET {
        let content = if retention {
            object
                .headers
                .get(MODE)
                .map(|mode| {
                    format!(
                        "{}{}",
                        field("Mode", mode),
                        field(
                            "RetainUntilDate",
                            object
                                .headers
                                .get(UNTIL)
                                .map(String::as_str)
                                .unwrap_or_default()
                        )
                    )
                })
                .unwrap_or_default()
        } else {
            field(
                "Status",
                object
                    .headers
                    .get(HOLD)
                    .map(String::as_str)
                    .unwrap_or("OFF"),
            )
        };
        return Ok(xml_response(StatusCode::OK, root, &content));
    }
    if method != Method::PUT {
        return Err(s3_error(
            StatusCode::METHOD_NOT_ALLOWED,
            "MethodNotAllowed",
            "Object Lock subresources support GET and PUT",
        ));
    }
    let doc = xml(body)?;
    let element = doc.root_element();
    if !element.has_tag_name(root) {
        return Err(malformed("Unexpected Object Lock XML root"));
    }
    fields(
        element,
        if retention {
            &["Mode", "RetainUntilDate"]
        } else {
            &["Status"]
        },
    )?;
    if retention {
        let bypass = bypass(headers)?;
        for field in ["Mode", "RetainUntilDate"] {
            if element.children().any(|n| n.has_tag_name(field))
                && child_text(element, field).is_none()
            {
                return Err(malformed("Retention fields cannot be empty"));
            }
        }
        let new_mode = child_text(element, "Mode");
        let until = child_text(element, "RetainUntilDate");
        let next = retained(new_mode, until, true)?;
        let old = retained(
            object.headers.get(MODE).map(String::as_str),
            object.headers.get(UNTIL).map(String::as_str),
            false,
        )?;
        if let Some(old) = old
            && old > Utc::now()
        {
            let shortened = next.is_none_or(|next| next < old);
            if object.headers.get(MODE).is_some_and(|v| v == "COMPLIANCE") {
                if shortened || new_mode != Some("COMPLIANCE") {
                    return Err(denied());
                }
            } else if (shortened
                || new_mode != Some("GOVERNANCE") && new_mode != Some("COMPLIANCE"))
                && !bypass
            {
                return Err(denied());
            }
        }
        object.headers.remove(MODE);
        object.headers.remove(UNTIL);
        if let (Some(mode), Some(until)) = (new_mode, next) {
            object.headers.insert(MODE.into(), mode.into());
            object.headers.insert(
                UNTIL.into(),
                until.to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true),
            );
        }
    } else {
        let status = child_text(element, "Status")
            .filter(|s| matches!(*s, "ON" | "OFF"))
            .ok_or_else(|| invalid("Legal hold must be ON or OFF"))?;
        object.headers.insert(HOLD.into(), status.into());
    }
    db.execute(
        "UPDATE s3_objects SET headers=?4 WHERE bucket=?1 AND key=?2 AND version=?3",
        params![
            bucket,
            key,
            object.version,
            serde_json::to_string(&object.headers)?
        ],
    )?;
    if retention {
        notifications::emit(
            db, bucket, key, config,
            notifications::Event::Retention(
                object.headers.get(MODE).map(String::as_str),
                object.headers.get(UNTIL).map(String::as_str),
            ),
            &object.version, Some((object.size, &object.etag)),
        )?;
    }
    response(StatusCode::OK, &[], Vec::new())
}

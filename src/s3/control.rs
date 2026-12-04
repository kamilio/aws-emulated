use super::*;

pub(super) fn is_request(uri: &Uri, headers: &HeaderMap) -> bool {
    uri.path().starts_with("/v20180820/tags/") && headers.contains_key("x-amz-account-id")
}

pub(crate) fn dispatch(
    store: &Store,
    ctx: &Context,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    body: &[u8],
) -> Result<Response, Error> {
    let account = header(headers, "x-amz-account-id");
    if account.len() != 12 || !account.bytes().all(|b| b.is_ascii_digit()) {
        return Err(invalid("AccountId must contain twelve digits"));
    }
    if account != ctx.account {
        return Err(s3_error(
            StatusCode::FORBIDDEN,
            "AccessDenied",
            "AccountId differs from the caller account",
        ));
    }
    let arn = decode(uri.path().trim_start_matches("/v20180820/tags/"))?;
    let prefix = format!("arn:{}:s3:::", ctx.partition());
    let bucket = arn
        .strip_prefix(&prefix)
        .filter(|name| !name.is_empty() && !name.contains(['/', ':']))
        .ok_or_else(|| invalid("Only general purpose bucket ARNs are supported"))?;
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let (owner, configuration): (String, String) = tx
        .query_row(
            "SELECT account,configuration FROM s3_buckets WHERE name=?1",
            [bucket],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?
        .ok_or_else(|| {
            s3_error(
                StatusCode::NOT_FOUND,
                "NoSuchBucket",
                "The specified bucket does not exist",
            )
        })?;
    if owner != account {
        return Err(s3_error(
            StatusCode::FORBIDDEN,
            "AccessDenied",
            "The bucket belongs to a different local account",
        ));
    }
    let mut config: Value = serde_json::from_str(&configuration)?;
    let mut tags = BTreeMap::new();
    if let Some(saved) = config["tagging"].as_str() {
        let document = xml(saved.as_bytes())?;
        for tag in document.descendants().filter(|n| n.has_tag_name("Tag")) {
            tags.insert(
                child_text(tag, "Key").unwrap_or_default().to_owned(),
                child_text(tag, "Value").unwrap_or_default().to_owned(),
            );
        }
    }
    if method == Method::POST {
        let document = xml(body)?;
        if !document.root_element().has_tag_name("TagResourceRequest") {
            return Err(invalid("Expected TagResourceRequest"));
        }
        let supplied = document
            .root_element()
            .children()
            .find(|n| n.has_tag_name("Tags"))
            .ok_or_else(|| invalid("Tags are required"))?;
        validate_tags(&document, 50)?;
        let entries: Vec<_> = supplied
            .children()
            .filter(|n| n.has_tag_name("Tag"))
            .collect();
        if entries.is_empty() {
            return Err(invalid("At least one tag is required"));
        }
        for tag in entries {
            let key = child_text(tag, "Key").ok_or_else(|| invalid("Missing tag key"))?;
            let value = child_text(tag, "Value").unwrap_or_default();
            if key.is_empty() || key.to_ascii_lowercase().starts_with("aws:") {
                return Err(invalid(
                    "Tag keys must be nonempty and cannot use the aws: prefix",
                ));
            }
            tags.insert(key.to_owned(), value.to_owned());
        }
        if tags.len() > 50 {
            return Err(invalid("A bucket can have at most 50 tags"));
        }
    } else if method == Method::DELETE {
        let keys: Vec<_> = url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
            .filter(|(key, _)| key == "tagKeys")
            .map(|(_, value)| value.into_owned())
            .collect();
        if keys.is_empty()
            || keys.len() > 50
            || keys.iter().any(|k| {
                k.is_empty()
                    || k.chars().count() > 128
                    || k.to_ascii_lowercase().starts_with("aws:")
            })
        {
            return Err(invalid("Supply between one and fifty valid tag keys"));
        }
        for key in keys {
            tags.remove(&key);
        }
    } else if method != Method::GET {
        return Err(s3_error(
            StatusCode::METHOD_NOT_ALLOWED,
            "MethodNotAllowed",
            "Unsupported bucket tag method",
        ));
    }
    let content: String = tags
        .iter()
        .map(|(key, value)| format!("<Tag>{}{}</Tag>", field("Key", key), field("Value", value)))
        .collect();
    if method == Method::GET {
        return Ok((StatusCode::OK, [("content-type", "application/xml")], format!("<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListTagsForResourceResult xmlns=\"http://awss3control.amazonaws.com/doc/2018-08-20/\"><Tags>{content}</Tags></ListTagsForResourceResult>")).into_response());
    }
    if tags.is_empty() {
        config
            .as_object_mut()
            .expect("bucket configuration")
            .remove("tagging");
    } else {
        config["tagging"] = json!(format!(
            "<Tagging xmlns=\"{NS}\"><TagSet>{content}</TagSet></Tagging>"
        ));
    }
    tx.execute(
        "UPDATE s3_buckets SET configuration=?1 WHERE name=?2",
        params![config.to_string(), bucket],
    )?;
    tx.commit()?;
    Ok(StatusCode::NO_CONTENT.into_response())
}

use super::*;

pub(super) struct Target {
    id: String,
    pub(super) arn: String,
    kind: String,
    events: Vec<String>,
    prefix: Option<String>,
    suffix: Option<String>,
}
pub(super) fn parse(ctx: &Context, body: &[u8]) -> Result<(Vec<Target>, bool), Error> {
    let document = xml(body)?;
    let root = document.root_element();
    if !root.has_tag_name("NotificationConfiguration") {
        return Err(invalid("Expected NotificationConfiguration"));
    }
    let mut targets: Vec<Target> = Vec::new();
    let mut eventbridge = false;
    let mut ids = BTreeSet::new();
    for node in root.children().filter(|n| n.is_element()) {
        let kind = node.tag_name().name();
        if kind == "EventBridgeConfiguration" {
            if eventbridge || node.children().any(|n| n.is_element()) {
                return Err(invalid(
                    "EventBridgeConfiguration must be a single empty element",
                ));
            }
            eventbridge = true;
            continue;
        }
        let (member, service) = match kind {
            "QueueConfiguration" => ("Queue", "sqs"),
            "TopicConfiguration" => ("Topic", "sns"),
            "CloudFunctionConfiguration" => ("CloudFunction", "lambda"),
            _ => return Err(Error::unsupported("S3 notification destination type")),
        };
        let mut seen = BTreeSet::new();
        for child in node.children().filter(|n| n.is_element()) {
            let name = child.tag_name().name();
            if !["Id", "Event", "Filter", member].contains(&name)
                || (name != "Event" && !seen.insert(name))
            {
                return Err(invalid("Invalid or repeated notification field"));
            }
        }
        let arn = child_text(node, member).ok_or_else(|| invalid("Missing destination ARN"))?;
        let parts: Vec<_> = arn.split(':').collect();
        if parts.len() < 6
            || parts[0] != "arn"
            || parts[1] != ctx.partition()
            || parts[2] != service
            || parts[3] != ctx.region
            || parts[4].len()!=12 || !parts[4].bytes().all(|b|b.is_ascii_digit())
            || (service != "sns" && parts[4] != ctx.account)
            || (service == "lambda"
                && !(matches!(parts.len(), 7 | 8)
                    && parts[5] == "function"
                    && !parts[6].is_empty()))
            || (service != "lambda"
                && (parts.len() != 6 || parts[5].is_empty() || parts[5].ends_with(".fifo")))
        {
            return Err(invalid(
                "Notifications require same-region standard SQS/SNS or Lambda ARNs; SQS and Lambda must belong to the bucket account",
            ));
        }
        let id = child_text(node, "Id")
            .map(str::to_owned)
            .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
        if id.is_empty() || id.len() > 255 || !ids.insert(id.clone()) {
            return Err(invalid(
                "Notification IDs must be distinct and contain 1 to 255 bytes",
            ));
        }
        let events = node
            .children()
            .filter(|n| n.has_tag_name("Event"))
            .map(|n| n.text().unwrap_or_default().to_owned())
            .collect::<Vec<_>>();
        if events.is_empty() {
            return Err(invalid("A notification needs at least one event"));
        }
        for event in &events {
            if !matches!(
                event.as_str(),
                "s3:ObjectCreated:*"
                    | "s3:ObjectCreated:Put"
                    | "s3:ObjectCreated:Post"
                    | "s3:ObjectCreated:Copy"
                    | "s3:ObjectCreated:CompleteMultipartUpload"
                    | "s3:ObjectRemoved:*"
                    | "s3:ObjectRemoved:Delete"
                    | "s3:ObjectRemoved:DeleteMarkerCreated"
                    | "s3:ObjectRestore:*"
                    | "s3:ObjectRestore:Post"
                    | "s3:ObjectRestore:Completed"
                    | "s3:ObjectRestore:Delete"
                    | "s3:ObjectAnnotation:*"
                    | "s3:ObjectAnnotation:Put"
                    | "s3:ObjectAnnotation:Delete"
                    | "s3:ObjectRetention:Put"
                    | "s3:ObjectTagging:*"
                    | "s3:ObjectTagging:Put"
                    | "s3:ObjectTagging:Delete"
                    | "s3:LifecycleTransition"
                    | "s3:IntelligentTiering"
                    | "s3:LifecycleExpiration:*"
                    | "s3:LifecycleExpiration:Delete"
                    | "s3:LifecycleExpiration:DeleteMarkerCreated"
            ) {
                return Err(Error::unsupported(&format!(
                    "S3 notification event {event}"
                )));
            }
        }
        let mut prefix = None;
        let mut suffix = None;
        if let Some(filter) = node.children().find(|n| n.has_tag_name("Filter")) {
            let children = filter
                .children()
                .filter(|n| n.is_element())
                .collect::<Vec<_>>();
            if children.len() != 1 || !children[0].has_tag_name("S3Key") {
                return Err(invalid("Filter requires S3Key"));
            }
            let mut names = BTreeSet::new();
            for rule in children[0].children().filter(|n| n.is_element()) {
                if !rule.has_tag_name("FilterRule")
                    || rule.children().filter(|n| n.is_element()).count() != 2
                {
                    return Err(invalid("Invalid filter rule"));
                }
                let name =
                    child_text(rule, "Name").ok_or_else(|| invalid("Missing filter rule name"))?;
                let value = rule
                    .children()
                    .find(|n| n.has_tag_name("Value"))
                    .ok_or_else(|| invalid("Missing filter value"))?
                    .text()
                    .unwrap_or_default();
                if !names.insert(name)
                    || !matches!(name, "prefix" | "suffix")
                    || value.len() > 1024
                    || value.contains('*')
                {
                    return Err(invalid("Invalid or repeated filter rule"));
                }
                decode(&value.replace('+', " "))?;
                if name == "prefix" {
                    prefix = Some(value.to_owned());
                } else {
                    suffix = Some(value.to_owned());
                }
            }
        }
        let decoded_prefix = decode(&prefix.as_deref().unwrap_or_default().replace('+', " "))?;
        let decoded_suffix = decode(&suffix.as_deref().unwrap_or_default().replace('+', " "))?;
        for other in &targets {
            let other_prefix = decode(
                &other
                    .prefix
                    .as_deref()
                    .unwrap_or_default()
                    .replace('+', " "),
            )?;
            let other_suffix = decode(
                &other
                    .suffix
                    .as_deref()
                    .unwrap_or_default()
                    .replace('+', " "),
            )?;
            if (decoded_prefix.starts_with(&other_prefix)
                || other_prefix.starts_with(&decoded_prefix))
                && (decoded_suffix.ends_with(&other_suffix)
                    || other_suffix.ends_with(&decoded_suffix))
                && events.iter().any(|a| {
                    other
                        .events
                        .iter()
                        .any(|b| matches_event(a, b) || matches_event(b, a))
                })
            {
                return Err(invalid(
                    "Notification filters overlap for the same event types",
                ));
            }
        }
        targets.push(Target {
            id,
            arn: arn.into(),
            kind: kind.into(),
            events,
            prefix,
            suffix,
        });
    }
    if targets.len() > 100 {
        return Err(invalid(
            "At most 100 notification configurations are supported",
        ));
    }
    Ok((targets, eventbridge))
}
fn matches_event(pattern: &str, event: &str) -> bool {
    pattern == event
        || pattern
            .strip_suffix('*')
            .is_some_and(|prefix| event.starts_with(prefix))
}
fn encoded(value: &str) -> String {
    url::form_urlencoded::byte_serialize(value.as_bytes()).collect()
}
fn serialize(targets: &[Target], eventbridge: bool) -> String {
    let mut content = String::new();
    for target in targets {
        let member = match target.kind.as_str() {
            "QueueConfiguration" => "Queue",
            "TopicConfiguration" => "Topic",
            _ => "CloudFunction",
        };
        content.push_str(&format!(
            "<{}>{}{}",
            target.kind,
            field("Id", &target.id),
            field(member, &target.arn)
        ));
        for event in &target.events {
            content.push_str(&field("Event", event));
        }
        if target.prefix.is_some() || target.suffix.is_some() {
            content.push_str("<Filter><S3Key>");
            for (name, value) in [("prefix", &target.prefix), ("suffix", &target.suffix)] {
                if let Some(value) = value {
                    content.push_str(&format!(
                        "<FilterRule>{}{}</FilterRule>",
                        field("Name", name),
                        field("Value", value)
                    ));
                }
            }
            content.push_str("</S3Key></Filter>");
        }
        content.push_str(&format!("</{}>", target.kind));
    }
    if eventbridge {
        content.push_str("<EventBridgeConfiguration/>");
    }
    format!("<NotificationConfiguration xmlns=\"{NS}\">{content}</NotificationConfiguration>")
}
#[allow(clippy::too_many_arguments)]
pub(super) fn configuration(
    db: &Connection,
    ctx: &Context,
    method: &Method,
    bucket: &str,
    region: &str,
    headers: &HeaderMap,
    config: &Value,
    body: &[u8],
) -> Result<Response, Error> {
    if method == Method::GET {
        return response(
            StatusCode::OK,
            &[("content-type", "application/xml".into())],
            config["notification"]
                .as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| serialize(&[], false))
                .into_bytes(),
        );
    }
    if method != Method::PUT {
        return Err(Error::unsupported("S3 notification configuration method"));
    }
    let ctx = Context {
        region: region.into(),
        ..ctx.clone()
    };
    let (targets, eventbridge) = parse(&ctx, body)?;
    let skip = skip_validation(headers)?;
    if !skip {
        let test = json!({"Service":"Amazon S3","Event":"s3:TestEvent","Time":timestamp(now()),"Bucket":bucket,"RequestId":uuid::Uuid::new_v4().to_string(),"HostId":"local"}).to_string();
        for target in &targets {
            let result = if target.kind == "CloudFunctionConfiguration" {
                #[cfg(feature = "lambda")]
                {
                    crate::lambda::validate_event_target(db, &ctx, &target.arn)
                }
                #[cfg(not(feature = "lambda"))]
                {
                    Err(Error::new("ServiceDisabled", "Lambda is not enabled"))
                }
            } else {
                send(db, &ctx, &target.arn, &test)
            };
            if let Err(error) = result {
                return Err(if error.status.is_server_error() {
                    error
                } else {
                    invalid("Unable to validate the destination configuration")
                });
            }
        }
    }
    let mut config = config.clone();
    config["notification"] = json!(serialize(&targets, eventbridge));
    db.execute(
        "UPDATE s3_buckets SET configuration=?2 WHERE name=?1",
        params![bucket, config.to_string()],
    )?;
    response(StatusCode::OK, &[], Vec::new())
}
pub(super) enum Event<'a> {
    Standard(&'a str),
    Copy(bool),
    RestorePost(&'a str),
    RestoreCompleted(&'a str, Option<i64>),
    PutAnnotation(&'a str, usize, &'a str),
    DeleteAnnotation(&'a str),
    Retention(Option<&'a str>, Option<&'a str>),
}

#[allow(clippy::too_many_arguments)]
pub(super) fn emit(
    db: &Connection,
    bucket: &str,
    key: &str,
    config: &Value,
    change: Event<'_>,
    version: &str,
    object: Option<(usize, &str)>,
) -> Result<(), Error> {
    let Some(configuration) = config["notification"].as_str() else {
        return Ok(());
    };
    let (account, region): (String, String) = db.query_row(
        "SELECT account,region FROM s3_buckets WHERE name=?1",
        [bucket],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    let ctx = Context {
        account,
        region,
        endpoint: String::new(),
        identity: None,
        access_key: String::new(),
    };
    let (targets, eventbridge) = parse(&ctx, configuration.as_bytes())?;
    let event = match change {
        Event::Standard(name) => name,
        Event::RestorePost(_) => "ObjectRestore:Post",
        Event::RestoreCompleted(..) => "ObjectRestore:Completed",
        Event::Copy(_) => "ObjectCreated:Copy",
        Event::PutAnnotation(..) => "ObjectAnnotation:Put",
        Event::DeleteAnnotation(_) => "ObjectAnnotation:Delete",
        Event::Retention(..) => "ObjectRetention:Put",
    };
    let targets = targets
        .into_iter()
        .filter(|t| {
            key.starts_with(
                &decode(&t.prefix.as_deref().unwrap_or_default().replace('+', " "))
                    .expect("validated filter"),
            ) && key.ends_with(
                &decode(&t.suffix.as_deref().unwrap_or_default().replace('+', " "))
                    .expect("validated filter"),
            ) && t
                .events
                .iter()
                .any(|pattern| matches_event(pattern, &format!("s3:{event}")))
        })
        .collect::<Vec<_>>();
    if targets.is_empty() && !eventbridge {
        return Ok(());
    }
    let sequence:i64 = db.query_row("INSERT INTO s3_notification_sequences(bucket,key,sequence) VALUES(?1,?2,1) ON CONFLICT(bucket,key) DO UPDATE SET sequence=sequence+1 RETURNING sequence", params![bucket,key], |r| r.get(0))?;
    let mut record = json!({"eventVersion":"2.7","eventSource":"aws:s3","awsRegion":ctx.region,"eventTime":timestamp(now()),"eventName":event,"userIdentity":{"principalId":ctx.account},"responseElements":{"x-amz-request-id":crate::request_metadata::id(),"x-amz-id-2":"local"},"s3":{"s3SchemaVersion":"1.0","bucket":{"name":bucket,"ownerIdentity":{"principalId":ctx.account},"arn":format!("arn:{}:s3:::{bucket}",ctx.partition())},"object":{"key":encoded(key),"sequencer":format!("{sequence:016X}")}}});
    let intelligent = event == "IntelligentTiering";
    let tagging = matches!(event, "ObjectTagging:Put" | "ObjectTagging:Delete");
    let access_tier: Option<String> = if intelligent { db.query_row("SELECT access_tier FROM s3_objects WHERE bucket=?1 AND key=?2 AND version=?3",params![bucket,key,version],|r|r.get(0))? } else {None};
    let transition = event == "LifecycleTransition";
    let lifecycle = event.starts_with("LifecycleExpiration:") || transition;
    let storage_class = if transition {
        let raw: String = db.query_row("SELECT headers FROM s3_objects WHERE bucket=?1 AND key=?2 AND version=?3", params![bucket, key, version], |r| r.get(0))?;
        let headers = serde_json::from_str(&raw)?;
        Some(storage::class(&headers).to_owned())
    } else { None };
    if let Some(class) = &storage_class {
        record["lifecycleEventData"] = json!({"transitionEventData":{"destinationStorageClass":class}});
    }
    if let Some(tier) = &access_tier { record["intelligentTieringEventData"] = json!({"destinationAccessTier":tier}); }
    let restore = event.starts_with("ObjectRestore:");
    if restore {
        record["s3"]["object"].as_object_mut().unwrap().remove("sequencer");
    }
    let service_event = lifecycle || intelligent || matches!(event, "ObjectRestore:Completed" | "ObjectRestore:Delete");
    if service_event {
        record["userIdentity"]["principalId"] = json!("s3.amazonaws.com");
        record["requestParameters"] = json!({"sourceIPAddress":"s3.amazonaws.com"});
    }
    if config.get("versioning").is_some() {
        record["s3"]["object"]["versionId"] = json!(version);
    }
    if let Some((size, etag)) = object {
        record["s3"]["object"]["size"] = json!(size);
        record["s3"]["object"]["eTag"] = json!(etag.trim_matches('"'));
    }
    match change {
        Event::Copy(has) => record["s3"]["object"]["hasObjectAnnotation"] = json!(has),
        Event::PutAnnotation(name, size, etag) => {
            record["s3"]["objectAnnotation"] = json!([{"name":name,"size":size,"eTag":etag.trim_matches('"')}]);
        }
        Event::DeleteAnnotation(name) => record["s3"]["objectAnnotation"] = json!([{"name":name}]),
        Event::Retention(mode, until) => {
            record["objectRetentionEventData"] = json!({"mode":mode,"retainUntilDate":until});
        }
        Event::RestoreCompleted(source, expiry) => {
            let mut data = json!({"lifecycleRestoreStorageClass":source});
            if let Some(until) = expiry {
                data["lifecycleRestorationExpiryTime"] = json!(timestamp(until));
            }
            record["glacierEventData"] = json!({"restoreEventData":data});
        }
        Event::RestorePost(_) | Event::Standard(_) => {}
    }
    if eventbridge {
        let deleted = event.starts_with("ObjectRemoved:") || event.starts_with("LifecycleExpiration:");
        let reason = match event {
            "ObjectCreated:Put" => "PutObject",
            "ObjectCreated:Post" => "POST Object",
            "ObjectCreated:Copy" => "CopyObject",
            "ObjectAnnotation:Put" => "PutObjectAnnotation",
            "ObjectAnnotation:Delete" => "DeleteObjectAnnotation",
            "ObjectCreated:CompleteMultipartUpload" => "CompleteMultipartUpload",
            "LifecycleTransition" => "Lifecycle Transition",
            _ if lifecycle => "Lifecycle Expiration",
            _ => "DeleteObject",
        };
        let mut detail = json!({"version":"0","bucket":{"name":bucket},"object":{"key":key,"sequencer":record["s3"]["object"]["sequencer"]},"request-id":record["responseElements"]["x-amz-request-id"],"requester":ctx.account,"reason":reason});
        if service_event {
            detail["requester"] = json!("s3.amazonaws.com");
        }
        if config.get("versioning").is_some() {
            detail["object"]["version-id"] = json!(version);
        }
        if let Some((size, etag)) = object {
            detail["object"]["size"] = json!(size);
            detail["object"]["etag"] = json!(etag.trim_matches('"'));
        }
        if let Some(tier) = &access_tier {
            detail["destination-access-tier"] = json!(tier);
            detail.as_object_mut().expect("detail").remove("reason");
        }
        if restore {
            detail["event-version"] = json!("1.3");
            detail["object"].as_object_mut().unwrap().remove("sequencer");
        }
        if tagging || restore || matches!(change, Event::Retention(..)) {
            detail.as_object_mut().expect("detail").remove("reason");
        }
        if let Some(class) = &storage_class {
            detail["destination-storage-class"] = json!(class);
        }
        if deleted {
            detail["deletion-type"] = json!(if event.ends_with(":DeleteMarkerCreated") {
                "Delete Marker Created"
            } else {
                "Permanently Deleted"
            });
        }
        if matches!(change, Event::PutAnnotation(..) | Event::DeleteAnnotation(_) | Event::Retention(..)) {
            detail["event-version"] = json!("1.3");
            detail["object"].as_object_mut().unwrap().remove("size");
        }
        let detail_type = match change {
            Event::Copy(has) => {
                detail["object"]["has-object-annotation"] = json!(has);
                "Object Created"
            }
            Event::PutAnnotation(name, size, etag) => {
                detail["object-annotation"] = json!({"name":name,"size":size,"etag":etag.trim_matches('"')});
                "Object Annotation Created"
            }
            Event::DeleteAnnotation(name) => {
                detail["object-annotation"] = json!({"name":name});
                "Object Annotation Removed"
            }
            Event::Retention(mode, until) => {
                detail["object-retention-event-data"] = json!({"mode":mode,"retain-until-date":until});
                "Object Retention Updated"
            }
            Event::RestorePost(source) => {
                detail["source-storage-class"] = json!(source);
                "Object Restore Initiated"
            }
            Event::RestoreCompleted(source, expiry) => {
                detail["source-storage-class"] = json!(source);
                if let Some(until) = expiry {
                    detail["restore-expiry-time"] = json!(timestamp(until));
                }
                "Object Restore Completed"
            }
            Event::Standard("ObjectRestore:Delete") => "Object Restore Expired",
            _ if deleted => "Object Deleted",
            _ if transition => "Object Storage Class Changed",
            _ if intelligent => "Object Access Tier Changed",
            Event::Standard("ObjectTagging:Put") => "Object Tags Added",
            Event::Standard("ObjectTagging:Delete") => "Object Tags Deleted",
            _ => "Object Created",
        };
        let envelope = json!({"version":"0","id":uuid::Uuid::new_v4().to_string(),"detail-type":detail_type,"source":"aws.s3","account":ctx.account,"time":record["eventTime"],"region":ctx.region,"resources":[record["s3"]["bucket"]["arn"]],"detail":detail});
        let target = format!(
            "arn:{}:events:{}:{}:event-bus/default",
            ctx.partition(),
            ctx.region,
            ctx.account
        );
        db.execute("INSERT INTO s3_notifications(account,region,target,document,available) VALUES(?1,?2,?3,?4,?5)",params![ctx.account,ctx.region,target,envelope.to_string(),now()])?;
    }
    for target in targets {
        record["s3"]["configurationId"] = json!(target.id);
        db.execute("INSERT INTO s3_notifications(account,region,target,document,available) VALUES(?1,?2,?3,?4,?5)", params![ctx.account,ctx.region,target.arn,json!({"Records":[record]}).to_string(),now()])?;
    }
    Ok(())
}
#[cfg(any(feature = "sns", feature = "discovery"))]
pub(super) fn sns_input(ctx: &Context, arn: &str, document: &str) -> Result<Value, Error> {
    let event: Value = serde_json::from_str(document)?;
    let source = if event["Event"]=="s3:TestEvent" {
        format!("arn:{}:s3:::{}",ctx.partition(),event["Bucket"].as_str().ok_or_else(||invalid("Missing notification bucket"))?)
    } else {
        event["Records"][0]["s3"]["bucket"]["arn"].as_str().ok_or_else(||invalid("Missing notification source"))?.to_owned()
    };
    Ok(json!({"TopicArn":arn,"Message":document,"Service":"s3","SourceArn":source,"ChainDepth":0}))
}

fn send(_db: &Connection, _ctx: &Context, arn: &str, _payload: &str) -> Result<(), Error> {
    match arn.split(':').nth(2) {
        #[cfg(feature = "eventbridge")]
        Some("events") => crate::eventbridge::route(
            _db,
            _ctx,
            "default",
            &serde_json::from_str(_payload)?,
            false,
            0,
        ),
        #[cfg(feature = "sqs")]
        Some("sqs") => {
            crate::sqs::send_to_arn(_db, arn, &json!({"MessageBody":_payload}))?;
            Ok(())
        }
        #[cfg(feature = "sns")]
        Some("sns") => {
            crate::sns::publish_service(_db, _ctx, &sns_input(_ctx,arn,_payload)?, 0)?;
            Ok(())
        }
        #[cfg(feature = "lambda")]
        Some("lambda") => crate::lambda::enqueue_event(_db, _ctx, arn, _payload.as_bytes(), 0),
        _ => Err(Error::new(
            "ServiceDisabled",
            "The notification destination service is not enabled",
        )),
    }
}
/// Deliver saved notifications atomically into enabled services' durable queues.
pub fn deliver(store: &Store) -> Result<usize, Error> {
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let rows = {
        let mut statement = tx.prepare("SELECT id,account,region,target,document,attempts FROM s3_notifications WHERE available<=?1 ORDER BY id LIMIT 100")?;
        statement
            .query_map([now()], |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, String>(4)?,
                    r.get::<_, i64>(5)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?
    };
    let mut delivered = 0;
    for (id, account, region, target, document, attempts) in rows {
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        tx.execute_batch("SAVEPOINT s3_notification")?;
        match send(&tx, &ctx, &target, &document) {
            Ok(()) => {
                tx.execute_batch("RELEASE s3_notification")?;
                tx.execute("DELETE FROM s3_notifications WHERE id=?1", [id])?;
                delivered += 1;
            }
            Err(error) => {
                tx.execute_batch("ROLLBACK TO s3_notification; RELEASE s3_notification")?;
                if error.status.is_server_error() {
                    return Err(error);
                }
                let disabled = error.code == "ServiceDisabled";
                let delay = if disabled { 1 } else { 1i64 << attempts.min(5) };
                tx.execute("UPDATE s3_notifications SET available=?2,attempts=?3,last_error=?4 WHERE id=?1", params![id, now()+delay, attempts + i64::from(!disabled), error.code])?;
            }
        }
    }
    tx.commit()?;
    Ok(delivered)
}

pub(super) fn skip_validation(headers: &HeaderMap) -> Result<bool, Error> {
    match header(headers, "x-amz-skip-destination-validation") {
        "" | "false" => Ok(false),
        "true" => Ok(true),
        _ => Err(invalid("Invalid skip destination validation header")),
    }
}

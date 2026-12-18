//! RDS event subscriptions and durable at-least-once SNS delivery.
use super::*;

pub(super) fn is_action(action: &str) -> bool {
    matches!(
        action,
        "CreateEventSubscription"
            | "DescribeEventSubscriptions"
            | "ModifyEventSubscription"
            | "DeleteEventSubscription"
            | "AddSourceIdentifierToSubscription"
            | "RemoveSourceIdentifierFromSubscription"
    )
}
fn topic<'a>(input: &'a Value, ctx: &Context) -> Result<Option<&'a str>, Error> {
    let Some(topic) = text(input, "SnsTopicArn") else {
        return Ok(None);
    };
    let prefix = format!(
        "arn:{}:sns:{}:{}:",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    if !topic.strip_prefix(&prefix).is_some_and(|name| {
        !name.is_empty()
            && name
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || b"_-".contains(&c))
    }) {
        return Err(Error::new(
            "SNSInvalidTopic",
            "Expected a standard SNS topic in this account and region; FIFO topics are not supported",
        ));
    }
    Ok(Some(topic))
}
fn missing(code: &str, message: impl Into<String>) -> Error {
    let mut error = Error::new(code, message);
    error.status = StatusCode::NOT_FOUND;
    error
}
#[cfg(any(feature = "sns", feature = "discovery"))]
fn topic_error(error: Error) -> Error {
    match error.code.as_str() {
        "NotFound" => missing("SNSTopicArnNotFound", "SNS topic does not exist"),
        "AuthorizationError" | "AccessDenied" | "AccessDeniedException" => {
            Error::new("SNSNoAuthorization", "Cannot access the SNS topic")
        }
        _ => error,
    }
}
pub(super) fn handle(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if let Some(topic) = topic(input, ctx)? {
        #[cfg(feature = "sns")]
        crate::sns::handle(store, ctx, "GetTopicAttributes", &json!({"TopicArn":topic}))
            .map_err(topic_error)?;
        #[cfg(not(feature = "sns"))]
        {
            let _ = topic;
            return Err(Error::new(
                "ServiceDisabled",
                "Enable SNS or configure local SNS discovery",
            ));
        }
    }
    apply(store, ctx, action, input, false)
}
#[cfg(feature = "discovery")]
pub(super) async fn dispatch(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
    services: Option<&crate::discovery::Discovery>,
) -> Result<Value, Error> {
    let Some(services) = services else {
        return handle(store, ctx, action, input);
    };
    if let Some(topic) = topic(input, ctx)? {
        services
            .query(
                ctx,
                "sns",
                &[
                    ("Action", "GetTopicAttributes"),
                    ("Version", "2010-03-31"),
                    ("TopicArn", topic),
                ],
            )
            .await
            .map_err(topic_error)?;
    }
    apply(store, ctx, action, input, true)
}
fn values(input: &Value, key: &str) -> Result<Vec<String>, Error> {
    members(input, key)?
        .into_values()
        .map(|v| Ok(required(&v, "Value")?.to_owned()))
        .collect::<Result<BTreeSet<_>, Error>>()
        .map(|v| v.into_iter().collect())
}
fn source_exists(db: &Connection, ctx: &Context, source: &str, id: &str) -> Result<(), Error> {
    let kind = match source {
        "db-instance" => "db",
        "db-cluster" => "cluster",
        "db-snapshot" => "snapshot",
        "db-cluster-snapshot" => "cluster-snapshot",
        "db-parameter-group" => "pg",
        "db-proxy" => "db-proxy",
        "data-group" => "data-group",
        _ => return Err(missing("SourceNotFound", "Event source does not exist")),
    };
    let exists = if kind == "db-proxy" {
        list(db, ctx, kind)?
            .iter()
            .any(|doc| doc["DBProxyName"] == id)
    } else {
        match load(db, ctx, kind, id) {
            Ok(_) => true,
            Err(error) if error.status == StatusCode::NOT_FOUND => false,
            Err(error) => return Err(error),
        }
    };
    if !exists {
        return Err(missing(
            "SourceNotFound",
            format!("Event source {id} does not exist"),
        ));
    }
    Ok(())
}
fn validate(db: &Connection, ctx: &Context, doc: &Value, check_sources: bool) -> Result<(), Error> {
    let source = text(doc, "SourceType");
    let catalog = events::categories(
        &source
            .map(|source| json!({"SourceType":source}))
            .unwrap_or_else(|| json!({})),
    )?;
    for category in doc["EventCategoriesList"].as_array().into_iter().flatten() {
        if !catalog["EventCategoriesMapList"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| {
                item["EventCategories"]
                    .as_array()
                    .unwrap()
                    .contains(category)
            })
        {
            return Err(missing(
                "SubscriptionCategoryNotFound",
                "Event category is not valid for the selected source type",
            ));
        }
    }
    let ids = doc["SourceIdsList"].as_array().unwrap();
    if !ids.is_empty() && source.is_none() {
        return Err(Error::new(
            "InvalidParameterCombination",
            "SourceIds require SourceType",
        ));
    }
    if check_sources {
        for id in ids {
            source_exists(db, ctx, source.unwrap(), id.as_str().unwrap())?;
        }
    }
    Ok(())
}
fn apply(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
    remote: bool,
) -> Result<Value, Error> {
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    if action == "DescribeEventSubscriptions" {
        no_filters(input)?;
        let docs = if let Some(name) = text(input, "SubscriptionName") {
            vec![load(&tx, ctx, "es", name)?]
        } else {
            list(&tx, ctx, "es")?
        };
        return page(
            ctx,
            action,
            input,
            "EventSubscriptionsList",
            docs.into_iter().map(public).collect(),
        );
    }
    let name = required(input, "SubscriptionName")?;
    if name.len() >= 255 {
        return Err(invalid("SubscriptionName must be less than 255 characters"));
    }
    let creating = action == "CreateEventSubscription";
    let mut doc = if creating {
        if tx.query_row("SELECT EXISTS(SELECT 1 FROM rds_resources WHERE account=?1 AND region=?2 AND kind='es' AND name=?3)", params![ctx.account, ctx.region, name], |row| row.get::<_, bool>(0))? {
            return Err(Error::new(
                "SubscriptionAlreadyExist",
                "Event subscription already exists",
            ));
        }
        json!({"CustomerAwsId":ctx.account,"CustSubscriptionId":name,"SnsTopicArn":required(input,"SnsTopicArn")?,"Status":"active","SubscriptionCreationTime":chrono::Utc::now().to_rfc3339(),
            "SourceIdsList":values(input,"SourceIds")?,"EventCategoriesList":[],"Enabled":true,"EventSubscriptionArn":arn(ctx,"es",name),"Tags":tags(input)?,"Local":{"Id":uuid::Uuid::new_v4().to_string(),"RemoteSns":remote}})
    } else {
        load(&tx, ctx, "es", name)?
    };
    match action {
        "CreateEventSubscription" | "ModifyEventSubscription" => {
            if let Some(source) = text(input, "SourceType") {
                doc["SourceType"] = json!(source);
            }
            if let Some(topic) = text(input, "SnsTopicArn") {
                doc["SnsTopicArn"] = json!(topic);
                doc["Local"]["RemoteSns"] = json!(remote);
            }
            if let Some(enabled) = text(input, "Enabled") {
                doc["Enabled"] = json!(match enabled {
                    "true" => true,
                    "false" => false,
                    _ => return Err(invalid("Enabled must be true or false")),
                });
            }
            if input
                .as_object()
                .unwrap()
                .keys()
                .any(|key| key.starts_with("EventCategories."))
            {
                doc["EventCategoriesList"] = json!(values(input, "EventCategories")?);
            }
            validate(&tx, ctx, &doc, creating)?;
        }
        "AddSourceIdentifierToSubscription" | "RemoveSourceIdentifierFromSubscription" => {
            let id = required(input, "SourceIdentifier")?;
            let source = text(&doc, "SourceType")
                .ok_or_else(|| {
                    invalid("Subscription needs a SourceType before selecting identifiers")
                })?
                .to_owned();
            let ids = doc["SourceIdsList"].as_array_mut().unwrap();
            if action == "AddSourceIdentifierToSubscription" {
                source_exists(&tx, ctx, &source, id)?;
                if !ids.contains(&json!(id)) {
                    ids.push(json!(id));
                }
            } else {
                if !ids.contains(&json!(id)) {
                    return Err(missing(
                        "SourceNotFound",
                        "Identifier is not in the subscription",
                    ));
                }
                ids.retain(|value| value != id);
            }
        }
        "DeleteEventSubscription" => {
            tx.execute("DELETE FROM rds_resources WHERE account=?1 AND region=?2 AND kind='es' AND name=?3", params![ctx.account,ctx.region,name])?;
            tx.execute(
                "DELETE FROM rds_event_deliveries WHERE subscription_id=?1",
                [required(&doc["Local"], "Id")?],
            )?;
            doc["Status"] = json!("deleting");
        }
        _ => return Err(Error::unsupported(action)),
    }
    if action != "DeleteEventSubscription" {
        save(&tx, ctx, "es", name, &doc)?;
    }
    tx.commit()?;
    Ok(json!({"EventSubscription":public(doc)}))
}

pub(super) fn initialize(db: &Connection) -> rusqlite::Result<()> {
    db.execute_batch("CREATE TABLE IF NOT EXISTS rds_event_deliveries(id INTEGER PRIMARY KEY AUTOINCREMENT,subscription_id TEXT NOT NULL,account TEXT NOT NULL,region TEXT NOT NULL,topic TEXT NOT NULL,source_arn TEXT NOT NULL,event TEXT NOT NULL,remote INTEGER NOT NULL,attempts INTEGER NOT NULL DEFAULT 0,available INTEGER NOT NULL DEFAULT 0,last_error TEXT);
        CREATE INDEX IF NOT EXISTS rds_event_deliveries_available ON rds_event_deliveries(available,id);
        CREATE INDEX IF NOT EXISTS rds_event_deliveries_subscription ON rds_event_deliveries(subscription_id);
        DROP TRIGGER IF EXISTS rds_event_subscription_delivery;
        CREATE TRIGGER rds_event_subscription_delivery AFTER INSERT ON rds_events BEGIN
        INSERT INTO rds_event_deliveries(subscription_id,account,region,topic,source_arn,event,remote)
        SELECT json_extract(document,'$.Local.Id'),NEW.account,NEW.region,json_extract(document,'$.SnsTopicArn'),json_extract(document,'$.EventSubscriptionArn'),
            json_object('Event Source',NEW.source,'Event Time',strftime('%Y-%m-%dT%H:%M:%fZ',NEW.time/1000.0,'unixepoch'),'Source ID',NEW.name,'Source ARN',NEW.arn,'Event Message',NEW.message,'Event Categories',json_array(NEW.category)),COALESCE(json_extract(document,'$.Local.RemoteSns'),0)
        FROM rds_resources WHERE kind='es' AND account=NEW.account AND region=NEW.region AND json_extract(document,'$.Enabled')=1
            AND (json_extract(document,'$.SourceType') IS NULL OR json_extract(document,'$.SourceType')=NEW.source)
            AND (json_array_length(document,'$.SourceIdsList')=0 OR NEW.name IN (SELECT value FROM json_each(document,'$.SourceIdsList')))
            AND (json_array_length(document,'$.EventCategoriesList')=0 OR NEW.category IN (SELECT value FROM json_each(document,'$.EventCategoriesList')));
        END;")
}

/// Drain at most 100 notifications within a 250ms remote delivery budget.
pub async fn deliver(
    store: &Store,
    #[cfg(feature = "discovery")] services: Option<&crate::discovery::Discovery>,
) -> Result<usize, Error> {
    let now = chrono::Utc::now().timestamp_millis();
    let rows = {
        let db = store.lock()?;
        let mut stmt = db.prepare("SELECT id,account,region,topic,source_arn,event,remote,attempts FROM rds_event_deliveries WHERE available<=?1 ORDER BY id LIMIT 100")?;
        stmt.query_map([now], |row| {
            Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, String>(3)?,
                row.get::<_, String>(4)?,
                row.get::<_, String>(5)?,
                row.get::<_, bool>(6)?,
                row.get::<_, u32>(7)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    let mut count = 0;
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_millis(250);
    for (id, account, region, topic, source, message, remote, attempts) in rows {
        if tokio::time::Instant::now() >= deadline {
            break;
        }
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        #[cfg(not(any(feature = "sns", feature = "discovery")))]
        let _ = &ctx;
        let input = json!({"TopicArn":topic,"Message":message,"Subject":"RDS Notification Message","Service":"rds","SourceArn":source,"ChainDepth":0});
        let result = if remote {
            #[cfg(feature = "discovery")]
            {
                if let Some(services) = services {
                    tokio::time::timeout_at(
                        deadline,
                        services.json(&ctx, "sns", "AwsEmulatedSns.PublishServiceEvent", &input),
                    )
                    .await
                    .unwrap_or_else(|_| {
                        Err(Error::internal("Local SNS notification deadline exceeded"))
                    })
                    .map(|_| ())
                } else {
                    Err(Error::new(
                        "ServiceDisabled",
                        "SNS discovery is unavailable",
                    ))
                }
            }
            #[cfg(not(feature = "discovery"))]
            {
                Err(Error::new(
                    "ServiceDisabled",
                    "SNS discovery is unavailable",
                ))
            }
        } else {
            #[cfg(feature = "sns")]
            {
                let mut db = store.lock()?;
                let tx = db.transaction()?;
                let result = crate::sns::publish_service(&tx, &ctx, &input, 0).map(|_| ());
                if result.is_ok() {
                    tx.execute("DELETE FROM rds_event_deliveries WHERE id=?1", [id])?;
                    tx.commit()?;
                }
                result
            }
            #[cfg(not(feature = "sns"))]
            {
                let _ = &input;
                Err(Error::new("ServiceDisabled", "SNS is disabled"))
            }
        };
        match result {
            Ok(()) => {
                if remote {
                    store
                        .lock()?
                        .execute("DELETE FROM rds_event_deliveries WHERE id=?1", [id])?;
                }
                count += 1;
            }
            Err(error) => {
                store.lock()?.execute("UPDATE rds_event_deliveries SET attempts=?2,available=?3,last_error=?4 WHERE id=?1", params![id,attempts.saturating_add(1),now+(1i64<<attempts.min(6))*1000,error.to_string()])?;
            }
        }
    }
    #[cfg(any(feature = "eventbridge", feature = "discovery"))]
    events::publish(
        store,
        #[cfg(feature = "discovery")]
        services,
    )
    .await?;
    Ok(count)
}

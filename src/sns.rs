//! Persistent SNS topics, subscriptions and local SQS/Lambda/Firehose deliveries.
mod authorization;
mod confirmation;
mod data_protection;
mod policy;
mod platform;
mod sms;
pub use platform::platform_messages;
#[cfg(feature = "discovery")]
mod discovered;
mod filter;
#[cfg(feature = "discovery")]
pub use discovered::deliver as deliver_discovered;
pub mod http;
pub mod signing;
use crate::{Context, Error, Store};
use base64::{Engine, engine::general_purpose::STANDARD};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

#[cfg(feature = "discovery")]
pub async fn handle_discovered(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
    services: Option<&crate::discovery::Discovery>,
) -> Result<Value, Error> {
    let ctx = authorization::resolve(store, ctx, services).await?;
    handle(store, &ctx, action, input)
}

/// Local service handoff preserving Lambda recursion depth across processes.
#[doc(hidden)]
pub fn publish_service_event(store: &Store, ctx: &Context, input: &Value) -> Result<Value, Error> {
    if crate::iam_identity::identity_id(ctx)?.is_some() || ctx.identity.is_some() {
        return Err(authorization::denied());
    }
    publish_service_event_inner(store, ctx, input)
}

#[cfg(feature = "discovery")]
pub async fn publish_service_event_discovered(store: &Store, ctx: &Context, input: &Value, services: Option<&crate::discovery::Discovery>) -> Result<Value, Error> {
    if crate::iam_identity::identity_id(ctx)?.is_some() || ctx.identity.is_some() {
        return Err(authorization::denied());
    }
    let ctx = service_context(store, ctx, input, services).await?;
    publish_service_event_inner(store, &ctx, input)
}

#[cfg(feature = "discovery")]
pub(crate) async fn service_context(store: &Store, ctx: &Context, input: &Value, services: Option<&crate::discovery::Discovery>) -> Result<Context, Error> {
    if input.get("RoleArn").is_none() { return Ok(ctx.clone()); }
    authorization::service_source(ctx, input)?;
    let identity = crate::service_role::resolve(store, ctx, input, services).await.map_err(authorization::assume_error)?;
    let ctx = Context { identity: Some(identity), ..ctx.clone() };
    authorization::resolve(store, &ctx, services).await
}

fn publish_service_event_inner(store: &Store, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let depth = input["ChainDepth"]
        .as_u64()
        .and_then(|v| u32::try_from(v).ok())
        .ok_or_else(|| invalid("Invalid service event chain depth"))?;
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let result = if input.get("Service").is_some() || input.get("SourceArn").is_some() || input.get("RoleArn").is_some() {
        publish_service(&tx, ctx, input, depth)?
    } else { publish(&tx, ctx, input, depth)? };
    tx.commit()?;
    Ok(result)
}

pub(crate) fn publish_service(db: &Connection, ctx: &Context, input: &Value, depth: u32) -> Result<Value, Error> {
    if input.get("RoleArn").is_some() {
        authorization::service_source(ctx, input)?;
        let caller = if ctx.identity.is_none() {
            Context { identity: Some(crate::service_role::identity(db, ctx, input).map_err(authorization::assume_error)?), ..ctx.clone() }
        } else { ctx.clone() };
        let identity = caller.identity.as_ref().ok_or_else(authorization::denied)?;
        crate::service_role::validate(input, identity)?;
        authorization::check(db, &caller, "Publish", input)?;
        if input.get("PublishBatchRequestEntries").is_some() {
            return publish_batch(db, &caller, input, depth);
        }
        return publish(db, &caller, input, depth);
    }
    authorization::service(db,ctx,input)?;
    publish(db,ctx,input,depth)
}

/// Handle SNS Query parameters. Pending fan-out is drained by `deliver`.
pub fn handle(store: &Store, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let result = dispatch(&tx, ctx, action, input)?;
    tx.commit()?;
    Ok(result)
}

pub(crate) fn dispatch(tx: &Connection, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    authorization::check(tx, ctx, action, input)?;
    let result = match action {
        action if sms::handles(action) => sms::handle(tx,ctx,action,input)?,
        action if platform::handles(action) => platform::handle(tx,ctx,action,input)?,
        "CreateTopic" => {
            let name = required(input, "Name")?;
            let fifo = name.ends_with(".fifo");
            let base = name.strip_suffix(".fifo").unwrap_or(name);
            if name.len() > 256
                || base.is_empty()
                || !base
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || b"_-".contains(&c))
            {
                return Err(invalid("Invalid topic name"));
            }
            let arn = format!(
                "arn:{}:sns:{}:{}:{name}",
                ctx.partition(),
                ctx.region,
                ctx.account
            );
            let mut topic = json!({"TopicArn":arn,"Owner":ctx.account,"Sequence":0,"Tags":{},"Attributes":{"DisplayName":"","FifoTopic":fifo.to_string(),"TracingConfig":"PassThrough","SignatureVersion":"1"}});
            topic["Attributes"]["Policy"]=json!(json!({"Version":"2008-10-17","Id":format!("{arn}/policy"),"Statement":[{"Sid":"__default_statement_ID","Effect":"Allow","Principal":{"AWS":"*"},"Action":["SNS:GetTopicAttributes","SNS:SetTopicAttributes","SNS:AddPermission","SNS:RemovePermission","SNS:DeleteTopic","SNS:Subscribe","SNS:ListSubscriptionsByTopic","SNS:Publish"],"Resource":arn,"Condition":{"StringEquals":{"AWS:SourceOwner":ctx.account}}}]}).to_string());
            if fifo {
                topic["Attributes"]["ContentBasedDeduplication"] = json!("false");
                topic["Attributes"]["FifoThroughputScope"] = json!("Topic");
            }
            let attributes = map(input, "Attributes.entry.", "key", "value")?;
            if fifo && attributes.get("FifoTopic").map(String::as_str) != Some("true") {
                return Err(invalid("FIFO topic names require FifoTopic=true"));
            }
            for (key, value) in attributes {
                topic_attribute(&mut topic, &key, &value)?;
            }
            topic["Tags"] = json!(tags(input)?);
            if let Some(policy) = input.get("DataProtectionPolicy") {
                data_protection::set(&mut topic, policy)?;
            }
            let existing: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM sns_topics WHERE arn=?1)",
                [&arn],
                |row| row.get(0),
            )?;
            if !existing {
                tx.execute("INSERT INTO sns_topics(arn,account,region,name,document) VALUES(?1,?2,?3,?4,?5)",params![arn,ctx.account,ctx.region,name,topic.to_string()])?;
            }
            json!({"TopicArn":arn})
        }
        "ListTopics" => {
            let mut statement = tx.prepare(
                "SELECT arn FROM sns_topics WHERE account=?1 AND region=?2 ORDER BY arn",
            )?;
            let values = statement
                .query_map(params![ctx.account, ctx.region], |row| {
                    Ok(json!({"TopicArn":row.get::<_,String>(0)?}))
                })?
                .collect::<Result<Vec<_>, _>>()?;
            page(ctx, action, input, "Topics", values)?
        }
        "ListSubscriptions" | "ListSubscriptionsByTopic" => {
            let topic = if action == "ListSubscriptionsByTopic" {
                let arn = required(input, "TopicArn")?;
                load_topic(tx, ctx, arn)?;
                Some(arn)
            } else {
                None
            };
            let mut statement=tx.prepare("SELECT s.document FROM sns_subscriptions s JOIN sns_topics t ON s.topic=t.arn WHERE t.region=?2 AND ((?3 IS NULL AND json_extract(s.document,'$.Owner')=?1) OR t.arn=?3) ORDER BY s.arn")?;
            let rows = statement
                .query_map(params![ctx.account, ctx.region, topic], |row| {
                    row.get::<_, String>(0)
                })?
                .collect::<Result<Vec<_>, _>>()?;
            let values = rows
                .into_iter()
                .map(|row| {
                    let mut value: Value = serde_json::from_str(&row)?;
                    if value["Attributes"]["PendingConfirmation"] == "true" {
                        value["SubscriptionArn"] = json!("PendingConfirmation");
                    }
                    value
                        .as_object_mut()
                        .expect("subscription")
                        .remove("Attributes");
                    Ok(value)
                })
                .collect::<Result<Vec<_>, Error>>()?;
            page(ctx, action, input, "Subscriptions", values)?
        }
        "GetSubscriptionAttributes" | "SetSubscriptionAttributes" | "Unsubscribe" => {
            let arn = required(input, "SubscriptionArn")?;
            let link_ctx;
            let ctx = if action == "Unsubscribe" {
                link_ctx = confirmation::context(ctx, arn)?;
                &link_ctx
            } else {
                ctx
            };
            let loaded = load_subscription(tx, ctx, arn);
            if action == "Unsubscribe" {
                match loaded {
                    Ok(subscription) => {
                        if http::is_http(&subscription) || subscription["Protocol"] == "sqs" {
                            confirmation::unsubscribe(tx, ctx, &subscription)?;
                        } else {
                            tx.execute("DELETE FROM sns_subscriptions WHERE arn=?1", [arn])?;
                        }
                    }
                    Err(error) if error.code == "NotFound" => {}
                    Err(error) => return Err(error),
                };
                json!({})
            } else {
                let mut subscription = loaded?;
                if action == "GetSubscriptionAttributes" {
                    let mut attributes = subscription["Attributes"].clone();
                    for key in [
                        "SubscriptionArn",
                        "Owner",
                        "TopicArn",
                        "Endpoint",
                        "Protocol",
                    ] {
                        attributes[key] = subscription[key].clone();
                    }
                    if http::is_http(&subscription) {
                        let topic = load_topic(tx, ctx, required(&subscription, "TopicArn")?)?;
                        attributes["EffectiveDeliveryPolicy"] =
                            json!(http::effective(&topic, &subscription)?.to_string());
                    }
                    json!({"Attributes":attributes})
                } else {
                    subscription_attribute(
                        &mut subscription,
                        required(input, "AttributeName")?,
                        input["AttributeValue"].as_str().unwrap_or_default(),
                    )?;
                    if http::is_http(&subscription) {
                        let topic = load_topic(tx, ctx, required(&subscription, "TopicArn")?)?;
                        http::effective(&topic, &subscription)?;
                    }
                    save_subscription(tx, &subscription)?;
                    json!({})
                }
            }
        }
        "ConfirmSubscription" => confirmation::confirm(tx, ctx, input)?,
        "Publish" => publish(tx, ctx, input, 0)?,
        "PublishBatch" => publish_batch(tx, ctx, input, 0)?,
        _ => {
            let arn = required(
                input,
                if matches!(
                    action,
                    "TagResource" | "UntagResource" | "ListTagsForResource"
                        | "GetDataProtectionPolicy" | "PutDataProtectionPolicy"
                ) {
                    "ResourceArn"
                } else {
                    "TopicArn"
                },
            )?;
            if action == "DeleteTopic" {
                match load_topic(tx, ctx, arn) {
                    Ok(_) => {
                        tx.execute("DELETE FROM sns_topics WHERE arn=?1", [arn])?;
                    }
                    Err(error) if error.code == "NotFound" => {}
                    Err(error) => return Err(error),
                };
                json!({})
            } else {
                let mut topic = load_topic(tx, ctx, arn)?;
                match action {
                    "GetDataProtectionPolicy" => {
                        data_protection::standard(&topic)?;
                        match topic.get("DataProtectionPolicy") {
                            Some(policy) => json!({"DataProtectionPolicy":policy}),
                            None => json!({}),
                        }
                    }
                    "PutDataProtectionPolicy" => {
                        data_protection::set(&mut topic, &input["DataProtectionPolicy"])?;
                        save_topic(tx, &topic)?;
                        json!({})
                    }
                    "GetTopicAttributes" => {
                        let count: i64 = tx.query_row(
                            "SELECT COUNT(*) FROM sns_subscriptions WHERE topic=?1 AND COALESCE(json_extract(document,'$.Attributes.PendingConfirmation'),'false')!='true'",
                            [arn],
                            |row| row.get(0),
                        )?;
                        let mut attributes = topic["Attributes"].clone();
                        attributes["TopicArn"] = json!(arn);
                        attributes["Owner"] = topic["Owner"].clone();
                        attributes["SubscriptionsConfirmed"] = json!(count.to_string());
                        let pending: i64 = tx.query_row("SELECT COUNT(*) FROM sns_subscriptions WHERE topic=?1 AND json_extract(document,'$.Attributes.PendingConfirmation')='true'", [arn], |row|row.get(0))?;
                        attributes["SubscriptionsPending"] = json!(pending.to_string());
                        attributes["SubscriptionsDeleted"] = json!("0");
                        json!({"Attributes":attributes})
                    }
                    "SetTopicAttributes" => {
                        topic_attribute(
                            &mut topic,
                            required(input, "AttributeName")?,
                            input["AttributeValue"].as_str().unwrap_or_default(),
                        )?;
                        if input["AttributeName"] == "DeliveryPolicy" {
                            let mut statement=tx.prepare("SELECT document FROM sns_subscriptions WHERE topic=?1 AND json_extract(document,'$.Protocol') IN ('http','https')")?;
                            for row in statement.query_map([arn], |row| row.get::<_, String>(0))? {
                                http::effective(&topic, &serde_json::from_str::<Value>(&row?)?)?;
                            }
                        }
                        save_topic(tx, &topic)?;
                        json!({})
                    }
                    "Subscribe" => {
                        let protocol = required(input, "Protocol")?;
                        let endpoint = required(input, "Endpoint")?;
                        match protocol {
                            "application" => {
                                platform::endpoint(tx, ctx, endpoint)?;
                                if topic["Attributes"]["FifoTopic"] == "true" {
                                    return Err(invalid("Mobile application subscriptions require a standard topic"));
                                }
                            }
                            "sqs" => {
                                validate_queue_arn(endpoint, ctx.partition())?;
                                if endpoint.ends_with(".fifo")
                                    && topic["Attributes"]["FifoTopic"] != "true"
                                {
                                    return Err(invalid("FIFO queues require a FIFO topic"));
                                }
                            }
                            "firehose" => {
                                validate_firehose_arn(endpoint, ctx)?;
                                if topic["Attributes"]["FifoTopic"] == "true" {
                                    return Err(invalid(
                                        "Firehose subscriptions require a standard topic",
                                    ));
                                }
                            }
                            "lambda" => {
                                validate_lambda_arn(endpoint, ctx)?;
                                if topic["Attributes"]["FifoTopic"] == "true" {
                                    return Err(invalid(
                                        "Lambda subscriptions require a standard topic",
                                    ));
                                }
                            }
                            "http" | "https" => {
                                http::validate(protocol, endpoint)?;
                                if topic["Attributes"]["FifoTopic"] == "true" {
                                    return Err(Error::unsupported("FIFO HTTP subscriptions"));
                                }
                            }
                            _ => return Err(Error::unsupported("SNS subscription protocol")),
                        }
                        let existing:Option<String>=tx.query_row("SELECT document FROM sns_subscriptions WHERE topic=?1 AND json_extract(document,'$.Protocol')=?2 AND json_extract(document,'$.Endpoint')=?3",params![arn,protocol,endpoint],|row|row.get(0)).optional()?;
                        let new = existing.is_none();
                        let mut subscription = if let Some(value) = existing {
                            serde_json::from_str(&value)?
                        } else {
                            json!({"SubscriptionArn":format!("{arn}:{}",uuid::Uuid::new_v4()),"TopicArn":arn,"Protocol":protocol,"Endpoint":endpoint,"Owner":ctx.account,"Attributes":{"PendingConfirmation":"false","ConfirmationWasAuthenticated":"true","RawMessageDelivery":"false","FilterPolicyScope":"MessageAttributes"}})
                        };
                        let attributes = map(input, "Attributes.entry.", "key", "value")?;
                        if let Some(scope) = attributes.get("FilterPolicyScope") {
                            subscription_attribute(&mut subscription, "FilterPolicyScope", scope)?;
                        }
                        for (key, value) in attributes {
                            subscription_attribute(&mut subscription, &key, &value)?;
                        }
                        if protocol == "firehose" {
                            required(&subscription["Attributes"], "SubscriptionRoleArn")?;
                            if new && tx.query_row("SELECT count(*) FROM sns_subscriptions WHERE topic=?1 AND json_extract(document,'$.Protocol')='firehose'",[arn],|r| r.get::<_,i64>(0))? >= 5 {
                                let mut error=Error::new("SubscriptionLimitExceeded", "At most five Firehose subscriptions are allowed per topic");
                                error.status=axum::http::StatusCode::FORBIDDEN;
                                return Err(error);
                            }
                        }
                        save_subscription(tx, &subscription)?;
                        if http::is_http(&subscription) {
                            http::effective(&topic, &subscription)?;
                        }
                        if http::is_http(&subscription) || (protocol == "sqs" && endpoint.split(':').nth(4) != Some(ctx.account.as_str())) {
                            confirmation::subscribe(tx, ctx, &topic, &mut subscription, new)?;
                        }
                        match input["ReturnSubscriptionArn"].as_str() {
                            None | Some("true" | "false") => {}
                            _ => {
                                return Err(invalid("ReturnSubscriptionArn must be true or false"));
                            }
                        }
                        json!({"SubscriptionArn": if subscription["Attributes"]["PendingConfirmation"] == "true" && input["ReturnSubscriptionArn"] != "true" && input["ReturnSubscriptionArn"] != true { json!("pending confirmation") } else { subscription["SubscriptionArn"].clone() }})
                    }
                    "TagResource" | "UntagResource" | "ListTagsForResource" => {
                        let mut current: BTreeMap<String, String> =
                            serde_json::from_value(topic["Tags"].clone())?;
                        if action == "TagResource" {
                            current.extend(tags(input)?);
                        }
                        if action == "UntagResource" {
                            for key in list(input, "TagKeys.member.")? {
                                current.remove(&key);
                            }
                        }
                        if current.len() > 50 {
                            return Err(Error::new(
                                "TagLimitExceeded",
                                "A topic can have at most fifty tags",
                            ));
                        }
                        topic["Tags"] = json!(current);
                        save_topic(tx, &topic)?;
                        if action == "ListTagsForResource" {
                            json!({"Tags":current.into_iter().map(|(key,value)|json!({"Key":key,"Value":value})).collect::<Vec<_>>()})
                        } else {
                            json!({})
                        }
                    }
                    "AddPermission" | "RemovePermission" => {
                        let label = required(input, "Label")?;
                        let mut policy: Value =
                            parse_json(topic["Attributes"]["Policy"].as_str().expect("policy"))?;
                        let statements = policy["Statement"]
                            .as_array_mut()
                            .ok_or_else(|| invalid("Policy Statement must be an array"))?;
                        if action == "RemovePermission" {
                            statements.retain(|statement| statement["Sid"] != label);
                        } else {
                            if statements.iter().any(|statement| statement["Sid"] == label) {
                                return Err(invalid("Permission label already exists"));
                            }
                            let accounts = list(input, "AWSAccountId.member.")?;
                            let actions = list(input, "ActionName.member.")?;
                            if accounts.is_empty()
                                || actions.is_empty()
                                || accounts.iter().any(|id| {
                                    id.len() != 12 || !id.bytes().all(|c| c.is_ascii_digit())
                                })
                            {
                                return Err(invalid("Invalid permission principals or actions"));
                            }
                            statements.push(json!({"Sid":label,"Effect":"Allow","Principal":{"AWS":accounts.iter().map(|id|format!("arn:{}:iam::{id}:root",ctx.partition())).collect::<Vec<_>>()},"Action":actions.iter().map(|action|format!("SNS:{action}")).collect::<Vec<_>>(),"Resource":arn}));
                        }
                        policy::validate(&policy.to_string(), arn)?;
                        topic["Attributes"]["Policy"] = json!(policy.to_string());
                        save_topic(tx, &topic)?;
                        json!({})
                    }
                    _ => return Err(Error::unsupported(action)),
                }
            }
        }
    };
    Ok(result)
}

fn publish_batch(tx: &Connection, ctx: &Context, input: &Value, depth: u32) -> Result<Value, Error> {
    let arn = required(input, "TopicArn")?;
    load_topic(tx, ctx, arn)?;
    // The Query protocol serializes an empty list as an empty scalar.
    let entries = if input["PublishBatchRequestEntries"] == "" {
        BTreeMap::new()
    } else {
        members(input, "PublishBatchRequestEntries.member.")?
    };
    if entries.is_empty() {
        return Err(Error::new("EmptyBatchRequest", "A batch requires at least one entry"));
    }
    if entries.len() > 10 {
        return Err(Error::new(
            "TooManyEntriesInBatchRequest",
            "A batch requires one to ten entries",
        ));
    }
    let mut ids = BTreeSet::new();
    let mut size = 0usize;
    for entry in entries.values() {
        let id = entry["Id"].as_str().unwrap_or_default();
        if id.is_empty() || id.len() > 80
            || !id
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || b"_-".contains(&c))
        {
            return Err(Error::new("InvalidBatchEntryId", "Invalid batch entry ID"));
        }
        if !ids.insert(id) {
            return Err(Error::new(
                "BatchEntryIdsNotDistinct",
                "Batch IDs must be distinct",
            ));
        }
        size += entry["Message"].as_str().map(str::len).unwrap_or(0);
        if let Ok(attributes) = message_attributes(entry) {
            size += attribute_size(&attributes);
        }
    }
    if size > 262144 {
        return Err(Error::new(
            "BatchRequestTooLong",
            "Batch messages exceed 256 KiB",
        ));
    }
    let mut successful = Vec::new();
    let mut failed = Vec::new();
    for mut entry in entries.into_values() {
        entry["TopicArn"] = json!(arn);
        tx.execute_batch("SAVEPOINT sns_batch")?;
        match publish(tx, ctx, &entry, depth) {
            Ok(mut value) => {
                tx.execute_batch("RELEASE sns_batch")?;
                value["Id"] = entry["Id"].clone();
                successful.push(value);
            }
            Err(error) => {
                tx.execute_batch("ROLLBACK TO sns_batch; RELEASE sns_batch")?;
                failed.push(json!({"Id":entry["Id"],"Code":error.code,"Message":error.message,"SenderFault":error.status.is_client_error()}));
            }
        }
    }
    Ok(json!({"Successful":successful,"Failed":failed}))
}

pub(crate) fn publish(
    db: &Connection,
    ctx: &Context,
    input: &Value,
    chain_depth: u32,
) -> Result<Value, Error> {
    if let Some(target) = input.get("TargetArn") {
        let target = target.as_str().ok_or_else(||invalid("Invalid TargetArn"))?;
        if target.contains(":endpoint/") { return platform::publish(db, ctx, input); }
        if input.get("TopicArn").is_some() || input.get("PhoneNumber").is_some() { return Err(invalid("Specify exactly one publish destination")); }
        let mut request=input.clone();
        request.as_object_mut().unwrap().remove("TargetArn");
        request["TopicArn"]=json!(target);
        return publish(db,ctx,&request,chain_depth);
    }
    if input.get("PhoneNumber").is_some() {
        return Err(Error::unsupported("SNS direct SMS"));
    }
    let arn = required(input, "TopicArn")?;
    let mut topic = load_topic(db, ctx, arn)?;
    let message = required(input, "Message")?;
    let structured = match input["MessageStructure"].as_str() {
        None => None,
        Some("json") => {
            let value = parse_json(message)?;
            let object = value
                .as_object()
                .ok_or_else(|| invalid("Structured message must be an object"))?;
            if object.values().any(|value| !value.is_string()) {
                return Err(invalid("Structured messages must contain string values"));
            }
            if !value["default"].is_string() { return Err(invalid("Structured message requires a default string")); }
            Some(value)
        }
        _ => return Err(invalid("Invalid MessageStructure")),
    };
    let subject = input["Subject"].as_str();
    if subject
        .is_some_and(|value| value.chars().count() > 100 || value.chars().any(char::is_control))
    {
        return Err(invalid("Invalid Subject"));
    }
    let attributes = message_attributes(input)?;
    if message.len() + attribute_size(&attributes) > 262144 {
        return Err(invalid("Message and attributes exceed 256 KiB"));
    }
    let fifo = topic["Attributes"]["FifoTopic"] == "true";
    let group = input["MessageGroupId"].as_str();
    let mut dedup = input["MessageDeduplicationId"].as_str().map(str::to_owned);
    if group.is_some_and(|value| {
        value.is_empty() || value.len() > 128 || !value.bytes().all(|c| c.is_ascii_graphic())
    }) {
        return Err(invalid("Invalid MessageGroupId"));
    }
    let token = if fifo {
        if group.is_none() {
            return Err(invalid("FIFO topics require MessageGroupId"));
        }
        if dedup.is_none() && topic["Attributes"]["ContentBasedDeduplication"] == "true" {
            dedup = Some(format!("{:x}", Sha256::digest(message.as_bytes())));
        }
        let id = dedup
            .as_deref()
            .ok_or_else(|| invalid("FIFO topics require MessageDeduplicationId"))?;
        if id.is_empty() || id.len() > 128 || !id.bytes().all(|c| c.is_ascii_graphic()) {
            return Err(invalid("Invalid MessageDeduplicationId"));
        }
        Some(
            if topic["Attributes"]["FifoThroughputScope"] == "MessageGroup" {
                format!(
                    "group:{}:{}{id}",
                    group.expect("group").len(),
                    group.expect("group")
                )
            } else {
                format!("topic:{id}")
            },
        )
    } else {
        if dedup.is_some() {
            return Err(invalid("MessageDeduplicationId requires a FIFO topic"));
        }
        None
    };
    db.execute(
        "DELETE FROM sns_deduplication WHERE topic=?1 AND expires<=?2",
        params![arn, now()],
    )?;
    if let Some(token) = &token
        && let Some(value) = db
            .query_row(
                "SELECT document FROM sns_deduplication WHERE topic=?1 AND token=?2",
                params![arn, token],
                |row| row.get::<_, String>(0),
            )
            .optional()?
    {
        return serde_json::from_str(&value).map_err(Into::into);
    }
    let id = uuid::Uuid::new_v4().to_string();
    let mut result = json!({"MessageId":id});
    if fifo {
        let sequence = topic["Sequence"].as_u64().unwrap_or(0) + 1;
        topic["Sequence"] = json!(sequence);
        result["SequenceNumber"] = json!(format!("{sequence:020}"));
        save_topic(db, &topic)?;
    }
    let mut statement =
        db.prepare("SELECT document FROM sns_subscriptions WHERE topic=?1 ORDER BY arn")?;
    let rows = statement
        .query_map([arn], |row| row.get::<_, String>(0))?
        .collect::<Result<Vec<_>, _>>()?;
    for row in rows {
        let subscription: Value = serde_json::from_str(&row)?;
        if subscription["Attributes"]["PendingConfirmation"] == "true" {
            continue;
        }
        let protocol = required(&subscription, "Protocol")?;
        let mobile;
        let selected = if protocol == "application" {
            let platform = required(&subscription,"Endpoint")?.split('/').nth(1).ok_or_else(||invalid("Invalid mobile endpoint"))?;
            mobile = platform::select(platform,message,structured.as_ref())?;
            mobile.as_str()
        } else { structured.as_ref().map_or(message, |value| {
            value[protocol]
                .as_str()
                .unwrap_or_else(|| value["default"].as_str().expect("validated default"))
        }) };
        if let Some(policy) = subscription["Attributes"]["FilterPolicy"].as_str() {
            let policy = parse_json(policy)?;
            let values = if subscription["Attributes"]["FilterPolicyScope"] == "MessageBody" {
                serde_json::from_str::<Value>(selected).unwrap_or(Value::Null)
            } else {
                attribute_values(&attributes)?
            };
            if !filter::matches(&policy, &values) {
                continue;
            }
        }
        let raw = subscription["Attributes"]["RawMessageDelivery"] == "true";
        // Raw SQS deliveries have a ten-attribute ceiling. Other subscribers still receive the message.
        if raw && protocol == "sqs" && attributes.as_object().is_some_and(|attrs| attrs.len() > 10) {
            continue;
        }
        let mut delivery = if raw {
            json!({"MessageBody":selected,"MessageAttributes":attributes})
        } else {
            let mut envelope = json!({"Type":"Notification","MessageId":id,"TopicArn":arn,"Message":selected,"Timestamp":chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis,true)});
            if let Some(subject) = subject {
                envelope["Subject"] = json!(subject);
            }
            if http::is_http(&subscription) {
                envelope["UnsubscribeURL"] = json!(confirmation::link(
                    &ctx.endpoint,
                    "Unsubscribe",
                    &[(
                        "SubscriptionArn",
                        required(&subscription, "SubscriptionArn")?
                    )]
                ));
            }
            if protocol == "lambda" || !attributes.as_object().expect("attributes").is_empty() {
                let mut values = serde_json::Map::new();
                for (name, value) in attributes.as_object().expect("attributes") {
                    let kind = if protocol == "lambda"
                        && matches!(value["DataType"].as_str(), Some("Number" | "String.Array"))
                    {
                        json!("String")
                    } else {
                        value["DataType"].clone()
                    };
                    values.insert(name.clone(),json!({"Type":kind,"Value":value.get("StringValue").or_else(||value.get("BinaryValue"))}));
                }
                envelope["MessageAttributes"] = json!(values);
            }
            json!({"MessageBody":envelope.to_string(),"SignatureVersion":topic["Attributes"].get("SignatureVersion").cloned().unwrap_or(json!("1"))})
        };
        if protocol == "application" { delivery.as_object_mut().unwrap().remove("SignatureVersion"); }
        if let Some(group) = group {
            delivery["MessageGroupId"] = json!(group);
        }
        if subscription["Endpoint"]
            .as_str()
            .expect("endpoint")
            .ends_with(".fifo")
        {
            delivery["MessageDeduplicationId"] = json!(dedup);
        }
        if http::is_http(&subscription) {
            delivery["HttpType"] = json!("Notification");
            delivery["HttpMessageId"] = json!(id);
            delivery["Raw"] = json!(raw);
            http::enqueue(db, &subscription, &delivery)?;
        } else {
            db.execute("INSERT INTO sns_deliveries(subscription,endpoint,group_id,document,available,chain_depth) VALUES(?1,?2,?3,?4,?5,?6)",params![required(&subscription,"SubscriptionArn")?,required(&subscription,"Endpoint")?,group,delivery.to_string(),now(),chain_depth])?;
        }
    }
    if let Some(token) = token {
        db.execute(
            "INSERT INTO sns_deduplication(topic,token,document,expires) VALUES(?1,?2,?3,?4)",
            params![arn, token, result.to_string(), now() + 300000],
        )?;
    }
    Ok(result)
}

/// Transfer pending messages into the destination queue atomically with their acknowledgements.
pub fn deliver(store: &Store, endpoint_url: &str) -> Result<usize, Error> {
    signing::initialize(store)?;
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let mut statement=tx.prepare("SELECT d.id,d.endpoint,d.document,d.attempts,s.document,d.chain_depth FROM sns_deliveries d JOIN sns_subscriptions s ON d.subscription=s.arn WHERE d.available<=?1 AND (d.group_id IS NULL OR NOT EXISTS(SELECT 1 FROM sns_deliveries older WHERE older.subscription=d.subscription AND older.group_id=d.group_id AND older.id<d.id)) ORDER BY d.id LIMIT 100")?;
    let rows = statement
        .query_map([now()], |row| {
            Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, u32>(3)?,
                row.get::<_, String>(4)?,
                row.get::<_, u32>(5)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    drop(statement);
    let mut count = 0;
    for (id, endpoint, document, attempts, subscription, chain_depth) in rows {
        let mut input: Value = serde_json::from_str(&document)?;
        let subscription: Value = serde_json::from_str(&subscription)?;
        sign_delivery(&tx, endpoint_url, &mut input, &subscription)?;
        tx.execute_batch("SAVEPOINT sns_delivery")?;
        let result = send(&tx, &endpoint, &input, &subscription, chain_depth);
        match result {
            Ok(_) => {
                tx.execute_batch("RELEASE sns_delivery")?;
                tx.execute("DELETE FROM sns_deliveries WHERE id=?1", [id])?;
                count += 1;
            }
            Err(error) => {
                tx.execute_batch("ROLLBACK TO sns_delivery; RELEASE sns_delivery")?;
                if error.code == "ServiceDisabled" {
                    tx.execute(
                        "UPDATE sns_deliveries SET available=?2,last_error=?3 WHERE id=?1",
                        params![id, now() + 1000, error.to_string()],
                    )?;
                    continue;
                }
                #[cfg(feature = "sqs")]
                if attempts >= 4
                    && let Some(policy) = subscription["Attributes"]["RedrivePolicy"].as_str()
                {
                    let policy = parse_json(policy)?;
                    if let Some(target) = policy["deadLetterTargetArn"].as_str() {
                        dead_letter(&mut input, target, id, &subscription)?;
                        tx.execute_batch("SAVEPOINT sns_deadletter")?;
                        if crate::sqs::send_to_arn(&tx, target, &input).is_ok() {
                            tx.execute_batch("RELEASE sns_deadletter")?;
                            tx.execute("DELETE FROM sns_deliveries WHERE id=?1", [id])?;
                            count += 1;
                            continue;
                        }
                        tx.execute_batch("ROLLBACK TO sns_deadletter; RELEASE sns_deadletter")?;
                    }
                }
                let delay = (1_i64 << attempts.min(6)).min(60) * 1000;
                tx.execute(
                    "UPDATE sns_deliveries SET attempts=?2,available=?3,last_error=?4 WHERE id=?1",
                    params![
                        id,
                        attempts.saturating_add(1),
                        now() + delay,
                        error.to_string()
                    ],
                )?;
            }
        }
    }
    tx.commit()?;
    Ok(count)
}
fn send(
    _db: &Connection,
    _endpoint: &str,
    _input: &Value,
    subscription: &Value,
    _chain_depth: u32,
) -> Result<(), Error> {
    match required(subscription, "Protocol")? {
        "application" => platform::send(_db,_endpoint,_input,subscription),
        #[cfg(feature = "sqs")]
        "sqs" => {
            crate::sqs::send_to_arn(_db, _endpoint, _input)?;
            Ok(())
        }
        #[cfg(feature = "firehose")]
        "firehose" => {
            let topic = required(subscription, "TopicArn")?;
            let parts: Vec<_> = topic.split(':').collect();
            let ctx = Context {
                account: parts[4].into(),
                region: parts[3].into(),
                endpoint: String::new(),
                identity: None,
                access_key: String::new(),
            };
            crate::firehose::put_to_arn(
                _db,
                &ctx,
                _endpoint,
                _input["MessageBody"]
                    .as_str()
                    .ok_or_else(|| invalid("Invalid Firehose message body"))?
                    .as_bytes(),
            )
        }
        #[cfg(feature = "lambda")]
        "lambda" => {
            let parts: Vec<_> = _endpoint.split(':').collect();
            let ctx = Context {
                account: parts[4].into(),
                region: parts[3].into(),
                endpoint: String::new(),
                identity: None,
                access_key: String::new(),
            };
            let event = lambda_event(_input, subscription)?;
            crate::lambda::enqueue_event(_db, &ctx, _endpoint, event.as_bytes(), _chain_depth)
        }
        _ => Err(Error::new(
            "ServiceDisabled",
            "The SNS destination service is not enabled in this build",
        )),
    }
}

#[cfg(any(feature = "lambda", feature = "discovery"))]
fn lambda_event(input: &Value, subscription: &Value) -> Result<String, Error> {
    let mut envelope: Value = serde_json::from_str(required(input, "MessageBody")?)?;
    if envelope.get("Subject").is_none() {
        envelope["Subject"] = Value::Null;
    }
    Ok(json!({"Records":[{"EventSource":"aws:sns","EventVersion":"1.0","EventSubscriptionArn":subscription["SubscriptionArn"],"Sns":envelope}]}).to_string())
}

pub(crate) fn load_topic(db: &Connection, ctx: &Context, arn: &str) -> Result<Value, Error> {
    let account = authorization::account(ctx, arn)?;
    let value: Option<String> = db
        .query_row(
            "SELECT document FROM sns_topics WHERE arn=?1 AND account=?2 AND region=?3",
            params![arn, account, ctx.region],
            |row| row.get(0),
        )
        .optional()?;
    serde_json::from_str(&value.ok_or_else(not_found)?).map_err(Into::into)
}
fn load_subscription(db: &Connection, ctx: &Context, arn: &str) -> Result<Value, Error> {
    let account = authorization::account(ctx, arn)?;
    let value:Option<String>=db.query_row("SELECT s.document FROM sns_subscriptions s JOIN sns_topics t ON s.topic=t.arn WHERE s.arn=?1 AND t.account=?2 AND t.region=?3",params![arn,account,ctx.region],|row|row.get(0)).optional()?;
    serde_json::from_str(&value.ok_or_else(not_found)?).map_err(Into::into)
}
fn save_topic(db: &Connection, topic: &Value) -> Result<(), Error> {
    db.execute(
        "UPDATE sns_topics SET document=?2 WHERE arn=?1",
        params![required(topic, "TopicArn")?, topic.to_string()],
    )?;
    Ok(())
}
fn save_subscription(db: &Connection, value: &Value) -> Result<(), Error> {
    db.execute("INSERT INTO sns_subscriptions(arn,topic,document) VALUES(?1,?2,?3) ON CONFLICT(arn) DO UPDATE SET document=excluded.document",params![required(value,"SubscriptionArn")?,required(value,"TopicArn")?,value.to_string()])?;
    Ok(())
}
fn topic_attribute(topic: &mut Value, key: &str, value: &str) -> Result<(), Error> {
    match key {
        "DisplayName" => {
            if value.chars().count() > 100 {
                return Err(invalid("DisplayName exceeds 100 characters"));
            }
        }
        "Policy" => {
            policy::validate(value, required(topic, "TopicArn")?)?;
        }
        "FifoTopic" => {
            if topic["Attributes"]["FifoTopic"] != value {
                return Err(invalid(
                    "FifoTopic is immutable and must match the topic name",
                ));
            }
        }
        "ContentBasedDeduplication" => {
            if topic["Attributes"]["FifoTopic"] != "true" || !matches!(value, "true" | "false") {
                return Err(invalid(
                    "ContentBasedDeduplication requires a FIFO topic and boolean value",
                ));
            }
        }
        "FifoThroughputScope" => {
            if topic["Attributes"]["FifoTopic"] != "true"
                || !matches!(value, "Topic" | "MessageGroup")
            {
                return Err(invalid("Invalid FifoThroughputScope"));
            }
        }
        "ApplicationSuccessFeedbackSampleRate"
        | "FirehoseSuccessFeedbackSampleRate"
        | "HTTPSuccessFeedbackSampleRate"
        | "LambdaSuccessFeedbackSampleRate"
        | "SQSSuccessFeedbackSampleRate" => {
            if !value.parse::<u32>().is_ok_and(|rate| rate <= 100) {
                return Err(invalid("Invalid feedback sample rate"));
            }
            if value != "0" {
                return Err(Error::unsupported("SNS delivery feedback logging"));
            }
        }
        "ApplicationSuccessFeedbackRoleArn"
        | "ApplicationFailureFeedbackRoleArn"
        | "FirehoseSuccessFeedbackRoleArn"
        | "FirehoseFailureFeedbackRoleArn"
        | "HTTPSuccessFeedbackRoleArn"
        | "HTTPFailureFeedbackRoleArn"
        | "LambdaSuccessFeedbackRoleArn"
        | "LambdaFailureFeedbackRoleArn"
        | "SQSSuccessFeedbackRoleArn"
        | "SQSFailureFeedbackRoleArn"
            if value.is_empty() =>
        {
            topic["Attributes"]
                .as_object_mut()
                .expect("attributes")
                .remove(key);
            return Ok(());
        }
        "TracingConfig" if value == "PassThrough" => {}
        "DeliveryPolicy" if !value.is_empty() => http::topic_policy(value)?,
        "SignatureVersion" => {
            if !matches!(value, "1" | "2") {
                return Err(invalid("SignatureVersion must be 1 or 2"));
            }
        }
        "KmsMasterKeyId" | "DeliveryPolicy" if value.is_empty() => {
            topic["Attributes"]
                .as_object_mut()
                .expect("attributes")
                .remove(key);
            return Ok(());
        }
        _ => return Err(Error::unsupported(&format!("SNS topic attribute {key}"))),
    }
    topic["Attributes"][key] = json!(value);
    Ok(())
}
fn subscription_attribute(subscription: &mut Value, key: &str, value: &str) -> Result<(), Error> {
    match key {
        "SubscriptionRoleArn" if subscription["Protocol"] == "firehose" => {
            let topic = required(subscription, "TopicArn")?;
            let parts: Vec<_> = topic.split(':').collect();
            let prefix = format!("arn:{}:iam::{}:role/", parts[1], parts[4]);
            if value
                .strip_prefix(&prefix)
                .is_none_or(|v| v.is_empty() || v.ends_with('/'))
                || value.len() > 1600
                || value.chars().any(char::is_whitespace)
            {
                return Err(invalid(
                    "SubscriptionRoleArn must identify a role in this account",
                ));
            }
        }
        "DeliveryPolicy" if http::is_http(subscription) && value.is_empty() => {
            subscription["Attributes"]
                .as_object_mut()
                .expect("attributes")
                .remove(key);
            return Ok(());
        }
        "DeliveryPolicy" if http::is_http(subscription) => http::subscription_policy(value)?,
        "RawMessageDelivery" => {
            if matches!(subscription["Protocol"].as_str(),Some("lambda"|"application")) && value == "true" {
                return Err(invalid(
                    "Lambda and mobile application subscriptions do not support raw message delivery",
                ));
            }
            if !matches!(value, "true" | "false") {
                return Err(invalid("RawMessageDelivery must be true or false"));
            }
        }
        "FilterPolicyScope" => {
            if !matches!(value, "MessageAttributes" | "MessageBody") {
                return Err(invalid("Invalid FilterPolicyScope"));
            }
            if let Some(policy) = subscription["Attributes"]["FilterPolicy"].as_str() {
                filter::validate(&parse_json(policy)?, value == "MessageBody")?;
            }
        }
        "FilterPolicy" => {
            filter::validate(
                &parse_json(value)?,
                subscription["Attributes"]["FilterPolicyScope"] == "MessageBody",
            )?;
        }
        "RedrivePolicy" => {
            let policy = if value.is_empty() {
                json!({})
            } else {
                parse_json(value)?
            };
            if let Some(target) = policy.get("deadLetterTargetArn") {
                let partition = required(subscription, "TopicArn")?
                    .split(':')
                    .nth(1)
                    .expect("partition");
                validate_queue_arn(
                    target
                        .as_str()
                        .ok_or_else(|| invalid("Invalid dead letter target"))?,
                    partition,
                )?;
            } else if policy != json!({}) {
                return Err(invalid("Invalid RedrivePolicy"));
            }
            if policy == json!({}) {
                subscription["Attributes"]
                    .as_object_mut()
                    .expect("attributes")
                    .remove(key);
                return Ok(());
            }
        }
        _ => {
            return Err(Error::unsupported(&format!(
                "SNS subscription attribute {key}"
            )));
        }
    }
    subscription["Attributes"][key] = json!(value);
    Ok(())
}
fn validate_firehose_arn(arn: &str, ctx: &Context) -> Result<(), Error> {
    let prefix = format!(
        "arn:{}:firehose:{}:{}:deliverystream/",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    let name = arn
        .strip_prefix(&prefix)
        .ok_or_else(|| invalid("Firehose endpoint must belong to this account and region"))?;
    if name.is_empty()
        || name.len() > 64
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_.-".contains(&b))
    {
        return Err(invalid("Invalid Firehose delivery stream ARN"));
    }
    Ok(())
}
fn validate_lambda_arn(arn: &str, ctx: &Context) -> Result<(), Error> {
    let fields: Vec<_> = arn.split(':').collect();
    if !(fields.len() == 7 || fields.len() == 8)
        || fields[0] != "arn"
        || fields[1] != ctx.partition()
        || fields[2] != "lambda"
        || fields[3] != ctx.region
        || fields[4] != ctx.account
        || fields[5] != "function"
        || fields[6].is_empty()
        || fields[6].len() > 64
        || !fields[6]
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"_-".contains(&c))
        || (fields.len() == 8
            && (fields[7].is_empty()
                || fields[7].len() > 128
                || (fields[7] != "$LATEST"
                    && !fields[7]
                        .bytes()
                        .all(|c| c.is_ascii_alphanumeric() || b"_-".contains(&c)))))
    {
        return Err(invalid(
            "Lambda endpoints must be function ARNs in this account and region",
        ));
    }
    Ok(())
}
fn validate_queue_arn(arn: &str, partition: &str) -> Result<(), Error> {
    let fields: Vec<_> = arn.split(':').collect();
    if fields.len() != 6
        || fields[0] != "arn"
        || fields[1] != partition
        || fields[2] != "sqs"
        || fields[3].is_empty()
        || fields[4].len() != 12
        || !fields[4].bytes().all(|c| c.is_ascii_digit())
        || fields[5].is_empty()
    {
        return Err(invalid("Invalid SQS queue ARN"));
    }
    Ok(())
}
fn message_attributes(input: &Value) -> Result<Value, Error> {
    let mut values = match input.get("MessageAttributes") {
        Some(value) => value
            .as_object()
            .cloned()
            .ok_or_else(|| invalid("MessageAttributes must be an object"))?,
        None => serde_json::Map::new(),
    };
    for member in members(input, "MessageAttributes.entry.")?.into_values() {
        let name = required(&member, "Name")?;
        let mut value = json!({"DataType":member["Value.DataType"]});
        for field in ["StringValue", "BinaryValue"] {
            if let Some(content) = member.get(format!("Value.{field}")) {
                value[field] = content.clone();
            }
        }
        if values.insert(name.into(), value).is_some() {
            return Err(invalid("Duplicate message attribute name"));
        }
    }
    let mut attributes = serde_json::Map::new();
    for (name, value) in values {
        let kind = required(&value, "DataType")?;
        if name.is_empty()
            || name.len() > 256
            || name.starts_with('.')
            || name.ends_with('.')
            || name.contains("..")
            || name.to_ascii_lowercase().starts_with("aws.")
            || name.to_ascii_lowercase().starts_with("amazon.")
            || !name
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || b"_.-".contains(&c))
        {
            return Err(invalid("Invalid message attribute name"));
        }
        let mut attribute = json!({"DataType":kind});
        match kind {
            "String" => {
                attribute["StringValue"] = json!(required(&value, "StringValue")?);
            }
            "String.Array" => {
                let value = required(&value, "StringValue")?;
                if !parse_json(value)?.is_array() {
                    return Err(invalid("String.Array requires a JSON array"));
                }
                attribute["StringValue"] = json!(value);
            }
            "Number" => {
                let value = required(&value, "StringValue")?;
                if !value
                    .parse::<f64>()
                    .is_ok_and(|n| n.is_finite() && n.abs() <= 1e9)
                {
                    return Err(invalid("Invalid numeric message attribute"));
                }
                attribute["StringValue"] = json!(value);
            }
            "Binary" => {
                let value = required(&value, "BinaryValue")?;
                STANDARD
                    .decode(value)
                    .map_err(|_| invalid("Invalid binary message attribute"))?;
                attribute["BinaryValue"] = json!(value);
            }
            _ => return Err(invalid("Invalid message attribute data type")),
        }
        attributes.insert(name, attribute);
    }
    Ok(json!(attributes))
}
fn attribute_size(attributes: &Value) -> usize {
    attributes
        .as_object()
        .expect("attributes")
        .iter()
        .map(|(name, value)| {
            name.len()
                + value["DataType"].as_str().expect("data type").len()
                + if let Some(value) = value["BinaryValue"].as_str() {
                    STANDARD.decode(value).expect("validated binary").len()
                } else {
                    value["StringValue"].as_str().expect("string value").len()
                }
        })
        .sum()
}

fn attribute_values(attributes: &Value) -> Result<Value, Error> {
    let mut values = serde_json::Map::new();
    for (key, value) in attributes.as_object().expect("attributes") {
        let content = value["StringValue"].as_str().unwrap_or_default();
        match value["DataType"].as_str() {
            Some("String") => {
                values.insert(key.clone(), json!(content));
            }
            Some("Number") => {
                values.insert(
                    key.clone(),
                    json!(
                        content
                            .parse::<f64>()
                            .map_err(|_| invalid("Invalid number"))?
                    ),
                );
            }
            Some("String.Array") => {
                values.insert(key.clone(), parse_json(content)?);
            }
            _ => {}
        }
    }
    Ok(json!(values))
}
fn members(input: &Value, prefix: &str) -> Result<BTreeMap<usize, Value>, Error> {
    if let Some(field) = prefix.strip_suffix(".member.")
        && let Some(values) = input.get(field)
    {
        let values = values.as_array().filter(|items| items.iter().all(Value::is_object))
            .ok_or_else(|| invalid(format!("{field} must be an array of objects")))?;
        return Ok(values.iter().cloned().enumerate().collect());
    }
    let mut result = BTreeMap::new();
    for (key, value) in input
        .as_object()
        .ok_or_else(|| invalid("Invalid Query parameters"))?
    {
        if let Some(tail) = key.strip_prefix(prefix) {
            let (index, field) = tail
                .split_once('.')
                .ok_or_else(|| invalid("Invalid member"))?;
            let index = index
                .parse::<usize>()
                .map_err(|_| invalid("Invalid member index"))?;
            result.entry(index).or_insert_with(|| json!({}))[field] = value.clone();
        }
    }
    Ok(result)
}
fn map(
    input: &Value,
    prefix: &str,
    key: &str,
    value: &str,
) -> Result<BTreeMap<String, String>, Error> {
    if let Some(field) = prefix.strip_suffix(".entry.")
        && let Some(values) = input.get(field)
    {
        return serde_json::from_value(values.clone())
            .map_err(|_| invalid(format!("{field} must be a map of strings")));
    }
    members(input, prefix)?
        .into_values()
        .map(|member| {
            Ok((
                required(&member, key)?.into(),
                member[value].as_str().unwrap_or_default().into(),
            ))
        })
        .collect()
}
fn tags(input: &Value) -> Result<BTreeMap<String, String>, Error> {
    let tags = map(input, "Tags.member.", "Key", "Value")?;
    if tags.len() > 50
        || tags.iter().any(|(key, value)| {
            key.len() > 128 || value.len() > 256 || key.to_ascii_lowercase().starts_with("aws:")
        })
    {
        return Err(invalid("Invalid topic tags"));
    }
    Ok(tags)
}
fn list(input: &Value, prefix: &str) -> Result<Vec<String>, Error> {
    if let Some(field) = prefix.strip_suffix(".member.")
        && let Some(values) = input.get(field)
    {
        return serde_json::from_value(values.clone())
            .map_err(|_| invalid(format!("{field} must be an array of strings")));
    }
    input
        .as_object()
        .ok_or_else(|| invalid("Invalid Query parameters"))?
        .iter()
        .filter(|(key, _)| key.starts_with(prefix))
        .map(|(_, value)| {
            value
                .as_str()
                .map(str::to_owned)
                .ok_or_else(|| invalid("Invalid list value"))
        })
        .collect()
}
fn page(
    ctx: &Context,
    action: &str,
    input: &Value,
    key: &str,
    values: Vec<Value>,
) -> Result<Value, Error> {
    let binding = json!({"Account":ctx.account,"Region":ctx.region,"Action":action,"TopicArn":input["TopicArn"]});
    let offset = if let Some(token) = input["NextToken"].as_str() {
        let bytes = STANDARD
            .decode(token)
            .map_err(|_| invalid("Invalid NextToken"))?;
        let value: Value =
            serde_json::from_slice(&bytes).map_err(|_| invalid("Invalid NextToken"))?;
        if value["Binding"] != binding {
            return Err(invalid("Invalid NextToken"));
        }
        value["Offset"]
            .as_u64()
            .and_then(|v| usize::try_from(v).ok())
            .filter(|v| *v <= values.len())
            .ok_or_else(|| invalid("Invalid NextToken"))?
    } else {
        0
    };
    let end = (offset + 100).min(values.len());
    let mut result = json!({key:values[offset..end]});
    if end < values.len() {
        result["NextToken"] = json!(STANDARD.encode(serde_json::to_vec(
            &json!({"Binding":binding,"Offset":end})
        )?));
    }
    Ok(result)
}
fn now() -> i64 {
    chrono::Utc::now().timestamp_millis()
}
fn parse_json(value: &str) -> Result<Value, Error> {
    serde_json::from_str(value).map_err(|_| invalid("Invalid JSON"))
}
fn required<'a>(input: &'a Value, key: &str) -> Result<&'a str, Error> {
    input[key]
        .as_str()
        .filter(|v| !v.is_empty())
        .ok_or_else(|| invalid(format!("Missing {key}")))
}
fn invalid(message: impl Into<String>) -> Error {
    Error::new("InvalidParameter", message)
}
fn not_found() -> Error {
    Error {
        code: "NotFound".into(),
        message: "The requested SNS resource does not exist".into(),
        status: axum::http::StatusCode::NOT_FOUND,
        details: serde_json::Map::new(),
    }
}

fn sign_delivery(
    db: &Connection,
    endpoint_url: &str,
    input: &mut Value,
    subscription: &Value,
) -> Result<(), Error> {
    if let Some(version) = input
        .as_object_mut()
        .expect("delivery")
        .remove("SignatureVersion")
    {
        let mut envelope: Value = serde_json::from_str(required(&input, "MessageBody")?)?;
        signing::sign(
            db,
            endpoint_url,
            version
                .as_str()
                .ok_or_else(|| invalid("Invalid signature version"))?,
            required(&subscription, "Protocol")?,
            &mut envelope,
        )?;
        input["MessageBody"] = json!(envelope.to_string());
    }
    Ok(())
}

#[cfg(any(feature = "sqs", feature = "discovery"))]
fn dead_letter(
    input: &mut Value,
    target: &str,
    id: i64,
    subscription: &Value,
) -> Result<(), Error> {
    if target.ends_with(".fifo") {
        // Subscription identity prevents collisions between independent SNS stores
        // that allocate the same local delivery ID and share a dead-letter queue.
        let identity = format!(
            "sns-delivery-{:x}",
            Sha256::digest(format!(
                "{}:{id}",
                required(subscription, "SubscriptionArn")?
            ))
        );
        input["MessageDeduplicationId"] = json!(identity);
        if input.get("MessageGroupId").is_none() {
            input["MessageGroupId"] = json!(identity);
        }
    } else {
        input
            .as_object_mut()
            .expect("delivery")
            .remove("MessageDeduplicationId");
    }
    Ok(())
}

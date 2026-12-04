//! Durable HTTP subscriptions, confirmation links and delivery.
mod policy;
mod worker;
use super::*;
pub(super) use policy::{effective, subscription_policy, topic_policy};
pub use worker::{client, recover, run};
#[cfg(feature = "discovery")]
pub use worker::run_discovered;

pub(super) fn is_http(subscription: &Value) -> bool {
    matches!(subscription["Protocol"].as_str(), Some("http" | "https"))
}

pub(super) fn validate(protocol: &str, endpoint: &str) -> Result<(), Error> {
    let url = url::Url::parse(endpoint).map_err(|_| invalid("Invalid HTTP endpoint"))?;
    if url.scheme() != protocol
        || url.host_str().is_none()
        || url.fragment().is_some()
        || endpoint.len() > 2048
        || endpoint.chars().any(char::is_control)
    {
        return Err(invalid(
            "HTTP endpoint must match its protocol and have no fragment",
        ));
    }
    Ok(())
}

pub(super) fn link(endpoint: &str, action: &str, parameters: &[(&str, &str)]) -> String {
    let mut query = url::form_urlencoded::Serializer::new(String::new());
    query
        .append_pair("Action", action)
        .append_pair("Version", "2010-03-31");
    for (key, value) in parameters {
        query.append_pair(key, value);
    }
    format!("{}/?{}", endpoint.trim_end_matches('/'), query.finish())
}

// Confirmation tokens and unsubscribe links can be used without AWS credentials.
pub(super) fn context(ctx: &Context, arn: &str) -> Result<Context, Error> {
    if !ctx.access_key.is_empty() {
        return Ok(ctx.clone());
    }
    let fields: Vec<_> = arn.split(':').collect();
    if fields.len() < 6
        || fields[0] != "arn"
        || fields[2] != "sns"
        || fields[3].is_empty()
        || fields[4].len() != 12
        || !fields[4].bytes().all(|b| b.is_ascii_digit())
    {
        return Err(invalid("Invalid SNS ARN"));
    }
    let result = Context {
        account: fields[4].into(),
        region: fields[3].into(),
        ..ctx.clone()
    };
    if fields[1] != result.partition() {
        return Err(invalid("Invalid SNS ARN partition"));
    }
    Ok(result)
}

pub(super) fn enqueue(db: &Connection, subscription: &Value, input: &Value) -> Result<(), Error> {
    db.execute(
        "INSERT INTO sns_http_deliveries(subscription,document,available) VALUES(?1,?2,?3)",
        params![
            required(subscription, "SubscriptionArn")?,
            input.to_string(),
            now()
        ],
    )?;
    Ok(())
}

fn confirmation(
    db: &Connection,
    ctx: &Context,
    topic: &Value,
    subscription: &Value,
    kind: &str,
) -> Result<(), Error> {
    let arn = required(subscription, "SubscriptionArn")?;
    let token = format!(
        "{}{}",
        uuid::Uuid::new_v4().simple(),
        uuid::Uuid::new_v4().simple()
    );
    let topic_arn = required(topic, "TopicArn")?;
    db.execute("INSERT INTO sns_http_confirmations(subscription,topic,token,expires,snapshot,authenticated) VALUES(?1,?2,?3,?4,?5,0) ON CONFLICT(subscription) DO UPDATE SET token=excluded.token,expires=excluded.expires,snapshot=excluded.snapshot,authenticated=0",
        params![arn,topic_arn,token,now()+48*60*60*1000,subscription.to_string()])?;
    db.execute(
        "DELETE FROM sns_http_deliveries WHERE subscription=?1",
        [arn],
    )?;
    let id = uuid::Uuid::new_v4().to_string();
    let envelope = json!({"Type":kind,"MessageId":id,"TopicArn":topic_arn,"Token":token,
        "Message":if kind=="SubscriptionConfirmation" {"Confirm your subscription using the SubscribeURL."} else {"Your subscription was removed. Use SubscribeURL to subscribe again."},
        "SubscribeURL":link(&ctx.endpoint,"ConfirmSubscription", &[("TopicArn",topic_arn),("Token",&token)]),
        "Timestamp":chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis,true)});
    enqueue(
        db,
        subscription,
        &json!({"MessageBody":envelope.to_string(),"SignatureVersion":topic["Attributes"].get("SignatureVersion").cloned().unwrap_or(json!("1")),"HttpType":kind,"HttpMessageId":id,"Raw":false}),
    )
}

pub(super) fn subscribe(
    db: &Connection,
    ctx: &Context,
    topic: &Value,
    subscription: &mut Value,
    new: bool,
) -> Result<(), Error> {
    if new {
        subscription["Attributes"]["PendingConfirmation"] = json!("true");
        subscription["Attributes"]["ConfirmationWasAuthenticated"] = json!("false");
        save_subscription(db, subscription)?;
    }
    if subscription["Attributes"]["PendingConfirmation"] == "true" {
        confirmation(db, ctx, topic, subscription, "SubscriptionConfirmation")?;
    }
    Ok(())
}

pub(super) fn confirm(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let topic_arn = required(input, "TopicArn")?;
    let ctx = context(ctx, topic_arn)?;
    load_topic(db, &ctx, topic_arn)?;
    let token = required(input, "Token")?;
    let auth = match input["AuthenticateOnUnsubscribe"].as_str() {
        None | Some("false") => false,
        Some("true") if !ctx.access_key.is_empty() => true,
        Some("true") => {
            return Err(Error::new(
                "AuthorizationError",
                "Authenticated confirmation is required",
            ));
        }
        _ => return Err(invalid("AuthenticateOnUnsubscribe must be true or false")),
    };
    let saved: Option<(String,i64,String)> = db.query_row("SELECT subscription,expires,snapshot FROM sns_http_confirmations WHERE topic=?1 AND token=?2", params![topic_arn,token], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?))).optional()?;
    let (arn, expires, snapshot) = saved.ok_or_else(|| invalid("Invalid confirmation token"))?;
    if expires < now() {
        return Err(invalid("Confirmation token has expired"));
    }
    let mut subscription = match load_subscription(db, &ctx, &arn) {
        Ok(value) => value,
        Err(error) if error.code == "NotFound" => {
            let mut value: Value = serde_json::from_str(&snapshot)?;
            value["SubscriptionArn"] = json!(format!("{topic_arn}:{}", uuid::Uuid::new_v4()));
            db.execute(
                "DELETE FROM sns_http_confirmations WHERE subscription=?1",
                [&arn],
            )?;
            db.execute("INSERT INTO sns_http_confirmations(subscription,topic,token,expires,snapshot,authenticated) VALUES(?1,?2,?3,?4,?5,?6)",params![required(&value,"SubscriptionArn")?,topic_arn,token,expires,value.to_string(),auth])?;
            value
        }
        Err(error) => return Err(error),
    };
    if subscription["Attributes"]["PendingConfirmation"] == "true"
        || subscription["SubscriptionArn"] != arn
    {
        subscription["Attributes"]["PendingConfirmation"] = json!("false");
        subscription["Attributes"]["ConfirmationWasAuthenticated"] =
            json!((!ctx.access_key.is_empty()).to_string());
        save_subscription(db, &subscription)?;
        db.execute(
            "UPDATE sns_http_confirmations SET authenticated=?2 WHERE subscription=?1",
            params![required(&subscription, "SubscriptionArn")?, auth],
        )?;
    }
    db.execute("DELETE FROM sns_http_deliveries WHERE subscription=?1 AND json_extract(document,'$.HttpType') IN ('SubscriptionConfirmation','UnsubscribeConfirmation')",[required(&subscription,"SubscriptionArn")?])?;
    Ok(json!({"SubscriptionArn":subscription["SubscriptionArn"]}))
}

pub(super) fn unsubscribe(
    db: &Connection,
    ctx: &Context,
    subscription: &Value,
) -> Result<(), Error> {
    let arn = required(subscription, "SubscriptionArn")?;
    if subscription["Attributes"]["PendingConfirmation"] == "true" {
        return Err(invalid(
            "Cannot unsubscribe a subscription that is pending confirmation",
        ));
    }
    let authenticated: bool = db.query_row(
        "SELECT authenticated FROM sns_http_confirmations WHERE subscription=?1",
        [arn],
        |row| row.get(0),
    )?;
    if authenticated && ctx.access_key.is_empty() {
        return Err(Error::new(
            "AuthorizationError",
            "Authenticated unsubscribe is required",
        ));
    }
    db.execute("DELETE FROM sns_subscriptions WHERE arn=?1", [arn])?;
    if ctx.access_key.is_empty() {
        let topic = load_topic(db, ctx, required(subscription, "TopicArn")?)?;
        confirmation(db, ctx, &topic, subscription, "UnsubscribeConfirmation")?;
    } else {
        db.execute(
            "DELETE FROM sns_http_confirmations WHERE subscription=?1",
            [arn],
        )?;
    }
    Ok(())
}

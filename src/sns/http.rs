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

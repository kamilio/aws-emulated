pub use aws_mock::msk_identity::denied;
use aws_mock::{Context, Store};
use std::{io, sync::Arc, time::Duration};
use tokio::time::Instant;

#[derive(Clone)]
pub struct Iam {
    store: Arc<Store>,
    target: Context,
    host: String,
    services: Option<aws_mock::discovery::Discovery>,
}

pub struct Session {
    pub principal: String,
    pub deadline: Instant,
}

impl Iam {
    pub fn new(
        store: Arc<Store>,
        arn: &str,
        host: &str,
        services: Option<aws_mock::discovery::Discovery>,
    ) -> Self {
        let parts: Vec<_> = arn.split(':').collect();
        Self {
            store,
            services,
            target: Context {
                account: parts[4].into(),
                region: parts[3].into(),
                endpoint: String::new(),
                access_key: String::new(),
                identity: None,
            },
            host: host.trim_matches(['[', ']']).to_owned(),
        }
    }

    pub async fn authenticate(&self, mechanism: &str, payload: &[u8]) -> io::Result<Session> {
        let identity = aws_mock::msk_identity::verify(
            &self.store,
            &self.target,
            &self.host,
            mechanism,
            payload,
            self.services.as_ref(),
        )
        .await?;
        let remaining = identity["Expiration"].as_f64().ok_or_else(denied)?
            - chrono::Utc::now().timestamp_millis() as f64 / 1000.0;
        if remaining <= 0.0 {
            return Err(denied());
        }
        Ok(Session {
            principal: identity["Principal"]
                .as_str()
                .ok_or_else(denied)?
                .to_owned(),
            deadline: Instant::now() + Duration::from_secs_f64(remaining),
        })
    }
}

//! Event-source readers retain execution credentials, never cached permission grants.
use super::*;
use std::time::Instant;

pub(super) struct Credentials {
    revision: String,
    key: String,
    token: axum::http::HeaderValue,
    lease: credentials::Lease,
}

pub(in crate::lambda) struct Access {
    pub ctx: Context,
    #[cfg(feature = "discovery")]
    pub headers: HeaderMap,
    _credentials: Option<Arc<Credentials>>,
}

impl Runtimes {
    pub(in crate::lambda) async fn poller_access(
        &self,
        ctx: &Context,
        config: &Value,
        service: &str,
    ) -> Result<Access, Error> {
        let mut ctx = ctx.clone();
        ctx.identity = None;
        ctx.access_key.clear();
        let key = format!(
            "{}:{}:{}:{}",
            ctx.account,
            ctx.region,
            required(config, "FunctionName")?,
            required(config, "Version")?
        );
        let revision = required(config, "RevisionId")?;
        let cached = {
            let mut pollers = self.pollers.lock().expect("poller credentials");
            pollers
                .get_mut(&key)
                .filter(|(_, value)| {
                    value.revision == revision
                        && value.lease.expires
                            > chrono::Utc::now().timestamp()
                                + config["Timeout"].as_i64().unwrap_or(900)
                                + 60
                })
                .map(|(used, value)| {
                    *used = Instant::now();
                    value.clone()
                })
        };
        let credentials = if let Some(cached) = cached {
            Some(cached)
        } else {
            let mut env = BTreeMap::new();
            let token = uuid::Uuid::new_v4().simple().to_string();
            if let Some(lease) = self
                .execution_credentials(&ctx, config, &token, &mut env)
                .await?
            {
                let value = Arc::new(Credentials {
                    revision: revision.into(),
                    key: env["AWS_ACCESS_KEY_ID"].clone(),
                    token: env["AWS_SESSION_TOKEN"]
                        .parse()
                        .map_err(|_| Error::internal("Invalid execution token"))?,
                    lease,
                });
                let mut pollers = self.pollers.lock().expect("poller credentials");
                // Coordinate with invalidation: a deleted function cannot leave a cached lease.
                credentials::current(&*self.store.lock()?, &ctx, config)?;
                let entry = pollers
                    .entry(key)
                    .or_insert_with(|| (Instant::now(), value.clone()));
                if entry.1.revision != revision
                    || entry.1.lease.expires
                        <= chrono::Utc::now().timestamp()
                            + config["Timeout"].as_i64().unwrap_or(900)
                            + 60
                {
                    *entry = (Instant::now(), value);
                }
                Some(entry.1.clone())
            } else {
                None
            }
        };
        let mut headers = HeaderMap::new();
        if let Some(credentials) = &credentials {
            // The emulator authenticates issued keys and tokens, without validating SigV4 signatures.
            headers.insert("authorization", format!("AWS4-HMAC-SHA256 Credential={}/19700101/{}/{service}/aws4_request, SignedHeaders=host, Signature=local", credentials.key, ctx.region).parse().map_err(|_| Error::internal("Invalid execution credential"))?);
            headers.insert("x-amz-security-token", credentials.token.clone());
            ctx = Context::from_request(&headers, &Uri::from_static("/"), &ctx.endpoint);
            #[cfg(feature = "discovery")]
            ctx.resolve_credentials_discovered(
                &self.store,
                self.services.as_ref(),
                &headers,
                &Uri::from_static("/"),
            )
            .await?;
            #[cfg(not(feature = "discovery"))]
            ctx.resolve_credentials(&self.store, &headers, &Uri::from_static("/"))?;
            if ctx.identity.is_none() {
                return Err(Error::new(
                    "AccessDeniedException",
                    "Lambda execution credentials could not be resolved",
                ));
            }
        }
        #[cfg(all(feature = "discovery", feature = "dynamodb"))]
        let ctx = if service == "dynamodb" {
            crate::dynamodb::authorization::resolve(&self.store, &ctx, self.services.as_ref())
                .await?
        } else {
            ctx
        };
        let _ = service;
        credentials::current(&*self.store.lock()?, &ctx, config)?;
        Ok(Access {
            ctx,
            #[cfg(feature = "discovery")]
            headers,
            _credentials: credentials,
        })
    }
}

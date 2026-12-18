use crate::Error;
use std::{collections::HashMap, time::Instant};

#[derive(Default)]
pub(crate) struct Limits {
    buckets: HashMap<(String, String, &'static str), Bucket>,
}

struct Bucket {
    // One token is one billion units, preserving fractional refill exactly.
    tokens: u128,
    updated: Instant,
}

impl Limits {
    pub(crate) fn check(
        &mut self,
        account: &str,
        region: &str,
        action: &str,
        now: Instant,
    ) -> Result<(), Error> {
        let (action, capacity, rate) = match action {
            "DiscoverInstances" => ("DiscoverInstances", 2000_u128, 1000_u128),
            "DiscoverInstancesRevision" => ("DiscoverInstancesRevision", 3000, 3000),
            _ => return Ok(()),
        };
        let capacity = capacity * 1_000_000_000;
        let bucket = self
            .buckets
            .entry((account.into(), region.into(), action))
            .or_insert(Bucket {
                tokens: capacity,
                updated: now,
            });
        bucket.tokens = (bucket.tokens
            + now.saturating_duration_since(bucket.updated).as_nanos() * rate)
            .min(capacity);
        bucket.updated = bucket.updated.max(now);
        if bucket.tokens < 1_000_000_000 {
            let mut error = Error::new("RequestLimitExceeded", "Request rate limit exceeded");
            error.status = axum::http::StatusCode::TOO_MANY_REQUESTS;
            return Err(error);
        }
        bucket.tokens -= 1_000_000_000;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn burst_and_refill_boundaries() {
        for (action, burst, rate, interval) in [
            ("DiscoverInstances", 2000, 1000, 1_000_000),
            ("DiscoverInstancesRevision", 3000, 3000, 333_334),
        ] {
            let mut limits = Limits::default();
            let mut check = |at| limits.check("account", "region", action, at);
            let now = Instant::now();
            for _ in 0..burst {
                check(now).unwrap();
            }
            let error = check(now).unwrap_err();
            assert_eq!(error.code, "RequestLimitExceeded");
            assert_eq!(error.status, axum::http::StatusCode::TOO_MANY_REQUESTS);
            assert!(check(now + Duration::from_nanos(interval - 1)).is_err());
            let next = now + Duration::from_nanos(interval);
            check(next).unwrap();
            assert!(check(next).is_err());
            let later = now + Duration::from_secs(60);
            for _ in 0..burst {
                check(later).unwrap();
            }
            assert!(check(later).is_err());
            let refilled = later + Duration::from_secs(1);
            for _ in 0..rate {
                check(refilled).unwrap();
            }
            assert!(check(refilled).is_err());
        }
    }

    #[test]
    fn throttling_reaches_both_wire_protocols() {
        use crate::{Context, Store, servicediscovery};
        let directory = std::env::current_dir()
            .unwrap()
            .join(".work")
            .join(format!("cloudmap-rate-{}", uuid::Uuid::new_v4()));
        let store = Store::open(&directory.join("state.sqlite")).unwrap();
        let ctx = Context::from_request(&Default::default(), &"/".parse().unwrap(), "");
        let action = "DiscoverInstances";
        // Pin the exhausted bucket ahead of the test so wall time cannot refill it.
        let now = Instant::now() + Duration::from_secs(60);
        {
            let mut limits = store.discovery_limits.lock().unwrap();
            for _ in 0..2000 {
                limits
                    .check(&ctx.account, &ctx.region, action, now)
                    .unwrap();
            }
        }
        for cbor in [true, false] {
            let result = servicediscovery::handle(&store, &ctx, action, &serde_json::json!({}));
            assert_eq!(result.as_ref().unwrap_err().code, "RequestLimitExceeded");
            assert_eq!(servicediscovery::respond(result, cbor).status(), 429);
        }
        drop(store);
        std::fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn account_region_action_and_store_are_independent() {
        let mut limits = Limits::default();
        let now = Instant::now();
        for _ in 0..2000 {
            limits
                .check("account", "region", "DiscoverInstances", now)
                .unwrap();
        }
        assert!(
            limits
                .check("account", "region", "DiscoverInstances", now)
                .is_err()
        );
        for (account, region, action) in [
            ("other", "region", "DiscoverInstances"),
            ("account", "other", "DiscoverInstances"),
            ("account", "region", "DiscoverInstancesRevision"),
            ("account", "region", "ListInstances"),
        ] {
            limits.check(account, region, action, now).unwrap();
        }
        Limits::default()
            .check("account", "region", "DiscoverInstances", now)
            .unwrap();
    }
}

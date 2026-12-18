use super::*;

pub(super) fn freshness(
    behavior: &Value,
    policy: &Value,
    headers: &HeaderMap,
) -> Option<(u64, u64)> {
    let now = chrono::Utc::now().timestamp();
    let date = headers
        .get("date")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| chrono::DateTime::parse_from_rfc2822(v).ok())
        .map(|v| v.timestamp())
        .unwrap_or(now);
    let initial_age = headers
        .get("age")
        .and_then(|v| v.to_str().ok()?.parse::<u64>().ok())
        .unwrap_or(0)
        .max(now.saturating_sub(date).max(0) as u64);
    let config = if policy.as_object().is_some_and(|p| !p.is_empty()) {
        policy
    } else {
        behavior
    };
    let minimum = number(&config["MinTTL"]).unwrap_or(0);
    let maximum = number(&config["MaxTTL"]).unwrap_or(31_536_000).max(minimum);
    let default = number(&config["DefaultTTL"]).unwrap_or(86_400);
    let mut shared = None;
    let mut age = None;
    let mut restricted = false;
    for value in headers.get_all("cache-control") {
        let Ok(value) = value.to_str() else {
            continue;
        };
        for directive in value.split(',') {
            let (name, value) = directive
                .trim()
                .split_once('=')
                .unwrap_or((directive.trim(), ""));
            let name = name.trim();
            if name.eq_ignore_ascii_case("private")
                || name.eq_ignore_ascii_case("no-cache")
                || name.eq_ignore_ascii_case("no-store")
            {
                restricted = true;
            } else if name.eq_ignore_ascii_case("s-maxage") {
                shared = value.trim().trim_matches('"').parse::<u64>().ok();
            } else if name.eq_ignore_ascii_case("max-age") {
                age = value.trim().trim_matches('"').parse::<u64>().ok();
            }
        }
    }
    let lifetime = if restricted {
        minimum
    } else {
        shared
            .or(age)
            .or_else(|| {
                let expires = headers.get("expires")?.to_str().ok()?;
                let expires = chrono::DateTime::parse_from_rfc2822(expires)
                    .ok()?
                    .timestamp();
                Some(expires.saturating_sub(date).max(0) as u64)
            })
            .unwrap_or(default)
            .max(minimum)
            .min(maximum)
    };
    (lifetime > initial_age).then_some((lifetime, initial_age))
}

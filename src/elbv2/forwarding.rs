use super::*;
use axum::http::{HeaderMap, StatusCode};
use rand::Rng;
use rusqlite::OptionalExtension;

pub(super) fn cookies(headers: &HeaderMap) -> impl Iterator<Item = (&str, &str)> {
    headers
        .get_all("cookie")
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(';'))
        .filter_map(|v| v.trim().split_once('='))
}

/// Opaque cookies pin clients to a group on this load balancer, across eligible
/// rules and restarts. Zero weights drain new clients without moving pinned ones.
pub(super) fn select(
    db: &Connection,
    ctx: &Context,
    lb: &str,
    action: &Value,
    headers: &HeaderMap,
) -> Result<(String, Option<String>), Error> {
    let groups = aws_mock::elbv2_catalog::forward_groups(action);
    let config = &action["ForwardConfig"]["TargetGroupStickinessConfig"];
    let duration = if config["Enabled"] == true {
        config["DurationSeconds"].as_i64().unwrap_or(0)
    } else {
        0
    };
    let now = chrono::Utc::now().timestamp_millis();
    let token = cookies(headers)
        .find(|(name, _)| *name == "AWSALBTGCORS")
        .or_else(|| cookies(headers).find(|(name, _)| *name == "AWSALBTG"))
        .map(|(_, value)| value);
    let pinned = if duration > 0 {
        if let Some(token) =
            token.filter(|v| v.len() == 32 && v.bytes().all(|b| b.is_ascii_hexdigit()))
        {
            let group: Option<String> = db.query_row(
                "SELECT target_group FROM elbv2_group_cookies WHERE token=?1 AND account=?2 AND region=?3 AND load_balancer=?4 AND expires>?5 AND refreshed>?6 AND refreshed<=?5",
                params![token,ctx.account,ctx.region,lb,now,now-duration*1000], |r| r.get(0),
            ).optional()?;
            group
                .filter(|group| groups.iter().any(|(arn, _)| arn == group))
                .map(|group| (group, token.to_owned()))
        } else {
            None
        }
    } else {
        None
    };
    let (group, token) = if let Some(pinned) = pinned {
        pinned
    } else {
        let total = groups.iter().map(|(_, weight)| *weight).sum::<u64>();
        if total == 0 {
            let mut error = Error::new("LoadBalancerError", "No weighted target groups");
            error.status = StatusCode::SERVICE_UNAVAILABLE;
            return Err(error);
        }
        let mut draw = rand::thread_rng().gen_range(0..total);
        let selected = groups
            .iter()
            .find(|(_, weight)| {
                if draw < *weight {
                    true
                } else {
                    draw -= weight;
                    false
                }
            })
            .expect("positive total weight")
            .0;
        (
            selected.to_owned(),
            uuid::Uuid::new_v4().simple().to_string(),
        )
    };
    if duration == 0 {
        return Ok((group, None));
    }
    let expires = now + duration * 1000;
    db.execute(
        "INSERT INTO elbv2_group_cookies(token,account,region,load_balancer,target_group,refreshed,expires) VALUES(?1,?2,?3,?4,?5,?6,?7)
         ON CONFLICT(token) DO UPDATE SET refreshed=excluded.refreshed,expires=excluded.expires",
        params![token,ctx.account,ctx.region,lb,group,now,expires],
    )?;
    let expires = chrono::DateTime::from_timestamp_millis(expires)
        .expect("cookie expiry")
        .format("%a, %d %b %Y %H:%M:%S GMT");
    Ok((
        group,
        Some(format!(
            "{token}; Path=/; Max-Age={duration}; Expires={expires}"
        )),
    ))
}

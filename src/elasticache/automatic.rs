//! Daily native backups and retention, using the same durable snapshot intents.
use super::{runtime::context, *};
use chrono::{DateTime, Timelike, Utc};

pub(super) fn retention(input: &Value, doc: &Value) -> Result<u64, Error> {
    let days = text(input, "SnapshotRetentionLimit")
        .unwrap_or("0")
        .parse::<u64>()
        .ok()
        .filter(|n| *n <= 35)
        .ok_or_else(|| invalid("SnapshotRetentionLimit must be 0 to 35 days"))?;
    if days > 0 && doc["CacheNodeType"] == "cache.t1.micro" {
        return Err(Error::new(
            "SnapshotFeatureNotSupportedFault",
            "Snapshots do not support cache.t1.micro",
        ));
    }
    if days > 0 {
        runtime::window(
            text(input, "SnapshotWindow")
                .or_else(|| text(doc, "SnapshotWindow"))
                .unwrap_or("00:00-01:00"),
            false,
        )?;
    }
    Ok(days)
}

// A window crossing midnight belongs to the day on which it started. Persist
// that day with the capture intent so restart and retries cannot duplicate it.
fn window_day(window: &str, now: DateTime<Utc>) -> Result<Option<i64>, Error> {
    runtime::window(window, false)?;
    let seconds = |s: &str| -> u32 {
        let (h, m) = s.split_once(':').expect("validated time");
        h.parse::<u32>().expect("hour") * 3600 + m.parse::<u32>().expect("minute") * 60
    };
    let (start, end) = window.split_once('-').expect("validated window");
    let (start, end) = (seconds(start), seconds(end));
    let current = now.num_seconds_from_midnight();
    let day = now.timestamp().div_euclid(86400);
    Ok(if start < end {
        (start <= current && current < end).then_some(day)
    } else if current >= start {
        Some(day)
    } else if current < end {
        Some(day - 1)
    } else {
        None
    })
}

fn created(doc: &Value) -> &Value {
    if doc.get("CacheClusterId").is_some() {
        &doc["CacheClusterCreateTime"]
    } else {
        &doc["ReplicationGroupCreateTime"]
    }
}

pub(super) fn schedule(store: &Store, now: DateTime<Utc>) -> Result<(), Error> {
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let resources = {
        let mut stmt = tx.prepare("SELECT kind,document FROM elasticache_resources WHERE kind IN ('cluster','replicationgroup','snapshot')")?;
        stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?
            .map(|r| {
                let (kind, raw) = r?;
                Ok((kind, serde_json::from_str::<Value>(&raw)?))
            })
            .collect::<Result<Vec<_>, Error>>()?
    };
    for (kind, original) in &resources {
        let mut doc = original.clone();
        let ctx = context(&doc)?;
        if kind == "snapshot" {
            if doc["SnapshotSource"] != "automated" || doc["SnapshotStatus"] != "available" {
                continue;
            }
            let owner = resources.iter().find(|(k, d)| {
                k != "snapshot"
                    && d["ARN"] == doc["Local"]["AutomaticOwner"]
                    && created(d) == &doc["Local"]["AutomaticOwnerCreated"]
            });
            let expired = if let Some((_, owner)) = owner {
                let days = owner["SnapshotRetentionLimit"]
                    .as_i64()
                    .filter(|n| *n > 0)
                    .or_else(|| doc["SnapshotRetentionLimit"].as_i64())
                    .unwrap_or(0);
                let captured = DateTime::parse_from_rfc3339(required(
                    &doc["NodeSnapshots"][0],
                    "SnapshotCreateTime",
                )?)
                .map_err(|_| Error::internal("Invalid automatic snapshot capture time"))?;
                now.timestamp() >= captured.timestamp() + days * 86400
            } else {
                true
            };
            if !expired {
                continue;
            }
            if let Err(error) = snapshots::guard_delete(&tx, &ctx, &doc) {
                if matches!(
                    error.code.as_str(),
                    "InvalidSnapshotState" | "InvalidServerlessCacheSnapshotStateFault"
                ) {
                    continue;
                }
                return Err(error);
            }
            doc["SnapshotStatus"] = json!("deleting");
            save(&tx, &ctx, "snapshot", required(&doc, "SnapshotName")?, &doc)?;
            continue;
        }
        if doc["SnapshotRetentionLimit"].as_u64().unwrap_or(0) == 0
            || (kind == "cluster"
                && (doc.get("ReplicationGroupId").is_some()
                    || doc["CacheClusterStatus"] != "available"))
            || (kind == "replicationgroup" && doc["Status"] != "available")
        {
            continue;
        }
        let Some(day) = window_day(required(&doc, "SnapshotWindow")?, now)? else {
            continue;
        };
        if doc["Local"]["LastAutomaticWindow"]
            .as_i64()
            .is_some_and(|last| last >= day)
        {
            continue;
        }
        let (key, source) = if kind == "cluster" {
            ("CacheClusterId", doc.clone())
        } else {
            (
                "ReplicationGroupId",
                load(&tx, &ctx, "cluster", required(&doc, "SnapshottingClusterId")?)?,
            )
        };
        if source["CacheClusterStatus"] != "available" {
            continue;
        }
        if let Err(error) = snapshots::guard_source(&tx, &ctx, &source) {
            if error.code == "InvalidCacheClusterState" {
                continue;
            }
            return Err(error);
        }
        let serverless = text(&doc["Local"], "Serverless")
            .map(|name| load(&tx, &ctx, "serverlesscache", name))
            .transpose()?;
        let name = format!(
            "automatic-{}-{}-{}",
            text(&doc["Local"], "Serverless").unwrap_or(required(&doc, key)?),
            now.format("%Y-%m-%d-%H-%M"),
            &uuid::Uuid::new_v4().simple().to_string()[..8]
        );
        let mut snapshot = if let Some(cache) = &serverless {
            snapshots::create_serverless(&tx, &ctx, cache, &name, &json!({}), true)?
        } else {
            snapshots::create(&tx, &ctx, &json!({"SnapshotName":name,key:doc[key]}), true)?
        };
        snapshot["Tags"] = serverless.as_ref().unwrap_or(&doc)["Tags"].clone();
        snapshot["Local"]["AutomaticOwner"] = doc["ARN"].clone();
        snapshot["Local"]["AutomaticOwnerCreated"] = created(&doc).clone();
        save(
            &tx,
            &ctx,
            "snapshot",
            required(&snapshot, "SnapshotName")?,
            &snapshot,
        )?;
        doc["Local"]["LastAutomaticWindow"] = json!(day);
        save(&tx, &ctx, kind, required(&doc, key)?, &doc)?;
    }
    tx.commit()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    fn at(s: &str) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339(s).unwrap().with_timezone(&Utc)
    }
    #[test]
    fn utc_windows_include_start_exclude_end_and_keep_midnight_identity() {
        assert!(
            window_day("05:00-06:00", at("2026-11-28T04:59:59Z"))
                .unwrap()
                .is_none()
        );
        let day = window_day("05:00-06:00", at("2026-11-28T05:00:00Z"))
            .unwrap()
            .unwrap();
        assert_eq!(
            window_day("05:00-06:00", at("2026-11-28T05:59:59Z")).unwrap(),
            Some(day)
        );
        assert!(
            window_day("05:00-06:00", at("2026-11-28T06:00:00Z"))
                .unwrap()
                .is_none()
        );
        assert_eq!(
            window_day("23:30-00:30", at("2026-11-28T23:30:00Z")).unwrap(),
            Some(day)
        );
        assert_eq!(
            window_day("23:30-00:30", at("2026-11-29T00:29:59Z")).unwrap(),
            Some(day)
        );
        assert!(
            window_day("23:30-00:30", at("2026-11-29T00:30:00Z"))
                .unwrap()
                .is_none()
        );
        assert_eq!(
            window_day("23:30-00:30", at("2026-11-29T23:30:00Z")).unwrap(),
            Some(day + 1)
        );
        for value in ["00:00-00:00", "05:00-05:59", "23:30-00:00", "24:00-01:00"] {
            assert!(window_day(value, at("2026-11-28T00:00:00Z")).is_err());
        }
    }
}

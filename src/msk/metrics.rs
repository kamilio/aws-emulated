use super::{App, Context, Error, runtime_error};
use rusqlite::params;
use serde_json::Value;
use std::{fs, os::unix::fs::MetadataExt, path::Path};

fn allocated(path: &Path) -> Result<u64, Error> {
    let mut total = 0u64;
    for entry in fs::read_dir(path).map_err(runtime_error)? {
        let entry = entry.map_err(runtime_error)?;
        let kind = entry.file_type().map_err(runtime_error)?;
        if kind.is_symlink() {
            continue;
        }
        let used = if kind.is_dir() {
            allocated(&entry.path())?
        } else if kind.is_file() {
            entry
                .metadata()
                .map_err(runtime_error)?
                .blocks()
                .saturating_mul(512)
        } else {
            0
        };
        total = total.saturating_add(used);
    }
    Ok(total)
}

pub(super) fn tick(app: &App) -> Result<(), Error> {
    let slot = chrono::Utc::now().timestamp() / 60 * 60;
    let rows = {
        let db = app.store.lock()?;
        let mut stmt = db.prepare("SELECT c.account,c.region,c.arn,c.info FROM msk_clusters c LEFT JOIN msk_metric_checkpoints m ON m.cluster=c.arn WHERE json_extract(c.info,'$.state')='ACTIVE' AND COALESCE(json_extract(c.info,'$.clusterType'),'PROVISIONED')='PROVISIONED' AND COALESCE(m.slot,-1)<?1 ORDER BY c.arn")?;
        stmt.query_map(params![slot], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, String>(3)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    for (account, region, arn, document) in rows {
        let result = (|| -> Result<(), Error> {
            let info: Value = serde_json::from_str(&document)?;
            let count = info["numberOfBrokerNodes"]
                .as_u64()
                .ok_or_else(|| runtime_error("Missing MSK broker count"))?;
            let root = app.brokers.directory(&arn);
            let bytes = (0..count)
                .map(|id| allocated(&root.join(id.to_string()).join("data")))
                .collect::<Result<Vec<_>, _>>()?;
            let ctx = Context {
                account,
                region,
                endpoint: app.endpoint.clone(),
                identity: None,
                access_key: String::new(),
            };
            aws_mock::msk_storage::publish_utilization(
                &app.store,
                &ctx,
                &arn,
                super::required(&info, "currentVersion")?,
                slot,
                &bytes,
            )
        })();
        if let Err(error) = result {
            tracing::warn!(%arn,%error,"Cannot sample MSK disk utilization");
        }
    }
    Ok(())
}

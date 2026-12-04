//! Installed native engines. Report and execute the same engine and version.
use super::*;
use std::path::PathBuf;
use tokio::process::Command;

pub(super) const FAMILIES: &[&str] = &["redis7", "redis8", "valkey7", "valkey8", "valkey9"];

pub(super) struct Runtime {
    pub executable: PathBuf,
    pub engine: String,
    pub version: String,
}

pub(super) fn family(engine: &str, version: &str) -> Result<String, Error> {
    let major = version.split('.').next().unwrap_or_default();
    let family = format!("{engine}{major}");
    if !FAMILIES.contains(&family.as_str()) {
        return Err(invalid("Unsupported cache engine or major version"));
    }
    Ok(family)
}

pub(super) fn version(value: &str) -> Result<Vec<u32>, Error> {
    let parts = value
        .split('.')
        .map(str::parse)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| invalid("Invalid cache engine version"))?;
    if !(2..=3).contains(&parts.len()) {
        return Err(invalid(
            "Use a major.minor or major.minor.patch engine version",
        ));
    }
    Ok(parts)
}

pub(super) fn compatible(source: &Value, target: &Value) -> Result<(), Error> {
    let source_version = version(required(source, "EngineVersion")?)?;
    let target_version = version(required(target, "EngineVersion")?)?;
    let same_engine = source["Engine"] == target["Engine"] && target_version >= source_version;
    // Valkey can read Redis 7 RDB/AOF files. The reverse direction, or an RDB
    // from a newer major, is not safe and must fail before touching live data.
    let migration = source["Engine"] == "redis"
        && source_version[0] == 7
        && target["Engine"] == "valkey"
        && target_version >= vec![7, 2, 0];
    if !same_engine && !migration {
        return Err(invalid(
            "Cache engine downgrades or incompatible snapshot formats are not supported",
        ));
    }
    Ok(())
}

impl Runtime {
    pub async fn inspect(executable: &std::path::Path) -> Result<Self, Error> {
        let output = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            Command::new(executable)
                .arg("--version")
                .kill_on_drop(true)
                .output(),
        )
        .await
        .map_err(|_| runtime::runtime_error("Cache runtime version check timed out"))?
        .map_err(runtime::runtime_error)?;
        let stdout = String::from_utf8_lossy(&output.stdout);
        let engine = if stdout.starts_with("Valkey server ") {
            "valkey"
        } else if stdout.starts_with("Redis server ") {
            "redis"
        } else {
            return Err(invalid("Expected a native Redis or Valkey server"));
        };
        let number = stdout
            .split_whitespace()
            .find_map(|v| v.strip_prefix("v="))
            .ok_or_else(|| invalid("Cache runtime did not report its version"))?;
        if !output.status.success() {
            return Err(runtime::runtime_error("Cache runtime version check failed"));
        }
        version(number)?;
        family(engine, number)?;
        Ok(Self {
            executable: executable.to_owned(),
            engine: engine.into(),
            version: number.into(),
        })
    }

    pub fn description(&self) -> Value {
        json!({"Engine":self.engine,"EngineVersion":self.version,
            "CacheParameterGroupFamily":format!("{}{}",self.engine,self.version.split('.').next().unwrap()),
            "CacheEngineDescription":self.engine,"CacheEngineVersionDescription":format!("{} {}",self.engine,self.version)})
    }
}

pub(super) fn describe(ctx: &Context, input: &Value, versions: Vec<Value>) -> Result<Value, Error> {
    let mut values = versions
        .into_iter()
        .filter(|v| {
            ["Engine", "CacheParameterGroupFamily"]
                .iter()
                .all(|k| text(input, k).is_none_or(|q| v[*k] == q))
                && text(input, "EngineVersion").is_none_or(|q| {
                    text(v, "EngineVersion")
                        .is_some_and(|n| n == q || n.starts_with(&format!("{q}.")))
                })
        })
        .collect::<Vec<_>>();
    values.sort_by_key(|v| {
        (
            v["Engine"].as_str().unwrap_or_default().to_owned(),
            version(v["EngineVersion"].as_str().unwrap_or_default()).unwrap_or_default(),
        )
    });
    if boolean(input, "DefaultOnly", false)? {
        let mut engines = BTreeSet::new();
        values.reverse();
        values.retain(|v| engines.insert(v["Engine"].clone().to_string()));
    }
    page(
        ctx,
        "DescribeCacheEngineVersions",
        input,
        "CacheEngineVersions",
        values,
    )
}

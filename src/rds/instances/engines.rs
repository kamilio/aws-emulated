//! Describe the configured runtime instead of advertising engines that cannot run locally.
use super::*;

pub(super) async fn describe(
    runtime: &Databases,
    ctx: &Context,
    input: &Value,
) -> Result<Value, Error> {
    for key in [
        "DefaultOnly",
        "IncludeAll",
        "ListSupportedCharacterSets",
        "ListSupportedTimezones",
    ] {
        clusters::boolean(input, key, false)?;
    }
    let version = runtime.version().await?;
    let major = version.split('.').next().unwrap_or(&version);
    let mut versions = Vec::new();
    for engine in ["aurora-postgresql", "postgres"] {
        let aurora = engine == "aurora-postgresql";
        if aurora && runtime.pglite.is_some() {
            continue;
        }
        let label = if aurora {
            "Aurora PostgreSQL"
        } else {
            "PostgreSQL"
        };
        let mut entry = json!({"Engine":engine,"EngineVersion":version,
            "DBParameterGroupFamily":format!("{engine}{major}"),"DBEngineDescription":label,
            "DBEngineVersionDescription":format!("{label} {version}"),"Status":"available",
            "SupportedEngineModes":["provisioned"],"ValidUpgradeTarget":[],
            "SupportsLogExportsToCloudwatchLogs":runtime.pglite.is_none(),
            "ExportableLogTypes":if runtime.pglite.is_none() {vec!["postgresql"]} else {vec![]},
            "SupportsReadReplica":aurora});
        if aurora {
            entry["ServerlessV2FeaturesSupport"] = json!({"MinCapacity":0.0,"MaxCapacity":256.0});
        }
        versions.push(entry);
    }
    for field in ["Engine", "EngineVersion", "DBParameterGroupFamily"] {
        if let Some(wanted) = text(input, field) {
            versions.retain(|entry| {
                entry[field] == wanted
                    || field == "EngineVersion"
                        && entry[field]
                            .as_str()
                            .is_some_and(|v| v.starts_with(&format!("{wanted}.")))
            });
        }
    }
    for filter in members(input, "Filters")?.into_values() {
        let field = match required(&filter, "Name")? {
            "engine" => "Engine",
            "engine-version" => "EngineVersion",
            "db-parameter-group-family" => "DBParameterGroupFamily",
            "engine-mode" => "SupportedEngineModes",
            "status" => "Status",
            _ => return Err(invalid("Unsupported DB engine version filter")),
        };
        let values = members(&filter, "Values")?
            .into_values()
            .map(|value| Ok(required(&value, "Value")?.to_owned()))
            .collect::<Result<Vec<_>, Error>>()?;
        if values.is_empty() {
            return Err(invalid("Filter Values cannot be empty"));
        }
        versions.retain(|entry| {
            values.iter().any(|value| {
                entry[field] == *value
                    || entry[field]
                        .as_array()
                        .is_some_and(|modes| modes.iter().any(|mode| mode == value))
            })
        });
    }
    page(
        ctx,
        "DescribeDBEngineVersions",
        input,
        "DBEngineVersions",
        versions,
    )
}

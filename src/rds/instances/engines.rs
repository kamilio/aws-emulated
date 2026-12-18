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
    let mut versions =
        catalog(runtime, text(input, "Engine"), text(input, "EngineVersion")).await?;
    for field in ["EngineVersion", "DBParameterGroupFamily"] {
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

pub(super) async fn catalog(
    runtime: &Databases,
    wanted_engine: Option<&str>,
    wanted_version: Option<&str>,
) -> Result<Vec<Value>, Error> {
    let mut versions = Vec::new();
    let mut unavailable = None;
    for native_engine in ["postgres", "mysql"] {
        let engines = if native_engine == "mysql" {
            ["aurora-mysql", "mysql"]
        } else {
            ["aurora-postgresql", "postgres"]
        };
        if wanted_engine.is_some_and(|wanted| !engines.contains(&wanted)) {
            continue;
        }
        if native_engine == "mysql" && runtime.pglite.is_some() {
            continue;
        }
        let native_version = match runtime.version_for(native_engine).await {
            Ok(version) => version,
            Err(error) => {
                unavailable = Some(error);
                continue;
            }
        };
        for engine in engines {
            if wanted_engine.is_some_and(|wanted| wanted != engine) {
                continue;
            }
            let aurora = engine.starts_with("aurora-");
            if aurora && runtime.pglite.is_some() {
                continue;
            }
            let version = if engine == "aurora-mysql" {
                wanted_version
                    .filter(|wanted| mysql::compatible_version(wanted, &native_version, true))
                    .unwrap_or(&native_version)
            } else {
                &native_version
            };
            let label = match engine {
                "mysql" => "MySQL",
                "aurora-mysql" => "Aurora MySQL",
                "postgres" => "PostgreSQL",
                _ => "Aurora PostgreSQL",
            };
            let mut entry = json!({"Engine":engine,"EngineVersion":version,
                "DBParameterGroupFamily":mysql::family(engine,version),"DBEngineDescription":label,
                "DBEngineVersionDescription":format!("{label} {version}"),"Status":"available",
                "SupportedCACertificateIdentifiers":certificates::IDS,
                "SupportedEngineModes":if engine.starts_with("aurora-"){json!(["provisioned","serverless"])}else{json!(["provisioned"])},"ValidUpgradeTarget":[],
                "SupportsLogExportsToCloudwatchLogs":runtime.pglite.is_none(),
                "ExportableLogTypes":if runtime.pglite.is_none() {vec![if native_engine == "mysql" {"error"} else {"postgresql"}]} else {vec![]},
                "SupportsReadReplica":aurora || engine=="mysql" || engine=="postgres" && runtime.pglite.is_none()});
            if aurora {
                entry["ServerlessV2FeaturesSupport"] =
                    json!({"MinCapacity":0.0,"MaxCapacity":256.0});
            }
            versions.push(entry);
        }
    }
    if versions.is_empty()
        && let Some(error) = unavailable
    {
        return Err(error);
    }
    Ok(versions)
}

pub(super) async fn major_versions(
    runtime: &Databases,
    ctx: &Context,
    input: &Value,
) -> Result<Value, Error> {
    no_filters(input)?;
    for (field, maximum) in [("Engine", 50), ("MajorEngineVersion", 50), ("Marker", 340)] {
        if let Some(value) = input.get(field) {
            if !value
                .as_str()
                .is_some_and(|value| !value.is_empty() && value.chars().count() <= maximum)
            {
                return Err(invalid(format!(
                    "{field} must contain 1 to {maximum} characters"
                )));
            }
        }
    }
    // Describe only configured runtimes, as DescribeDBEngineVersions does.
    let mut versions = BTreeMap::new();
    for version in catalog(runtime, text(input, "Engine"), None).await? {
        let engine = required(&version, "Engine")?;
        let major = required(&version, "DBParameterGroupFamily")?
            .strip_prefix(engine)
            .expect("catalog family matches engine");
        if text(input, "MajorEngineVersion").is_some_and(|wanted| wanted != major) {
            continue;
        }
        versions.insert((engine.to_owned(),major.to_owned()),json!({"Engine":engine,"MajorEngineVersion":major,
            // Native binaries do not provide AWS lifecycle calendar dates.
            "SupportedEngineLifecycles":[{"LifecycleSupportName":"open-source-rds-standard-support"},{"LifecycleSupportName":"open-source-rds-extended-support"}]}));
    }
    page(
        ctx,
        "DescribeDBMajorEngineVersions",
        input,
        "DBMajorEngineVersions",
        versions.into_values().collect(),
    )
}

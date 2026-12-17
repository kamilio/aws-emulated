//! Advertise the platform supported by the configured native Aurora runtime.
use super::*;

pub(crate) const VERSION: &str = "3";

pub(super) async fn describe(
    runtime: &Databases,
    ctx: &Context,
    input: &Value,
) -> Result<Value, Error> {
    no_filters(input)?;
    clusters::boolean(input, "DefaultOnly", false)?;
    clusters::boolean(input, "IncludeAll", false)?;
    if text(input, "Engine")
        .is_some_and(|engine| !matches!(engine, "aurora-mysql" | "aurora-postgresql"))
    {
        return Err(invalid("Engine must be aurora-mysql or aurora-postgresql"));
    }
    if text(input, "ServerlessV2PlatformVersion").is_some_and(str::is_empty) {
        return Err(invalid("ServerlessV2PlatformVersion cannot be empty"));
    }
    // DefaultOnly and IncludeAll share the same catalog: each configured Aurora
    // engine has one enabled default platform, with no retired local platforms.
    // Local clusters implement platform 3's 0–256 ACU configuration range.
    // Do not advertise other AWS hardware generations that cannot be selected here.
    let mut versions = Vec::new();
    for engine in engines::catalog(runtime, text(input, "Engine"), None).await? {
        if !required(&engine, "Engine")?.starts_with("aurora-") {
            continue;
        }
        let entry = json!({
            "ServerlessV2PlatformVersion":VERSION,
            "ServerlessV2PlatformVersionDescription":"Local Aurora Serverless v2 platform (0–256 ACUs)",
            "Engine":engine["Engine"],
            "ServerlessV2FeaturesSupport":engine["ServerlessV2FeaturesSupport"],
            "Status":"enabled", "IsDefault":true,
        });
        if text(input, "ServerlessV2PlatformVersion")
            .is_some_and(|wanted| entry["ServerlessV2PlatformVersion"] != wanted)
        {
            continue;
        }
        versions.push(entry);
    }
    versions.sort_by(|a, b| a["Engine"].as_str().cmp(&b["Engine"].as_str()));
    page(
        ctx,
        "DescribeServerlessV2PlatformVersions",
        input,
        "ServerlessV2PlatformVersions",
        versions,
    )
}

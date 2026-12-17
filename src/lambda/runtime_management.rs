//! Per-version runtime update preferences. The native executor uses installed
//! interpreters, not AWS runtime patch artifacts; AWS Manual pins are unsupported.
//! Auto/FunctionUpdate preferences do not download or roll out AWS runtime patches.
use super::*;

pub(super) fn configuration(
    db: &Connection,
    ctx: &Context,
    name: &str,
    qualifier: &str,
    config: &Value,
    method: &Method,
    input: &Value,
) -> Result<Response, Error> {
    if qualifier != "$LATEST" && !qualifier.bytes().all(|c| c.is_ascii_digit()) {
        return Err(invalid(
            "Runtime management requires $LATEST or a published version, not an alias",
        ));
    }
    if config["PackageType"] == "Image"
        || config["Runtime"]
            .as_str()
            .is_some_and(|runtime| runtime.starts_with("provided"))
    {
        return Err(invalid(
            "Runtime management is only available for managed ZIP runtimes",
        ));
    }
    let version = required(config, "Version")?;
    if !matches!(*method, Method::GET | Method::PUT) {
        return Err(Error::unsupported("Lambda runtime management method"));
    }
    let document = if *method == Method::PUT {
        let mode = required(input, "UpdateRuntimeOn")?;
        if !matches!(mode, "Auto" | "FunctionUpdate" | "Manual") {
            return Err(invalid(
                "UpdateRuntimeOn must be Auto, FunctionUpdate, or Manual",
            ));
        }
        if mode == "Manual" {
            let runtime = required(input, "RuntimeVersionArn")?;
            let managed = format!("arn:{}:lambda:{}::runtime:", ctx.partition(), ctx.region);
            let custom = format!(
                "arn:{}:lambda:{}:{}:runtime/",
                ctx.partition(),
                ctx.region,
                ctx.account
            );
            let valid = runtime.strip_prefix(&managed).is_some_and(|id| {
                !id.is_empty()
                    && id
                        .bytes()
                        .all(|c| c.is_ascii_alphanumeric() || b"_.-".contains(&c))
            }) || runtime
                .strip_prefix(&custom)
                .and_then(|v| v.split_once("/version/"))
                .is_some_and(|(name, version)| {
                    [name, version].iter().all(|v| {
                        !v.is_empty()
                            && v.len() <= 128
                            && v.bytes()
                                .all(|c| c.is_ascii_alphanumeric() || b"_.-".contains(&c))
                    })
                });
            if runtime.len() > 2048 || !valid {
                return Err(invalid(
                    "RuntimeVersionArn must identify a runtime version in this Region",
                ));
            }
            // Accepting an ARN here would promise patch-level execution which the
            // installed-interpreter backend cannot provide or preserve on restart.
            return Err(Error::unsupported(
                "Manual Lambda runtime pinning requires an installed versioned runtime artifact; AWS runtime version ARNs are not available natively",
            ));
        }
        if input.get("RuntimeVersionArn").is_some() {
            return Err(invalid("RuntimeVersionArn is only valid with Manual mode"));
        }
        if version != "$LATEST" && config["SnapStart"]["ApplyOn"] == "PublishedVersions" {
            return Err(invalid(
                "Published SnapStart runtime management settings are immutable",
            ));
        }
        let document = json!({"UpdateRuntimeOn":mode});
        db.execute("INSERT INTO lambda_runtime_management(account,region,name,version,document) VALUES(?1,?2,?3,?4,?5) ON CONFLICT(account,region,name,version) DO UPDATE SET document=excluded.document",params![ctx.account,ctx.region,name,version,document.to_string()])?;
        document
    } else {
        let raw:Option<String>=db.query_row("SELECT document FROM lambda_runtime_management WHERE account=?1 AND region=?2 AND name=?3 AND version=?4",params![ctx.account,ctx.region,name,version],|r|r.get(0)).optional()?;
        raw.map(|v| serde_json::from_str(&v))
            .transpose()?
            .unwrap_or_else(|| json!({"UpdateRuntimeOn":"Auto"}))
    };
    let mut response = document;
    response["FunctionArn"] = json!(function_arn(ctx, name, version));
    response["RuntimeVersionArn"] = Value::Null;
    Ok(axum::Json(response).into_response())
}

pub(super) fn publish(
    db: &Connection,
    ctx: &Context,
    name: &str,
    version: &str,
) -> Result<(), Error> {
    db.execute("INSERT INTO lambda_runtime_management(account,region,name,version,document) SELECT account,region,name,?4,document FROM lambda_runtime_management WHERE account=?1 AND region=?2 AND name=?3 AND version='$LATEST'",params![ctx.account,ctx.region,name,version])?;
    Ok(())
}

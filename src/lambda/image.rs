use super::*;

pub(super) fn resolve(db: &Connection, ctx: &Context, uri: &str) -> Result<Vec<u8>, Error> {
    #[cfg(feature = "ecr")]
    {
        let image = crate::ecr::deployment(db, ctx, uri, None).map_err(|error| {
            if error.status.is_server_error() {
                error
            } else {
                invalid(&format!(
                    "ECR image could not be resolved: {}",
                    error.message
                ))
            }
        })?;
        validate(image)
    }
    #[cfg(not(feature = "ecr"))]
    {
        let _ = (db, ctx, uri);
        Err(Error::unsupported(
            "Lambda image deployment requires the ecr feature",
        ))
    }
}

#[cfg(any(feature = "ecr", feature = "discovery"))]
fn validate(image: Value) -> Result<Vec<u8>, Error> {
    if image["SourceDigest"] != image["Digest"] {
        return Err(invalid("Lambda images must use a single-platform manifest"));
    }
    let config = &image["ImageConfiguration"];
    if config["os"] != "linux" || config["architecture"] != "amd64" {
        return Err(invalid("Lambda currently requires a Linux x86_64 image"));
    }
    if config["config"]
        .get("Volumes")
        .is_some_and(|v| !v.is_null() && v.as_object().is_none_or(|v| !v.is_empty()))
    {
        return Err(invalid(
            "Lambda image-declared Docker volumes are unsupported",
        ));
    }
    Ok(serde_json::to_vec(&image)?)
}

#[cfg(feature = "discovery")]
pub(super) async fn prepare(
    store: &Store,
    ctx: &Context,
    method: &Method,
    parts: &[String],
    query: &std::collections::BTreeMap<String, String>,
    input: &Value,
    services: Option<&crate::discovery::Discovery>,
) -> Result<Option<(Vec<u8>, Option<String>)>, Error> {
    let creating = *method == Method::POST && parts == ["2015-03-31", "functions"];
    let updating = *method == Method::PUT
        && parts.len() == 4
        && parts[0] == "2015-03-31"
        && parts[1] == "functions"
        && parts[3] == "code";
    if (!creating && !updating)
        || (updating && input.get("ImageUri").is_none())
        || input["DryRun"] == true
    {
        return Ok(None);
    }
    let revision = {
        let db = store.lock()?;
        if creating {
            if input["PackageType"] != "Image" {
                return Ok(None);
            }
            let name = required(input, "FunctionName")?;
            validate_name(name)?;
            if exists(&db, ctx, name, "$LATEST")? {
                return Err(conflict("Function already exists"));
            }
            let local: bool = db.query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='ecr_repositories')",
                [],
                |r| r.get(0),
            )?;
            if local {
                return Ok(None);
            }
            None
        } else {
            let (name, version) =
                super::resolve(ctx, &parts[2], query.get("Qualifier").map(String::as_str))?;
            if version != "$LATEST" {
                return Err(invalid("Published versions cannot be modified"));
            }
            let (config, code, _) = super::load(&db, ctx, &name, "$LATEST", false)?;
            super::revision(&config, input.get("RevisionId").and_then(Value::as_str))?;
            if config["PackageType"] != "Image"
                || serde_json::from_slice::<Value>(&code)?["Owner"] != "ecr"
            {
                return Ok(None);
            }
            Some(required(&config, "RevisionId")?.to_owned())
        }
    };
    let source = if creating { &input["Code"] } else { input };
    let uri = required(source, "ImageUri")?;
    let services = services.ok_or_else(|| {
        Error::unsupported("Independent Lambda images require ECR service discovery")
    })?;
    let image = services
        .json(
            ctx,
            "ecr",
            "AwsEmulatedEcr.ResolveImage",
            &json!({"ImageUri":uri,"Architecture":"amd64"}),
        )
        .await
        .map_err(|error| {
            if error.status.is_server_error() {
                error
            } else {
                invalid(&format!(
                    "ECR image could not be resolved: {}",
                    error.message
                ))
            }
        })?;
    let prefix = format!(
        "arn:{}:ecr:{}:{}:repository/",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    if image["Owner"] != "ecr"
        || image["ImageUri"] != uri
        || image["Architecture"] != "amd64"
        || !image["RepositoryArn"]
            .as_str()
            .is_some_and(|v| v.starts_with(&prefix))
        || !image["Repository"].as_i64().is_some_and(|v| v > 0)
    {
        return Err(Error::internal("Invalid discovered ECR image"));
    }
    Ok(Some((validate(image)?, revision)))
}

pub(super) fn configure(input: &Value, config: &mut Value) -> Result<(), Error> {
    if input.get("Runtime").is_some()
        || input.get("Handler").is_some()
        || input
            .get("Layers")
            .is_some_and(|v| v.as_array().is_none_or(|a| !a.is_empty()))
    {
        return Err(invalid(
            "Image functions cannot specify Runtime, Handler or Layers",
        ));
    }
    config.as_object_mut().expect("config").remove("Layers");
    if let Some(value) = input.get("ImageConfig") {
        let fields = value
            .as_object()
            .ok_or_else(|| invalid("ImageConfig must be an object"))?;
        if fields.keys().any(|field| {
            !matches!(
                field.as_str(),
                "EntryPoint" | "Command" | "WorkingDirectory"
            )
        }) {
            return Err(invalid("Unknown ImageConfig field"));
        }
        for field in ["EntryPoint", "Command"] {
            if let Some(value) = value.get(field) {
                let values = value
                    .as_array()
                    .filter(|a| a.len() <= 1500)
                    .ok_or_else(|| {
                        invalid("Image commands must be arrays of at most 1500 strings")
                    })?;
                if values
                    .iter()
                    .any(|v| v.as_str().is_none_or(|s| s.contains('\0')))
                {
                    return Err(invalid("Invalid image command argument"));
                }
            }
        }
        if value.get("WorkingDirectory").is_some_and(|v| {
            v.as_str().is_none_or(|s| {
                s.len() > 1000 || s.contains('\0') || (!s.is_empty() && !s.starts_with('/'))
            })
        }) {
            return Err(invalid("Image working directory must be an absolute path"));
        }
        config["ImageConfigResponse"] = json!({"ImageConfig":value});
    }
    Ok(())
}

pub(super) fn command(image: &Value, config: &Value) -> Result<(String, Vec<String>), Error> {
    let overrides = &config["ImageConfigResponse"]["ImageConfig"];
    let defaults = &image["ImageConfiguration"]["config"];
    let values = |overridden: &Value, default: &Value| -> Result<Vec<String>, Error> {
        let value = if overridden.is_null() {
            default
        } else {
            overridden
        };
        if value.is_null() {
            return Ok(vec![]);
        }
        value
            .as_array()
            .ok_or_else(|| invalid("Invalid image entry point or command"))?
            .iter()
            .map(|v| {
                v.as_str()
                    .filter(|s| !s.contains('\0'))
                    .map(str::to_owned)
                    .ok_or_else(|| invalid("Invalid image command argument"))
            })
            .collect()
    };
    let mut entry = values(&overrides["EntryPoint"], &defaults["Entrypoint"])?;
    let executable = if entry.is_empty() {
        String::new()
    } else {
        entry.remove(0)
    };
    entry.extend(values(&overrides["Command"], &defaults["Cmd"])?);
    if executable.is_empty() && entry.is_empty() {
        return Err(invalid("Image does not define an entry point or command"));
    }
    Ok((executable, entry))
}

pub(super) async fn load(
    docker: &std::path::Path,
    store: &Store,
    image: &Value,
    owner: &str,
    cache: &tokio::sync::Mutex<std::collections::BTreeMap<String, String>>,
    #[cfg(feature = "discovery")] services: Option<&crate::discovery::Discovery>,
) -> Result<String, Error> {
    #[cfg(any(feature = "ecr", feature = "discovery"))]
    {
        crate::container_image::load_image(
            &docker.to_path_buf().into(),
            store,
            image,
            &format!("aws-emulated-lambda-{owner}"),
            cache,
            #[cfg(feature = "discovery")]
            services,
        )
        .await
    }
    #[cfg(not(any(feature = "ecr", feature = "discovery")))]
    {
        let _ = (docker, store, image, owner, cache);
        Err(Error::unsupported(
            "Lambda image execution requires the ecr feature",
        ))
    }
}

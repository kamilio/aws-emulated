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
    #[cfg(not(feature = "ecr"))]
    {
        let _ = (db, ctx, uri);
        Err(Error::unsupported(
            "Lambda image deployment requires the ecr feature",
        ))
    }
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
) -> Result<String, Error> {
    #[cfg(feature = "ecr")]
    {
        crate::container_image::load_image(
            docker,
            store,
            image,
            &format!("aws-emulated-lambda-{owner}"),
            cache,
            #[cfg(feature = "discovery")]
            None,
        )
        .await
    }
    #[cfg(not(feature = "ecr"))]
    {
        let _ = (docker, store, image, owner, cache);
        Err(Error::unsupported(
            "Lambda image execution requires the ecr feature",
        ))
    }
}

use super::*;

pub(super) fn resolve(db: &Connection, ctx: &Context, uri: &str) -> Result<Vec<u8>, Error> {
    #[cfg(feature = "ecr")]
    {
        let image = crate::ecr::deployment(db, ctx, uri).map_err(|error| {
            if error.status.is_server_error() {
                error
            } else {
                invalid(&format!(
                    "ECR image could not be resolved: {}",
                    error.message
                ))
            }
        })?;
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

#[cfg(feature = "ecr")]
async fn archive(
    store: &Store,
    image: &Value,
    tag: &str,
    mut stdin: tokio::process::ChildStdin,
) -> Result<(), Error> {
    use tokio::io::AsyncWriteExt;
    fn header(name: &str, size: u64) -> Result<[u8; 512], Error> {
        let mut header = tar::Header::new_gnu();
        header
            .set_path(name)
            .map_err(|e| Error::internal(e.to_string()))?;
        header.set_size(size);
        header.set_mode(0o644);
        header.set_uid(0);
        header.set_gid(0);
        header.set_mtime(0);
        header.set_cksum();
        Ok(*header.as_bytes())
    }
    let io = |e: std::io::Error| Error::internal(format!("Image transfer failed: {e}"));
    let manifest: Value = serde_json::from_str(required(image, "Manifest")?)?;
    let config = required(&manifest["config"], "digest")?;
    let layers = manifest["layers"]
        .as_array()
        .ok_or_else(|| invalid("Missing image layers"))?;
    let path = |digest: &str| format!("blobs/sha256/{}", digest.trim_start_matches("sha256:"));
    let docker_manifest = serde_json::to_vec(
        &json!([{"Config":path(config),"RepoTags":[tag],"Layers":layers.iter().map(|v|path(v["digest"].as_str().expect("layer digest"))).collect::<Vec<_>>()}]),
    )?;
    stdin
        .write_all(&header("manifest.json", docker_manifest.len() as u64)?)
        .await
        .map_err(io)?;
    stdin.write_all(&docker_manifest).await.map_err(io)?;
    stdin
        .write_all(&[0; 512][..(512 - docker_manifest.len() % 512) % 512])
        .await
        .map_err(io)?;
    let repository = image["Repository"]
        .as_i64()
        .ok_or_else(|| invalid("Missing image repository"))?;
    let mut copied = std::collections::BTreeSet::new();
    for descriptor in std::iter::once(&manifest["config"]).chain(layers.iter()) {
        let digest = required(descriptor, "digest")?;
        if !copied.insert(digest) {
            continue;
        }
        let length = descriptor["size"]
            .as_u64()
            .ok_or_else(|| invalid("Invalid image layer size"))?;
        stdin
            .write_all(&header(&path(digest), length)?)
            .await
            .map_err(io)?;
        let mut offset = 0;
        while offset < length {
            let bytes = crate::ecr::deployment_chunk(store, repository, digest, offset as i64)?;
            if bytes.is_empty() || offset + bytes.len() as u64 > length {
                return Err(invalid("Image layer bytes do not match the manifest"));
            }
            offset += bytes.len() as u64;
            stdin.write_all(&bytes).await.map_err(io)?;
        }
        stdin
            .write_all(&[0; 512][..((512 - length % 512) % 512) as usize])
            .await
            .map_err(io)?;
    }
    stdin.write_all(&[0; 1024]).await.map_err(io)?;
    stdin.shutdown().await.map_err(io)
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
        use std::process::Stdio;
        use tokio::process::Command;
        let available: bool = store.lock()?.query_row(
            "SELECT EXISTS(SELECT 1 FROM ecr_images WHERE repository=?1 AND digest=?2)",
            params![image["Repository"].as_i64(), required(image, "Digest")?],
            |r| r.get(0),
        )?;
        if !available {
            return Err(invalid("The deployed ECR image is no longer available"));
        }
        let tag = format!(
            "aws-emulated-lambda-{owner}:{}",
            required(image, "Digest")?.trim_start_matches("sha256:")
        );
        let mut cache = cache.lock().await;
        let transfer = async {
            let inspect = Command::new(docker)
                .args(["image", "inspect", "--format", "{{.Id}}", &tag])
                .kill_on_drop(true)
                .output()
                .await
                .map_err(|e| Error::internal(format!("Unable to inspect cached image: {e}")))?;
            if inspect.status.success()
                && let Some(expected) = cache.get(&tag)
            {
                if String::from_utf8_lossy(&inspect.stdout).trim() != expected {
                    return Err(Error::internal(
                        "Owned Lambda image tag points to an unexpected image",
                    ));
                }
                return Ok(tag);
            }
            let mut child = Command::new(docker)
                .arg("load")
                .kill_on_drop(true)
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .map_err(|e| Error::internal(format!("Unable to load image: {e}")))?;
            let stdin = child.stdin.take().expect("piped stdin");
            let write = archive(store, image, &tag, stdin);
            let wait = async {
                child
                    .wait_with_output()
                    .await
                    .map_err(|e| Error::internal(format!("Image load failed: {e}")))
            };
            let (_, output) = tokio::try_join!(write, wait)?;
            if !output.status.success() {
                return Err(Error::internal(format!(
                    "Docker image load failed: {}",
                    String::from_utf8_lossy(&output.stderr)
                        .chars()
                        .take(2048)
                        .collect::<String>()
                )));
            }
            // Docker's classic store reports a config digest; its containerd store reports
            // a manifest/index digest. Record the identity returned by this successful load.
            let inspect = Command::new(docker)
                .args(["image", "inspect", "--format", "{{.Id}}", &tag])
                .kill_on_drop(true)
                .output()
                .await
                .map_err(|e| Error::internal(format!("Unable to inspect loaded image: {e}")))?;
            let id = String::from_utf8_lossy(&inspect.stdout).trim().to_owned();
            if !inspect.status.success() || !id.starts_with("sha256:") {
                return Err(Error::internal("Docker did not retain the loaded image"));
            }
            cache.insert(tag.clone(), id);
            Ok(tag)
        };
        tokio::time::timeout(std::time::Duration::from_secs(300), transfer)
            .await
            .map_err(|_| Error::internal("Docker image load timed out"))?
    }
    #[cfg(not(feature = "ecr"))]
    {
        let _ = (docker, store, image, owner, cache);
        Err(Error::unsupported(
            "Lambda image execution requires the ecr feature",
        ))
    }
}

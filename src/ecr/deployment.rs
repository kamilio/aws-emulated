//! Resolve local ECR images for service execution without registry network access.
use super::*;

pub(crate) fn deployment(
    db: &Connection,
    ctx: &Context,
    uri: &str,
    platform: Option<&str>,
) -> Result<Value, Error> {
    let url =
        url::Url::parse(&format!("http://{uri}")).map_err(|_| invalid("Invalid image URI"))?;
    if url.query().is_some()
        || url.fragment().is_some()
        || !url.username().is_empty()
        || url.password().is_some()
    {
        return Err(invalid("Invalid image URI"));
    }
    let aws_host = format!(
        "{}.dkr.ecr.{}.{}",
        ctx.account,
        ctx.region,
        if ctx.partition() == "aws-cn" {
            "amazonaws.com.cn"
        } else {
            "amazonaws.com"
        }
    );
    let path = url.path().trim_start_matches('/');
    let path = if url.host_str() == Some(&aws_host) && url.port().is_none() {
        path
    } else {
        let local =
            url::Url::parse(&ctx.endpoint).map_err(|_| invalid("Invalid local endpoint"))?;
        if url.host_str() != local.host_str()
            || url.port().or(local.port_or_known_default()) != local.port_or_known_default()
        {
            return Err(invalid(
                "Image must refer to the local ECR registry in the workload account and region",
            ));
        }
        path.strip_prefix(&format!("{}/{}/", ctx.account, ctx.region))
            .ok_or_else(|| invalid("Image must belong to the workload account and region"))?
    };
    let (name, reference) = if let Some((name, digest)) = path.rsplit_once('@') {
        if !valid_digest(digest) {
            return Err(invalid("Invalid image digest"));
        }
        (name, digest)
    } else {
        path.rsplit_once(':').unwrap_or((path, "latest"))
    };
    if !repository_name(name) {
        return Err(invalid("Invalid image repository"));
    }
    let (id, _) = repository(db, ctx, name)?;
    let (mut digest, mut media, mut manifest) = images::read(db, id, reference)?;
    let source_digest = digest.clone();
    for depth in 0..=8 {
        if matches!(
            media.as_str(),
            "application/vnd.docker.distribution.manifest.v2+json"
                | "application/vnd.oci.image.manifest.v1+json"
        ) {
            break;
        }
        let platform =
            platform.ok_or_else(|| invalid("Lambda requires a single-platform image manifest"))?;
        if depth == 8 {
            return Err(invalid("Image index nesting exceeds eight levels"));
        }
        let index: Value = serde_json::from_str(&manifest)?;
        let selected = index["manifests"]
            .as_array()
            .and_then(|entries| {
                entries.iter().find(|entry| {
                    entry["platform"]["os"] == "linux"
                        && entry["platform"]["architecture"] == platform
                })
            })
            .ok_or_else(|| invalid(format!("Image index does not contain linux/{platform}")))?;
        (digest, media, manifest) = images::read(db, id, required(selected, "digest")?)?;
    }
    let document: Value = serde_json::from_str(&manifest)?;
    let config_digest = required(&document["config"], "digest")?;
    let length = blobs::length(db, id, config_digest)?
        .ok_or_else(|| invalid("Image configuration is missing"))?;
    if length > 4 * 1024 * 1024 {
        return Err(invalid("Image configuration exceeds 4 MiB"));
    }
    let mut bytes = Vec::with_capacity(length as usize);
    let mut stmt = db.prepare(
        "SELECT data FROM ecr_blob_chunks WHERE repository=?1 AND digest=?2 ORDER BY offset",
    )?;
    for row in stmt.query_map(params![id, config_digest], |r| r.get::<_, Vec<u8>>(0))? {
        bytes.extend(row?);
    }
    let config: Value =
        serde_json::from_slice(&bytes).map_err(|_| invalid("Invalid image configuration JSON"))?;
    if let Some(platform) = platform
        && (config["os"] != "linux" || config["architecture"] != platform)
    {
        return Err(invalid(format!("Image must target linux/{platform}")));
    }
    let layers = document["layers"]
        .as_array()
        .expect("validated image layers");
    if config["rootfs"]["type"] != "layers"
        || config["rootfs"]["diff_ids"]
            .as_array()
            .is_none_or(|ids| ids.len() != layers.len())
    {
        return Err(invalid("Image root filesystem does not match its layers"));
    }
    for layer in layers {
        if !matches!(
            layer["mediaType"].as_str(),
            Some(
                "application/vnd.docker.image.rootfs.diff.tar.gzip"
                    | "application/vnd.oci.image.layer.v1.tar+gzip"
                    | "application/vnd.oci.image.layer.v1.tar"
            )
        ) {
            return Err(invalid(
                "Local container execution supports gzip or uncompressed image layers",
            ));
        }
    }
    let size: i64 = db.query_row(
        "SELECT size FROM ecr_images WHERE repository=?1 AND digest=?2",
        params![id, digest],
        |r| r.get(0),
    )?;
    let base = uri.rsplit_once('@').map_or(uri, |(base, _)| base);
    let base = if reference.starts_with("sha256:") {
        base
    } else {
        base.rsplit_once(':')
            .filter(|(_, tag)| !tag.contains('/'))
            .map_or(base, |(base, _)| base)
    };
    Ok(
        json!({"ImageUri":uri,"ResolvedImageUri":format!("{base}@{source_digest}"),"Repository":id,"Digest":digest,"SourceDigest":source_digest,"Manifest":manifest,"ImageConfiguration":config,"Size":size}),
    )
}

pub(crate) fn deployment_chunk(
    store: &Store,
    repository: i64,
    digest: &str,
    offset: i64,
) -> Result<Vec<u8>, Error> {
    store
        .lock()?
        .query_row(
            "SELECT data FROM ecr_blob_chunks WHERE repository=?1 AND digest=?2 AND offset=?3",
            params![repository, digest, offset],
            |r| r.get(0),
        )
        .optional()?
        .ok_or_else(|| {
            Error::new(
                "ImageNotFoundException",
                "ECR image layer is no longer available",
            )
        })
}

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
            let bytes = deployment_chunk(store, repository, digest, offset as i64)?;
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

pub(crate) async fn load_image(
    docker: &std::path::Path,
    store: &Store,
    image: &Value,
    namespace: &str,
    cache: &tokio::sync::Mutex<std::collections::BTreeMap<String, String>>,
) -> Result<String, Error> {
    use std::process::Stdio;
    use tokio::process::Command;
    let available: bool = store.lock()?.query_row(
            "SELECT EXISTS(SELECT 1 FROM ecr_images WHERE repository=?1 AND digest=?2) AND EXISTS(SELECT 1 FROM ecr_images WHERE repository=?1 AND digest=?3)",
            params![image["Repository"].as_i64(), required(image, "Digest")?,image["SourceDigest"].as_str().unwrap_or(required(image,"Digest")?)],
            |r| r.get(0),
        )?;
    if !available {
        return Err(invalid("The deployed ECR image is no longer available"));
    }
    let tag = format!(
        "{namespace}:{}",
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
                    "Owned container image tag points to an unexpected image",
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

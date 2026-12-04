//! Stream pinned container images into the native runtime without registry trust changes.
#[cfg(feature = "discovery")]
use crate::{Context, discovery::Discovery};
use crate::{Error, Store};
#[cfg(feature = "ecr")]
use rusqlite::params;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

#[cfg(all(feature = "lambda", target_os = "linux"))]
pub(crate) mod filesystem;

fn invalid(message: impl Into<String>) -> Error {
    Error::new("InvalidParameterException", message)
}
fn required<'a>(input: &'a Value, field: &str) -> Result<&'a str, Error> {
    input[field]
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| invalid(format!("{field} is required")))
}
fn digest(input: &Value, field: &str) -> Result<String, Error> {
    let value = required(input, field)?;
    if !value.strip_prefix("sha256:").is_some_and(|s| {
        s.len() == 64
            && s.bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    }) {
        return Err(invalid("Invalid image digest"));
    }
    Ok(value.into())
}

#[cfg(feature = "discovery")]
pub(crate) async fn ecr(
    services: Option<&Discovery>,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let services = services.ok_or_else(|| {
        Error::new(
            "TaskImageModuleUnavailable",
            "Independent ECR images require service discovery",
        )
    })?;
    services
        .json(ctx, "ecr", &format!("AwsEmulatedEcr.{action}"), input)
        .await
        .map_err(|mut error| {
            if error.status.is_server_error() || error.code == "ServiceDisabled" {
                error.code = "TaskImageStateUnavailable".into();
            }
            error
        })
}

#[cfg(feature = "discovery")]
fn context(image: &Value) -> Result<Context, Error> {
    let parts: Vec<_> = required(image, "RepositoryArn")?.splitn(6, ':').collect();
    if parts.len() != 6
        || parts[0] != "arn"
        || parts[2] != "ecr"
        || !parts[5].starts_with("repository/")
    {
        return Err(invalid("Invalid image repository ARN"));
    }
    let ctx = Context {
        account: parts[4].into(),
        region: parts[3].into(),
        endpoint: String::new(),
        access_key: String::new(),
        identity: None,
    };
    if parts[1] != ctx.partition() {
        return Err(invalid("Invalid image repository partition"));
    }
    Ok(ctx)
}
#[cfg(feature = "discovery")]
fn request(image: &Value) -> Value {
    json!({"Repository":image["Repository"],"RepositoryArn":image["RepositoryArn"],"Digest":image["Digest"],"SourceDigest":image["SourceDigest"]})
}

async fn available(
    store: &Store,
    image: &Value,
    #[cfg(feature = "discovery")] services: Option<&Discovery>,
) -> Result<(), Error> {
    if image["Owner"] == "ecr" {
        #[cfg(feature = "discovery")]
        {
            ecr(services, &context(image)?, "ValidateImage", &request(image)).await?;
            return Ok(());
        }
        #[cfg(not(feature = "discovery"))]
        return Err(Error::new(
            "TaskImageModuleUnavailable",
            "Independent ECR images require service discovery",
        ));
    }
    #[cfg(feature = "ecr")]
    {
        let available:bool=store.lock()?.query_row("SELECT EXISTS(SELECT 1 FROM ecr_images WHERE repository=?1 AND digest=?2) AND EXISTS(SELECT 1 FROM ecr_images WHERE repository=?1 AND digest=?3)",params![image["Repository"].as_i64(),required(image,"Digest")?,image["SourceDigest"].as_str().unwrap_or(required(image,"Digest")?)],|r|r.get(0))?;
        if available {
            Ok(())
        } else {
            Err(invalid("The deployed ECR image is no longer available"))
        }
    }
    #[cfg(not(feature = "ecr"))]
    {
        let _ = store;
        Err(Error::new(
            "TaskImageModuleUnavailable",
            "Local image startup requires the ECR module",
        ))
    }
}
async fn chunk(
    store: &Store,
    image: &Value,
    digest: &str,
    offset: i64,
    #[cfg(feature = "discovery")] services: Option<&Discovery>,
) -> Result<Vec<u8>, Error> {
    if image["Owner"] == "ecr" {
        #[cfg(feature = "discovery")]
        {
            use base64::{Engine, engine::general_purpose::STANDARD};
            let mut input = request(image);
            input["LayerDigest"] = json!(digest);
            input["Offset"] = json!(offset);
            let result = ecr(services, &context(image)?, "ReadImageChunk", &input).await?;
            if result["Offset"] != offset {
                return Err(invalid("ECR returned another image offset"));
            }
            let data = STANDARD
                .decode(required(&result, "Data")?)
                .map_err(|_| invalid("Invalid ECR image data"))?;
            if data.len() > 1024 * 1024 {
                return Err(invalid("ECR image chunk exceeds 1 MiB"));
            }
            return Ok(data);
        }
        #[cfg(not(feature = "discovery"))]
        return Err(Error::new(
            "TaskImageModuleUnavailable",
            "Independent ECR images require service discovery",
        ));
    }
    #[cfg(feature = "ecr")]
    {
        crate::ecr::deployment_chunk(
            store,
            image["Repository"]
                .as_i64()
                .ok_or_else(|| invalid("Missing image repository"))?,
            digest,
            offset,
        )
    }
    #[cfg(not(feature = "ecr"))]
    {
        let _ = (store, digest, offset);
        Err(Error::new(
            "TaskImageModuleUnavailable",
            "Local image startup requires the ECR module",
        ))
    }
}

pub(crate) async fn archive(
    store: &Store,
    image: &Value,
    tag: &str,
    mut stdin: impl tokio::io::AsyncWrite + Unpin,
    #[cfg(feature = "discovery")] services: Option<&Discovery>,
) -> Result<(), Error> {
    use tokio::io::AsyncWriteExt;
    available(store, image, #[cfg(feature = "discovery")] services).await?;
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
    let raw = required(image, "Manifest")?;
    if format!("sha256:{:x}", Sha256::digest(raw.as_bytes())) != digest(image, "Digest")? {
        return Err(invalid("Image manifest digest mismatch"));
    }
    let manifest: Value = serde_json::from_str(raw)?;
    let config = digest(&manifest["config"], "digest")?;
    let layers = manifest["layers"]
        .as_array()
        .ok_or_else(|| invalid("Missing image layers"))?;
    for descriptor in std::iter::once(&manifest["config"]).chain(layers.iter()) {
        digest(descriptor, "digest")?;
        if descriptor["size"]
            .as_u64()
            .is_none_or(|size| size > 10 * 1024 * 1024 * 1024)
        {
            return Err(invalid("Invalid image layer size"));
        }
    }
    let path = |digest: &str| format!("blobs/sha256/{}", digest.trim_start_matches("sha256:"));
    let docker_manifest = serde_json::to_vec(
        &json!([{"Config":path(&config),"RepoTags":[tag],"Layers":layers.iter().map(|v|path(v["digest"].as_str().expect("layer digest"))).collect::<Vec<_>>()}]),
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
    let mut copied = std::collections::BTreeSet::new();
    for descriptor in std::iter::once(&manifest["config"]).chain(layers.iter()) {
        let digest = digest(descriptor, "digest")?;
        if !copied.insert(digest.clone()) {
            continue;
        }
        let length = descriptor["size"]
            .as_u64()
            .ok_or_else(|| invalid("Invalid image layer size"))?;
        stdin
            .write_all(&header(&path(&digest), length)?)
            .await
            .map_err(io)?;
        let mut offset = 0;
        let mut hash = Sha256::new();
        while offset < length {
            let bytes = chunk(
                store,
                image,
                &digest,
                offset as i64,
                #[cfg(feature = "discovery")]
                services,
            )
            .await?;
            hash.update(&bytes);
            if bytes.is_empty() || offset + bytes.len() as u64 > length {
                return Err(invalid("Image layer bytes do not match the manifest"));
            }
            offset += bytes.len() as u64;
            stdin.write_all(&bytes).await.map_err(io)?;
        }
        if format!("sha256:{:x}", hash.finalize()) != digest {
            return Err(invalid("Image layer digest mismatch"));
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
    docker: &crate::docker::Engine,
    store: &Store,
    image: &Value,
    namespace: &str,
    cache: &tokio::sync::Mutex<std::collections::BTreeMap<String, String>>,
    #[cfg(feature = "discovery")] services: Option<&Discovery>,
) -> Result<String, Error> {
    use std::process::Stdio;
    available(store, image, #[cfg(feature = "discovery")] services).await?;
    let tag = format!(
        "{namespace}:{}",
        required(image, "Digest")?.trim_start_matches("sha256:")
    );
    let mut cache = cache.lock().await;
    let transfer = async {
        let inspect = docker.command(&["image", "inspect", "--format", "{{.Id}}", &tag])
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
        let mut child = docker.command(&["load"])
            .kill_on_drop(true)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|e| Error::internal(format!("Unable to load image: {e}")))?;
        let stdin = child.stdin.take().expect("piped stdin");
        let write = archive(
            store,
            image,
            &tag,
            stdin,
            #[cfg(feature = "discovery")]
            services,
        );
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
        // a manifest/index digest. Podman reports its config digest without the algorithm
        // prefix. Preserve the runtime identity for subsequent cached-tag checks.
        let inspect = docker.command(&["image", "inspect", "--format", "{{.Id}}", &tag])
            .kill_on_drop(true)
            .output()
            .await
            .map_err(|e| Error::internal(format!("Unable to inspect loaded image: {e}")))?;
        let id = String::from_utf8_lossy(&inspect.stdout).trim().to_owned();
        let hash = id.strip_prefix("sha256:").unwrap_or(&id);
        if !inspect.status.success()
            || hash.len() != 64
            || !hash
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(Error::internal(
                "Container runtime did not retain the loaded image",
            ));
        }
        cache.insert(tag.clone(), id);
        Ok(tag)
    };
    tokio::time::timeout(std::time::Duration::from_secs(300), transfer)
        .await
        .map_err(|_| Error::internal("Docker image load timed out"))?
}

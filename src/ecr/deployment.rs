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
    settings::record_pull(db, ctx, id, &source_digest)?;
    if digest != source_digest { settings::record_pull(db, ctx, id, &digest)?; }
    Ok(
        json!({"ImageUri":uri,"ResolvedImageUri":format!("{base}@{source_digest}"),"Repository":id,"Digest":digest,"SourceDigest":source_digest,"Manifest":manifest,"ImageConfiguration":config,"Size":size}),
    )
}

#[cfg(any(feature = "ecs", feature = "lambda"))]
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

/// Scoped immutable image reads for separately running workload services.
pub fn workload(store: &Store, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    let db = store.lock()?;
    if action == "ResolveImage" {
        let architecture = required(input, "Architecture")?;
        if !matches!(architecture, "amd64" | "arm64") {
            return Err(invalid("Invalid image architecture"));
        }
        let mut image = deployment(&db, ctx, required(input, "ImageUri")?, Some(architecture))?;
        let document: String = db.query_row(
            "SELECT document FROM ecr_repositories WHERE id=?1",
            [image["Repository"].as_i64()],
            |r| r.get(0),
        )?;
        image["RepositoryArn"] = serde_json::from_str::<Value>(&document)?["repositoryArn"].clone();
        image["Architecture"] = json!(architecture);
        image["Owner"] = json!("ecr");
        return Ok(image);
    }
    if !matches!(action, "ValidateImage" | "ReadImageChunk") {
        return Err(Error::unsupported(action));
    }
    let arn = required(input, "RepositoryArn")?;
    let prefix = format!(
        "arn:{}:ecr:{}:{}:repository/",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    let name = arn
        .strip_prefix(&prefix)
        .filter(|s| repository_name(s))
        .ok_or_else(|| {
            invalid("Image repository must belong to the caller account, region and partition")
        })?;
    let (id, _) = repository(&db, ctx, name)?;
    if input["Repository"].as_i64() != Some(id) {
        return Err(invalid("The image repository was replaced"));
    }
    let selected = required(input, "Digest")?;
    let source = required(input, "SourceDigest")?;
    if !valid_digest(selected) || !valid_digest(source) {
        return Err(invalid("Invalid image digest"));
    }
    images::read(&db, id, source)?;
    let (_, _, raw) = images::read(&db, id, selected)?;
    if action == "ValidateImage" {
        return Ok(json!({}));
    }
    let manifest: Value = serde_json::from_str(&raw)?;
    let digest = required(input, "LayerDigest")?;
    let descriptor = std::iter::once(&manifest["config"])
        .chain(manifest["layers"].as_array().into_iter().flatten())
        .find(|v| v["digest"] == digest)
        .ok_or_else(|| invalid("Layer does not belong to the pinned image"))?;
    let offset = input["Offset"]
        .as_i64()
        .filter(|v| *v >= 0 && (*v as u64) < descriptor["size"].as_u64().unwrap_or(0))
        .ok_or_else(|| invalid("Invalid image layer offset"))?;
    let bytes: Vec<u8> = db
        .query_row(
            "SELECT data FROM ecr_blob_chunks WHERE repository=?1 AND digest=?2 AND offset=?3",
            params![id, digest, offset],
            |r| r.get(0),
        )
        .optional()?
        .ok_or_else(|| {
            Error::new(
                "ImageNotFoundException",
                "ECR image layer is no longer available",
            )
        })?;
    Ok(json!({"Offset":offset,"Data":STANDARD.encode(bytes)}))
}

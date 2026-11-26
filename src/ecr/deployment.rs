//! Resolve local ECR images for service execution without registry network access.
use super::*;

pub(crate) fn deployment(db: &Connection, ctx: &Context, uri: &str) -> Result<Value, Error> {
    let url =
        url::Url::parse(&format!("http://{uri}")).map_err(|_| invalid("Invalid image URI"))?;
    if url.query().is_some()
        || url.fragment().is_some()
        || !url.username().is_empty()
        || url.password().is_some()
    {
        return Err(invalid("Invalid image URI"));
    }
    let local = url::Url::parse(&ctx.endpoint).map_err(|_| invalid("Invalid local endpoint"))?;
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
    let path = if url.host_str() == local.host_str()
        && url.port().or(local.port_or_known_default()) == local.port_or_known_default()
    {
        path.strip_prefix(&format!("{}/{}/", ctx.account, ctx.region))
            .ok_or_else(|| invalid("Image must belong to the function account and region"))?
    } else if url.host_str() == Some(&aws_host) && url.port().is_none() {
        path
    } else {
        return Err(invalid(
            "Image must refer to the local ECR registry in the function account and region",
        ));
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
    let (digest, media, manifest) = images::read(db, id, reference)?;
    if !matches!(
        media.as_str(),
        "application/vnd.docker.distribution.manifest.v2+json"
            | "application/vnd.oci.image.manifest.v1+json"
    ) {
        return Err(invalid("Lambda requires a single-platform image manifest"));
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
            return Err(invalid("Lambda supports gzip or uncompressed image layers"));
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
        json!({"ImageUri":uri,"ResolvedImageUri":format!("{base}@{digest}"),"Repository":id,"Digest":digest,"Manifest":manifest,"ImageConfiguration":config,"Size":size}),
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

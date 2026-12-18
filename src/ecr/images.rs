use super::*;

const MANIFEST: &str = "application/vnd.docker.distribution.manifest.v2+json";
const LIST: &str = "application/vnd.docker.distribution.manifest.list.v2+json";
const OCI: &str = "application/vnd.oci.image.manifest.v1+json";
const INDEX: &str = "application/vnd.oci.image.index.v1+json";

pub(super) fn tag(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value.bytes().enumerate().all(|(i, c)| {
            c.is_ascii_alphanumeric() || c == b'_' || (i > 0 && matches!(c, b'.' | b'-'))
        })
}
pub(super) fn wildcard(pattern: &str, value: &str) -> bool {
    let pattern = format!(
        "^{}$",
        pattern
            .split('*')
            .map(regex::escape)
            .collect::<Vec<_>>()
            .join(".*")
    );
    regex::Regex::new(&pattern).is_ok_and(|p| p.is_match(value))
}
pub(super) fn immutable(repository: &Value, name: &str) -> bool {
    let mode = repository["imageTagMutability"]
        .as_str()
        .unwrap_or("MUTABLE");
    let excluded = repository["imageTagMutabilityExclusionFilters"]
        .as_array()
        .is_some_and(|filters| {
            filters.iter().any(|filter| {
                filter["filter"]
                    .as_str()
                    .is_some_and(|pattern| wildcard(pattern, name))
            })
        });
    mode.starts_with("IMMUTABLE") != excluded
}
pub(super) fn resolve(db: &Connection, repository: i64, reference: &str) -> Result<String, Error> {
    let found: Option<String> = if valid_digest(reference) {
        db.query_row(
            "SELECT digest FROM ecr_images WHERE repository=?1 AND digest=?2",
            params![repository, reference],
            |r| r.get(0),
        )
        .optional()?
    } else {
        db.query_row(
            "SELECT digest FROM ecr_image_tags WHERE repository=?1 AND tag=?2",
            params![repository, reference],
            |r| r.get(0),
        )
        .optional()?
    };
    found.ok_or_else(|| Error::new("ImageNotFoundException", "Image does not exist"))
}
pub(super) fn image_id(db: &Connection, repository: i64, value: &Value) -> Result<String, Error> {
    let digest = value
        .get("imageDigest")
        .map(|_| required(value, "imageDigest"))
        .transpose()?;
    let tag = value
        .get("imageTag")
        .map(|_| required(value, "imageTag"))
        .transpose()?;
    let reference = digest
        .or(tag)
        .ok_or_else(|| invalid("An imageDigest or imageTag is required"))?;
    let resolved = resolve(db, repository, reference)?;
    if let Some(tag) = tag
        && resolve(db, repository, tag)? != resolved
    {
        return Err(Error::new(
            "ImageNotFoundException",
            "Image tag and digest do not identify the same image",
        ));
    }
    Ok(resolved)
}
pub(super) fn archived(db: &Connection, repository: i64, digest: &str) -> Result<bool, Error> {
    Ok(db.query_row("SELECT EXISTS(SELECT 1 FROM ecr_storage WHERE repository=?1 AND digest=?2 AND activated IS NULL)",params![repository,digest],|r|r.get(0))?)
}

pub(super) fn transition(
    db: &Connection,
    repository: i64,
    digest: &str,
    target: &str,
) -> Result<(), Error> {
    if !matches!(target, "STANDARD" | "ARCHIVE") {
        return Err(invalid("Invalid targetStorageClass"));
    }
    if archived(db, repository, digest)? == (target == "ARCHIVE") {
        return Err(Error::new(
            "ImageStorageClassUpdateNotSupportedException",
            "Image is already in the requested storage class",
        ));
    }
    if target == "ARCHIVE" {
        let referenced:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM ecr_images i,json_each(json_extract(i.manifest,'$.manifests')) refs
          WHERE i.repository=?1 AND json_extract(i.manifest,'$.manifests') IS NOT NULL AND json_extract(refs.value,'$.digest')=?2 AND NOT EXISTS(
          SELECT 1 FROM ecr_storage s WHERE s.repository=i.repository AND s.digest=i.digest AND s.activated IS NULL))",
          params![repository,digest],|r|r.get(0))?;
        if referenced {
            return Err(Error::new(
                "ImageStorageClassUpdateNotSupportedException",
                "Image is referenced by an active manifest index",
            ));
        }
        archive(db, repository, digest)?;
    } else {
        db.execute(
            "UPDATE ecr_storage SET activated=?3 WHERE repository=?1 AND digest=?2",
            params![repository, digest, now()],
        )?;
    }
    Ok(())
}

fn schedule_artifacts(db: &Connection, repository: i64, digest: &str) -> Result<(), Error> {
    db.execute(
        "INSERT INTO ecr_pending_artifacts(repository,digest,subject,due)
         SELECT repository,digest,?2,?3 FROM ecr_images
         WHERE repository=?1 AND json_extract(manifest,'$.subject.digest')=?2
         AND EXISTS(SELECT 1 FROM ecr_images WHERE repository=?1 AND digest=?2)
         ON CONFLICT(repository,digest) DO UPDATE SET due=excluded.due",
        params![repository,digest,now()],
    )?;
    Ok(())
}

pub(super) fn archive(db: &Connection, repository: i64, digest: &str) -> Result<(), Error> {
    schedule_artifacts(db, repository, digest)?;
    db.execute("INSERT INTO ecr_storage(repository,digest,archived) VALUES(?1,?2,?3) ON CONFLICT(repository,digest) DO UPDATE SET archived=excluded.archived,activated=NULL",params![repository,digest,now()])?;
    Ok(())
}

pub(super) fn read(
    db: &Connection,
    repository: i64,
    reference: &str,
) -> Result<(String, String, String), Error> {
    let digest = resolve(db, repository, reference)?;
    if archived(db, repository, &digest)? {
        return Err(Error::new(
            "ImageInaccessible",
            "Restore the archived image before pulling it",
        ));
    }
    let (media, manifest): (String, String) = db.query_row(
        "SELECT media_type,manifest FROM ecr_images WHERE repository=?1 AND digest=?2",
        params![repository, digest],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    Ok((digest, media, manifest))
}
pub(super) fn put(
    db: &Connection,
    id: i64,
    repository: &Value,
    manifest: &str,
    media: Option<&str>,
    image_tag: Option<&str>,
    expected: Option<&str>,
) -> Result<(String, String, bool), Error> {
    if manifest.len() > 4 * 1024 * 1024 {
        return Err(invalid("Image manifest exceeds 4 MiB"));
    }
    let document: Value =
        serde_json::from_str(manifest).map_err(|_| invalid("Invalid image manifest JSON"))?;
    if document["schemaVersion"] != 2 {
        return Err(invalid("Only schema version 2 manifests are supported"));
    }
    let kind = document["mediaType"]
        .as_str()
        .or(media)
        .ok_or_else(|| invalid("Manifest media type is required"))?;
    if !matches!(kind, MANIFEST | LIST | OCI | INDEX) {
        return Err(invalid("Unsupported image manifest media type"));
    }
    if media.is_some_and(|media| media != kind) {
        return Err(invalid("Manifest and request media types disagree"));
    }
    if let Some(subject) = document.get("subject") {
        if !matches!(kind, OCI | INDEX)
            || !valid_digest(required(subject, "digest")?)
            || subject["size"].as_u64().is_none()
            || subject["mediaType"].as_str().is_none_or(str::is_empty)
        {
            return Err(invalid("Invalid OCI subject descriptor"));
        }
    }
    if let Some(artifact_type) = document.get("artifactType")
        && artifact_type.as_str().is_none_or(str::is_empty)
    {
        return Err(invalid("Invalid artifactType"));
    }
    if let Some(annotations) = document.get("annotations")
        && annotations
            .as_object()
            .is_none_or(|values| values.values().any(|v| !v.is_string()))
    {
        return Err(invalid("Manifest annotations must be a map of strings"));
    }
    let digest = digest(manifest.as_bytes());
    if expected.is_some_and(|value| value != digest) {
        return Err(Error::new(
            "ImageDigestDoesNotMatchException",
            "Image manifest digest does not match",
        ));
    }
    let mut size = 0i64;
    if matches!(kind, LIST | INDEX) {
        let entries = document["manifests"]
            .as_array()
            .filter(|v| !v.is_empty())
            .ok_or_else(|| invalid("Manifest index must contain images"))?;
        for entry in entries {
            let child = required(entry, "digest")?;
            let row:Option<(i64,i64)>=db.query_row("SELECT size,length(CAST(manifest AS BLOB)) FROM ecr_images WHERE repository=?1 AND digest=?2",params![id,child],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
            let (child_size, length) = row.ok_or_else(|| {
                Error::new(
                    "ReferencedImagesNotFoundException",
                    "Manifest index references an image that does not exist",
                )
            })?;
            if entry["size"].as_i64() != Some(length) {
                return Err(invalid("Referenced manifest size does not match"));
            }
            size = size.max(child_size);
        }
    } else {
        let layers = document["layers"]
            .as_array()
            .ok_or_else(|| invalid("Manifest layers must be an array"))?;
        for entry in std::iter::once(&document["config"]).chain(layers.iter()) {
            let digest = required(entry, "digest")?;
            if !valid_digest(digest) {
                return Err(invalid("Invalid manifest layer digest"));
            }
            let length = blobs::length(db, id, digest)?.ok_or_else(|| {
                Error::new(
                    "LayersNotFoundException",
                    "Manifest references a missing layer",
                )
            })?;
            if entry["size"].as_i64() != Some(length) {
                return Err(invalid("Layer descriptor size does not match its bytes"));
            }
            size = size
                .checked_add(length)
                .ok_or_else(|| invalid("Image size overflow"))?;
        }
    }
    let mut unchanged = false;
    if let Some(tag) = image_tag {
        if !self::tag(tag) {
            return Err(invalid("Invalid image tag"));
        }
        let old: Option<String> = db
            .query_row(
                "SELECT digest FROM ecr_image_tags WHERE repository=?1 AND tag=?2",
                params![id, tag],
                |r| r.get(0),
            )
            .optional()?;
        unchanged = old.as_ref() == Some(&digest);
        if old.as_ref().is_some_and(|old| old != &digest) && immutable(repository, tag) {
            return Err(Error::new(
                "ImageTagAlreadyExistsException",
                "The repository does not allow replacing this tag",
            ));
        }
        if old.is_some() && !unchanged {
            db.execute("DELETE FROM ecr_pull_cache WHERE repository=?1 AND tag=?2", params![id,tag])?;
        }
    }
    let inserted = db.execute("INSERT OR IGNORE INTO ecr_images(repository,digest,media_type,manifest,size,pushed) VALUES(?1,?2,?3,?4,?5,?6)",params![id,digest,kind,manifest,size,now()])?;
    if let Some(tag) = image_tag {
        db.execute("INSERT INTO ecr_image_tags(repository,tag,digest) VALUES(?1,?2,?3) ON CONFLICT(repository,tag) DO UPDATE SET digest=excluded.digest",params![id,tag,digest])?;
    }
    Ok((
        digest,
        kind.into(),
        unchanged || (image_tag.is_none() && inserted == 0),
    ))
}
pub(super) fn remove_local(db: &Connection, repository: i64, digest: &str) -> Result<(), Error> {
    let referenced:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM ecr_images,json_each(json_extract(manifest,'$.manifests')) AS refs WHERE repository=?1 AND json_extract(manifest,'$.manifests') IS NOT NULL AND json_extract(refs.value,'$.digest')=?2)",params![repository,digest],|r|r.get(0))?;
    if referenced {
        return Err(Error::new(
            "ImageReferencedByManifestList",
            "Image is referenced by a manifest index",
        ));
    }
    delete_unreferenced(db, repository, digest)
}

pub(super) fn delete_unreferenced(
    db: &Connection,
    repository: i64,
    digest: &str,
) -> Result<(), Error> {
    schedule_artifacts(db, repository, digest)?;
    db.execute(
        "DELETE FROM ecr_images WHERE repository=?1 AND digest=?2",
        params![repository, digest],
    )?;
    Ok(())
}
fn detail(
    db: &Connection,
    ctx: &Context,
    repository: i64,
    name: &str,
    digest: &str,
) -> Result<Value, Error> {
    let (media,size,pushed,archived,activated):(String,i64,f64,Option<f64>,Option<f64>)=db.query_row(
        "SELECT media_type,size,pushed,archived,activated FROM ecr_images LEFT JOIN ecr_storage USING(repository,digest) WHERE repository=?1 AND digest=?2",
        params![repository, digest],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?,r.get(3)?,r.get(4)?)),
    )?;
    let mut statement = db
        .prepare("SELECT tag FROM ecr_image_tags WHERE repository=?1 AND digest=?2 ORDER BY tag")?;
    let tags = statement
        .query_map(params![repository, digest], |r| r.get::<_, String>(0))?
        .collect::<Result<Vec<_>, _>>()?;
    let mut result = json!({"registryId":ctx.account,"repositoryName":name,"imageDigest":digest,"imageTags":tags,"imageSizeInBytes":size,"imagePushedAt":pushed,"imageManifestMediaType":media});
    result["imageStatus"] = json!(if archived.is_some() && activated.is_none() {
        "ARCHIVED"
    } else {
        "ACTIVE"
    });
    if let Some(at) = archived {
        result["lastArchivedAt"] = json!(at);
    }
    if let Some(at) = activated {
        result["lastActivatedAt"] = json!(at);
    }
    let pulled: Option<f64> = db
        .query_row(
            "SELECT pulled FROM ecr_image_pulls WHERE repository=?1 AND digest=?2",
            params![repository, digest],
            |r| r.get(0),
        )
        .optional()?;
    if let Some(pulled) = pulled {
        result["lastRecordedPullTime"] = json!(pulled);
    }
    Ok(result)
}
pub(super) fn ids(input: &Value) -> Result<&Vec<Value>, Error> {
    input["imageIds"]
        .as_array()
        .filter(|ids| !ids.is_empty() && ids.len() <= 100)
        .ok_or_else(|| invalid("imageIds must contain 1 to 100 identifiers"))
}

pub(super) fn api(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if !matches!(
        action,
        "InitiateLayerUpload"
            | "UploadLayerPart"
            | "CompleteLayerUpload"
            | "BatchCheckLayerAvailability"
            | "GetDownloadUrlForLayer"
            | "PutImage"
            | "BatchGetImage"
            | "BatchDeleteImage"
            | "DescribeImages"
            | "ListImages"
            | "ListImageReferrers"
            | "UpdateImageStorageClass"
    ) {
        return Err(Error::unsupported(&format!("ECR {action}")));
    }
    let name = required(input, "repositoryName")?;
    if action == "BatchGetImage" && pull_through::pull(db, ctx, name, ids(input)?)? {
        let failures = ids(input)?.iter().map(|value| json!({
            "imageId":value,"failureCode":"ImageNotFound","failureReason":"Image does not exist"
        })).collect::<Vec<_>>();
        return Ok(json!({"images":[],"failures":failures}));
    }
    let (id, repository) = repository(db, ctx, name)?;
    Ok(match action {
        "UpdateImageStorageClass" => {
            let digest = image_id(db, id, &input["imageId"])?;
            let target = required(input, "targetStorageClass")?;
            transition(db, id, &digest, target)?;
            #[cfg(feature = "eventbridge")]
            events::storage(db, ctx, id, name, &digest, target)?;
            if target == "STANDARD" {
                let mut stmt =
                    db.prepare("SELECT tag FROM ecr_image_tags WHERE repository=?1 AND digest=?2")?;
                let tags = stmt
                    .query_map(params![id, digest], |r| r.get::<_, String>(0))?
                    .collect::<Result<Vec<_>, _>>()?;
                if tags.is_empty() {
                    replication::push(db, ctx, name, id, &digest, None)?;
                }
                for tag in tags {
                    replication::push(db, ctx, name, id, &digest, Some(&tag))?;
                }
            }
            let mut identifier = input["imageId"].clone();
            identifier["imageDigest"] = json!(digest);
            json!({"registryId":ctx.account,"repositoryName":name,"imageId":identifier,"imageStatus":if target=="ARCHIVE"{"ARCHIVED"}else{"ACTIVE"}})
        }
        "InitiateLayerUpload" => {
            json!({"uploadId":blobs::initiate(db,id)?,"partSize":blobs::PART_SIZE})
        }
        "UploadLayerPart" => {
            let upload = required(input, "uploadId")?;
            let start = input["partFirstByte"]
                .as_i64()
                .ok_or_else(|| invalid("Invalid partFirstByte"))?;
            let end = input["partLastByte"]
                .as_i64()
                .ok_or_else(|| invalid("Invalid partLastByte"))?;
            let bytes = STANDARD
                .decode(required(input, "layerPartBlob")?)
                .map_err(|_| invalid("Invalid layerPartBlob encoding"))?;
            if bytes.is_empty()
                || bytes.len() > blobs::PART_SIZE
                || end.checked_sub(start).and_then(|n| n.checked_add(1)) != Some(bytes.len() as i64)
            {
                return Err(Error::new(
                    "InvalidLayerPartException",
                    "Layer part range or size is invalid",
                ));
            }
            let size = blobs::append(db, id, upload, start, &bytes)?;
            json!({"registryId":ctx.account,"repositoryName":name,"uploadId":upload,"lastByteReceived":size-1})
        }
        "CompleteLayerUpload" => {
            let upload = required(input, "uploadId")?;
            let digests = input["layerDigests"]
                .as_array()
                .filter(|v| v.len() == 1)
                .ok_or_else(|| invalid("Exactly one layer digest is required"))?;
            let digest = digests[0]
                .as_str()
                .ok_or_else(|| invalid("Invalid layer digest"))?;
            blobs::complete(db, id, upload, digest)?;
            json!({"registryId":ctx.account,"repositoryName":name,"uploadId":upload,"layerDigest":digest})
        }
        "BatchCheckLayerAvailability" => {
            let values = input["layerDigests"]
                .as_array()
                .filter(|v| !v.is_empty() && v.len() <= 100)
                .ok_or_else(|| invalid("layerDigests must contain 1 to 100 values"))?;
            let mut layers = vec![];
            let mut failures = vec![];
            for value in values {
                let digest = value
                    .as_str()
                    .ok_or_else(|| invalid("Invalid layer digest"))?;
                if !valid_digest(digest) {
                    failures.push(json!({"layerDigest":digest,"failureCode":"InvalidLayerDigest","failureReason":"Invalid layer digest"}));
                    continue;
                }
                if let Some(size) = blobs::length(db, id, digest)? {
                    layers.push(json!({"layerDigest":digest,"layerAvailability":"AVAILABLE","layerSize":size,"mediaType":"application/vnd.docker.image.rootfs.diff.tar.gzip"}));
                } else {
                    layers.push(json!({"layerDigest":digest,"layerAvailability":"UNAVAILABLE"}));
                }
            }
            json!({"layers":layers,"failures":failures})
        }
        "GetDownloadUrlForLayer" => {
            let layer = required(input, "layerDigest")?;
            if blobs::length(db, id, layer)?.is_none() {
                return Err(Error::new(
                    "LayersNotFoundException",
                    "Layer does not exist",
                ));
            }
            let token = uuid::Uuid::new_v4().simple().to_string();
            db.execute("DELETE FROM ecr_downloads WHERE expires<=?1", [now()])?;
            db.execute(
                "INSERT INTO ecr_downloads(token,repository,digest,expires) VALUES(?1,?2,?3,?4)",
                params![digest(token.as_bytes()), id, layer, now() + 900.0],
            )?;
            json!({"downloadUrl":format!("{}/_aws/ecr/blobs/{token}",ctx.endpoint),"layerDigest":layer})
        }
        "PutImage" => {
            let manifest = required(input, "imageManifest")?;
            let tag = input
                .get("imageTag")
                .map(|_| required(input, "imageTag"))
                .transpose()?;
            let media = input
                .get("imageManifestMediaType")
                .map(|_| required(input, "imageManifestMediaType"))
                .transpose()?;
            let expected = input
                .get("imageDigest")
                .map(|_| required(input, "imageDigest"))
                .transpose()?;
            let (digest, media, unchanged) = put(db, id, &repository, manifest, media, tag, expected)?;
            if unchanged {
                return Err(Error::new(
                    "ImageAlreadyExistsException",
                    "The image manifest and tag have not changed",
                ));
            }
            replication::push(db, ctx, name, id, &digest, tag)?;
            #[cfg(feature = "eventbridge")]
            events::image(db, ctx, name, "PUSH", &digest, tag)?;
            let mut image_id = json!({"imageDigest":digest});
            if let Some(tag) = tag {
                image_id["imageTag"] = json!(tag);
            }
            json!({"image":{"registryId":ctx.account,"repositoryName":name,"imageId":image_id,"imageManifest":manifest,"imageManifestMediaType":media}})
        }
        "BatchGetImage" | "BatchDeleteImage" => {
            let mut images = vec![];
            let mut failures = vec![];
            for value in ids(input)? {
                let result = (|| -> Result<Value, Error> {
                    let digest = image_id(db, id, value)?;
                    let mut image_id = json!({"imageDigest":digest});
                    if let Some(tag) = value.get("imageTag") {
                        image_id["imageTag"] = tag.clone();
                    }
                    if action == "BatchGetImage" {
                        let (_, media, manifest) = read(db, id, &digest)?;
                        if let Some(types) = input["acceptedMediaTypes"].as_array()
                            && !types.iter().any(|value| value == &media)
                        {
                            return Err(Error::new(
                                "ImageNotFoundException",
                                "Requested manifest media type is unavailable",
                            ));
                        }
                        settings::record_pull(db, ctx, id, &digest)?;
                        Ok(
                            json!({"registryId":ctx.account,"repositoryName":name,"imageId":image_id,"imageManifest":manifest,"imageManifestMediaType":media}),
                        )
                    } else {
                        let tag_count: i64 = db.query_row(
                            "SELECT COUNT(*) FROM ecr_image_tags WHERE repository=?1 AND digest=?2",
                            params![id, digest],
                            |r| r.get(0),
                        )?;
                        if value.get("imageDigest").is_some() || tag_count <= 1 {
                            remove_local(db, id, &digest)?;
                        } else {
                            db.execute(
                                "DELETE FROM ecr_image_tags WHERE repository=?1 AND tag=?2",
                                params![id, required(value, "imageTag")?],
                            )?;
                        }
                        replication::deleted(db, id, &digest, value["imageTag"].as_str())?;
                        Ok(image_id)
                    }
                })();
                match result{Ok(image)=>images.push(image),Err(error) if error.status.is_server_error()=>return Err(error),Err(error)=>failures.push(json!({"imageId":value,"failureCode":if error.code=="ImageNotFoundException"{"ImageNotFound"}else{&error.code},"failureReason":error.message}))}
            }
            #[cfg(feature = "eventbridge")]
            if action == "BatchDeleteImage" {
                for image in &images {
                    events::image(db, ctx, name, "DELETE", required(image, "imageDigest")?, image["imageTag"].as_str())?;
                }
            }
            json!({(if action=="BatchGetImage"{"images"}else{"imageIds"}):images,"failures":failures})
        }
        "ListImageReferrers" => {
            let subject = required(&input["subjectId"], "imageDigest")?;
            if !valid_digest(subject) {
                return Err(invalid("Invalid subject image digest"));
            }
            let status = input["filter"]["artifactStatus"]
                .as_str()
                .unwrap_or("ACTIVE");
            if !matches!(status, "ACTIVE" | "ARCHIVED" | "ACTIVATING" | "ANY") {
                return Err(invalid("Invalid artifactStatus filter"));
            }
            let types = input["filter"]
                .get("artifactTypes")
                .map(|types| {
                    types
                        .as_array()
                        .filter(|types| {
                            types.len() <= 5
                                && types.iter().all(|v| {
                                    v.as_str().is_some_and(|v| !v.is_empty() && v.len() <= 255)
                                })
                        })
                        .ok_or_else(|| {
                            invalid("artifactTypes must contain at most five artifact types")
                        })
                })
                .transpose()?;
            let limit = input
                .get("maxResults")
                .map(|v| {
                    v.as_u64()
                        .filter(|v| (1..=50).contains(v))
                        .ok_or_else(|| invalid("maxResults must be between 1 and 50"))
                })
                .transpose()?
                .unwrap_or(20);
            let mut statement = db.prepare("SELECT digest,media_type,manifest,length(CAST(manifest AS BLOB)) FROM ecr_images WHERE repository=?1 AND json_extract(manifest,'$.subject.digest')=?2 ORDER BY digest")?;
            let rows = statement
                .query_map(params![id, subject], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, i64>(3)?,
                    ))
                })?
                .collect::<Result<Vec<_>, _>>()?;
            let mut referrers = vec![];
            for (digest, media, manifest, size) in rows {
                let state = if archived(db, id, &digest)? {
                    "ARCHIVED"
                } else {
                    "ACTIVE"
                };
                if status != "ANY" && status != state {
                    continue;
                }
                let document: Value = serde_json::from_str(&manifest)?;
                let artifact_type = document
                    .get("artifactType")
                    .or_else(|| document["config"].get("mediaType"));
                if types.is_some_and(|types| {
                    !types.is_empty() && !artifact_type.is_some_and(|kind| types.contains(kind))
                }) {
                    continue;
                }
                let mut referrer =
                    json!({"digest":digest,"mediaType":media,"size":size,"artifactStatus":state});
                if let Some(kind) = artifact_type {
                    referrer["artifactType"] = kind.clone();
                }
                if let Some(annotations) = document.get("annotations") {
                    referrer["annotations"] = annotations.clone();
                }
                referrers.push(referrer);
            }
            let mut pagination = input.clone();
            pagination["maxResults"] = json!(limit);
            let mut response = page(
                ctx,
                action,
                &pagination,
                json!([name, subject, input["filter"]]),
                referrers,
                "digest",
            )?;
            let values = response
                .as_object_mut()
                .expect("object")
                .remove("values")
                .expect("values");
            response["referrers"] = values;
            response
        }
        "DescribeImages" | "ListImages" => {
            let mut details = if input.get("imageIds").is_some() {
                if action == "ListImages"
                    || input.get("nextToken").is_some()
                    || input.get("maxResults").is_some()
                {
                    return Err(invalid("imageIds cannot be combined with pagination"));
                }
                ids(input)?
                    .iter()
                    .map(|value| detail(db, ctx, id, name, &image_id(db, id, value)?))
                    .collect::<Result<Vec<_>, _>>()?
            } else {
                let mut statement = db
                    .prepare("SELECT digest FROM ecr_images WHERE repository=?1 ORDER BY digest")?;
                let digests = statement
                    .query_map([id], |r| r.get::<_, String>(0))?
                    .collect::<Result<Vec<_>, _>>()?;
                digests
                    .iter()
                    .map(|digest| detail(db, ctx, id, name, digest))
                    .collect::<Result<Vec<_>, _>>()?
            };
            let status = input["filter"]["tagStatus"].as_str().unwrap_or("ANY");
            if !matches!(status, "ANY" | "TAGGED" | "UNTAGGED") {
                return Err(invalid("Invalid tagStatus filter"));
            }
            let state = input["filter"]["imageStatus"].as_str().unwrap_or("ACTIVE");
            if !matches!(state, "ANY" | "ACTIVE" | "ARCHIVED" | "ACTIVATING") {
                return Err(invalid("Invalid imageStatus filter"));
            }
            if input.get("imageIds").is_none() && state != "ANY" {
                details.retain(|d| d["imageStatus"] == state);
            }
            details.retain(|detail| match status {
                "TAGGED" => !detail["imageTags"].as_array().expect("tags").is_empty(),
                "UNTAGGED" => detail["imageTags"].as_array().expect("tags").is_empty(),
                _ => true,
            });
            let listing = action == "ListImages";
            let values = if listing {
                details.iter().flat_map(|image| {
                    let digest = image["imageDigest"].as_str().expect("digest");
                    let tags = image["imageTags"].as_array().expect("tags");
                    if tags.is_empty() { vec![json!({"imageDigest":digest,"cursor":format!("{digest}/")})] }
                    else { tags.iter().map(|tag|json!({"imageDigest":digest,"imageTag":tag,"cursor":format!("{digest}/{}",tag.as_str().expect("tag"))})).collect() }
                }).collect()
            } else {
                details
            };
            let mut response = page(
                ctx,
                action,
                input,
                json!([name, input["filter"]]),
                values,
                if listing { "cursor" } else { "imageDigest" },
            )?;
            let mut values = response
                .as_object_mut()
                .expect("object")
                .remove("values")
                .expect("values");
            if listing {
                for value in values.as_array_mut().expect("images") {
                    value.as_object_mut().expect("image").remove("cursor");
                }
            }
            response[if listing { "imageIds" } else { "imageDetails" }] = values;
            response
        }
        _ => unreachable!("validated image operation"),
    })
}

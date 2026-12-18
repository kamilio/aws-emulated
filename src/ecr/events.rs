use super::*;

pub(super) fn emit(
    db: &Connection,
    ctx: &Context,
    kind: &str,
    resources: Value,
    detail: Value,
) -> Result<(), Error> {
    let event = json!({
        "version":"0","id":uuid::Uuid::new_v4().to_string(),"detail-type":kind,
        "source":"aws.ecr","account":ctx.account,"region":ctx.region,
        "time":chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis,true),
        "resources":resources,"detail":detail
    });
    crate::eventbridge::route(db, ctx, "default", &event, false, 0)
}

pub(super) fn image(
    db: &Connection,
    ctx: &Context,
    name: &str,
    action: &str,
    digest: &str,
    tag: Option<&str>,
) -> Result<(), Error> {
    let mut detail = json!({"action-type":action,"result":"SUCCESS","repository-name":name,"image-digest":digest});
    if let Some(tag) = tag {
        detail["image-tag"] = json!(tag);
    }
    emit(db, ctx, "ECR Image Action", json!([]), detail)
}

pub(super) fn storage(
    db: &Connection,
    ctx: &Context,
    id: i64,
    name: &str,
    digest: &str,
    target: &str,
) -> Result<(), Error> {
    let (media,artifact,activated,referrer):(String,Option<String>,Option<f64>,bool) = db.query_row(
        "SELECT media_type,coalesce(json_extract(manifest,'$.artifactType'),json_extract(manifest,'$.config.mediaType')),activated,json_extract(manifest,'$.subject.digest') IS NOT NULL
         FROM ecr_images JOIN ecr_storage USING(repository,digest) WHERE repository=?1 AND digest=?2",
        params![id,digest],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))
    )?;
    let mut detail = json!({"action-type":"UPDATE_STORAGE_CLASS","result":"SUCCESS",
        "repository-name":name,"image-digest":digest,"target-storage-class":target,"manifest-media-type":media});
    if let Some(kind) = artifact {
        detail["artifact-media-type"] = json!(kind);
    }
    if let Some(at) = activated {
        let timestamp = chrono::DateTime::from_timestamp_millis((at * 1000.).round() as i64)
            .ok_or_else(|| Error::internal("Invalid image activation time"))?;
        detail["last-activated-at"] =
            json!(timestamp.to_rfc3339_opts(chrono::SecondsFormat::Millis, true));
    }
    let kind = if referrer {
        "ECR Referrer Action"
    } else {
        "ECR Image Action"
    };
    emit(db, ctx, kind, json!([]), detail)
}

pub(super) fn replication(
    db: &Connection,
    target: &Context,
    source_region: &str,
    name: &str,
    digest: &str,
    tag: Option<&str>,
    deleted: bool,
) -> Result<(), Error> {
    let resources = if deleted {
        json!([])
    } else {
        json!([format!(
            "arn:{}:ecr:{}:{}:repository/{name}",
            target.partition(),
            target.region,
            target.account
        )])
    };
    let detail = json!({
        "result":"SUCCESS","repository-name":name,"image-digest":digest,
        "source-account":target.account,"source-region":source_region,
        "action-type":if deleted {"REPLICATE_DELETE"} else {"REPLICATE"},
        "image-tag":tag.unwrap_or_default()
    });
    emit(db, target, "ECR Replication Action", resources, detail)
}

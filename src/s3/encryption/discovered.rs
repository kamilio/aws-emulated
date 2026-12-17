use super::*;
use crate::discovery::Discovery;

const KEY_HEADER: &str = "x-amz-server-side-encryption-aws-kms-key-id";

struct ReadKey {
    ctx: Context,
    arn: String,
    context: Value,
    wrapped: Vec<u8>,
}

fn remember(db: &Connection, prepared: &mut Prepared, bucket: &str) -> Result<(), Error> {
    let config: String = db.query_row(
        "SELECT configuration FROM s3_buckets WHERE name=?1",
        [bucket],
        |r| r.get(0),
    )?;
    prepared
        .buckets
        .insert(bucket.into(), serde_json::from_str(&config)?);
    Ok(())
}

fn read_key(
    db: &Connection,
    bucket: &str,
    key: &str,
    headers: &BTreeMap<String, String>,
    prefix: &[u8],
) -> Result<Option<ReadKey>, Error> {
    if headers
        .get("x-amz-server-side-encryption")
        .is_none_or(|v| v != "aws:kms")
    {
        return Ok(None);
    }
    let config: String = db.query_row(
        "SELECT configuration FROM s3_buckets WHERE name=?1",
        [bucket],
        |r| r.get(0),
    )?;
    if !remote(&serde_json::from_str(&config)?) {
        return Ok(None);
    }
    let ctx = identity(db, bucket)?;
    Ok(Some(ReadKey {
        context: context(&ctx, bucket, key, headers)?,
        ctx,
        arn: headers
            .get(KEY_HEADER)
            .ok_or_else(|| Error::internal("Missing stored KMS key ID"))?
            .clone(),
        wrapped: wrapped(prefix)?.to_vec(),
    }))
}

fn object_key(
    db: &Connection,
    bucket: &str,
    key: &str,
    object: &Object,
) -> Result<Option<ReadKey>, Error> {
    if object.deleted {
        return Ok(None);
    }
    let prefix: Vec<u8> = db.query_row(
        "SELECT COALESCE(substr(body,1,6152),X'') FROM s3_objects WHERE bucket=?1 AND key=?2 AND version=?3",
        params![bucket, key, object.version],
        |r| r.get(0),
    )?;
    read_key(db, bucket, key, &object.headers, &prefix)
}

fn annotation_keys(db:&Connection,bucket:&str,key:&str,object:&Object,name:Option<&str>)->Result<Vec<ReadKey>,Error> {
    let mut stmt=db.prepare("SELECT a.headers,substr(a.body,1,6152) FROM s3_annotations a JOIN s3_objects o ON o.id=a.object_id WHERE o.bucket=?1 AND o.key=?2 AND o.version=?3 AND (?4 IS NULL OR a.name=?4)")?;
    let mut reads=Vec::new();
    for row in stmt.query_map(params![bucket,key,object.version,name],|r|Ok((r.get::<_,String>(0)?,r.get::<_,Vec<u8>>(1)?)))? {
        let (raw,prefix)=row?;
        if let Some(read)=read_key(db,bucket,key,&serde_json::from_str(&raw)?,&prefix)? {reads.push(read);}
    }
    Ok(reads)
}

fn response_key(ctx: &Context, response: &Value) -> Result<String, Error> {
    let arn = response["KeyId"]
        .as_str()
        .ok_or_else(|| Error::internal("Missing KMS key identity"))?;
    let prefix = format!(
        "arn:{}:kms:{}:{}:key/",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    if arn
        .strip_prefix(&prefix)
        .is_none_or(|v| v.is_empty() || v.contains('/'))
    {
        return Err(Error::internal("Invalid KMS key scope"));
    }
    Ok(arn.into())
}

fn plaintext(response: &Value) -> Result<[u8; 32], Error> {
    STANDARD
        .decode(
            response["Plaintext"]
                .as_str()
                .ok_or_else(|| Error::internal("Missing KMS data key"))?,
        )
        .map_err(|_| Error::internal("Invalid KMS data key encoding"))?
        .try_into()
        .map_err(|_| Error::internal("Invalid KMS data key size"))
}

pub(in crate::s3) async fn prepare(
    store: &Store,
    services: &Discovery,
    ctx: &Context,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    body: &[u8],
) -> Result<Prepared, Error> {
    let mut prepared = Prepared::default();
    if control::is_request(uri, headers) || website::bucket(uri, headers).is_some() {
        return Ok(prepared);
    }
    let path = super::super::decode(uri.path().strip_prefix('/').unwrap_or_default())?;
    let (bucket, key) = bucket_key(ctx, &path, headers)?;
    if bucket.is_empty() || key.is_empty() {
        return Ok(prepared);
    }
    let query: BTreeMap<String, String> =
        url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
            .into_owned()
            .collect();
    if ["restore", "acl", "tagging", "attributes", "retention", "legal-hold", "renameObject"]
        .iter()
        .any(|v| query.contains_key(*v))
    {
        return Ok(prepared);
    }
    if !matches!(*method, Method::GET | Method::PUT | Method::POST) {
        return Ok(prepared);
    }
    let mut reads = Vec::new();
    let mut write = None;
    {
        let db = store.lock()?;
        let (_, config) = bucket_configuration(&db, ctx, bucket, headers)?;
        let upload = query
            .get("uploadId")
            .map(|id| multipart::load(&db, bucket, key, id))
            .transpose()?;
        if (*method == Method::GET || (*method == Method::POST && query.contains_key("select"))) && upload.is_none() && !query.contains_key("uploads") {
            if let Some(object) = load_object(
                &db,
                bucket,
                key,
                query.get("versionId").map(String::as_str),
                false,
                None,
            )? {
                if query.contains_key("annotation") {
                    if let Some(name)=query.get("annotationName") {
                        reads.extend(annotation_keys(&db,bucket,key,&object,Some(name))?);
                        remember(&db,&mut prepared,bucket)?;
                    }
                } else {
                if !object.deleted { storage::readable(&object.headers, object.restored_until, object.access_tier.as_deref())?; }
                if let Some(read) = object_key(&db, bucket, key, &object)? {
                    reads.push(read);
                    remember(&db, &mut prepared, bucket)?;
                }
                }
            }
        }
        if *method == Method::PUT && headers.contains_key("x-amz-copy-source") {
            let object = copy_source(&db, bucket, headers, false, None)?;
            let (source_bucket, source_key, _) = copy_location(headers)?;
            if header(headers,"x-amz-object-annotation-directive")!="EXCLUDE" && header(headers,"x-amz-annotation-directive")!="EXCLUDE" {
                reads.extend(annotation_keys(&db,&source_bucket,&source_key,&object,None)?);
            }

            if let Some(read) = object_key(&db, &source_bucket, &source_key, &object)? {
                reads.push(read);
                remember(&db, &mut prepared, &source_bucket)?;
            }
        }
        if *method == Method::POST
            && let Some(upload) = &upload
        {
            let document = xml(body)?;
            let entries = document
                .descendants()
                .filter(|n| n.has_tag_name("Part"))
                .collect::<Vec<_>>();
            if entries.is_empty() || entries.len() > 10000 {
                return Err(invalid("CompleteMultipartUpload requires 1 to 10000 parts"));
            }
            let id = &query["uploadId"];
            let mut total = 0i64;
            for entry in entries {
                let number = child_text(entry, "PartNumber")
                    .and_then(|v| v.parse::<i32>().ok())
                    .filter(|v| (1..=10000).contains(v))
                    .ok_or_else(|| invalid("Invalid part number"))?;
                let row: Option<(Vec<u8>,i64)> = db.query_row("SELECT COALESCE(substr(body,1,6152),X''),COALESCE(size,length(body)) FROM s3_upload_parts WHERE upload_id=?1 AND number=?2", params![id,number], |r|Ok((r.get(0)?,r.get(1)?))).optional()?;
                let (prefix, size) = row.ok_or_else(|| {
                    s3_error(
                        StatusCode::BAD_REQUEST,
                        "InvalidPart",
                        "The specified part does not exist",
                    )
                })?;
                total = total.saturating_add(size);
                if total > 128 * 1024 * 1024 {
                    return Err(s3_error(
                        StatusCode::BAD_REQUEST,
                        "EntityTooLarge",
                        "This build buffers multipart objects and limits them to 128 MiB",
                    ));
                }
                if let Some(read) = read_key(&db, bucket, key, &upload.headers, &prefix)? {
                    reads.push(read);
                }
            }
            if !reads.is_empty() {
                remember(&db, &mut prepared, bucket)?;
            }
        }
        if remote(&config)
            && (*method == Method::PUT
                || *method == Method::POST && (upload.is_some() || query.contains_key("uploads")))
        {
            let selected = if query.contains_key("annotation") {
                load_object(&db,bucket,key,query.get("versionId").map(String::as_str),false,None)?.filter(|o|!o.deleted).map(|o|o.headers).unwrap_or_default()
            } else if let Some(upload) = &upload {
                upload.headers.clone()
            } else {
                settings(headers, &config)?
            };
            if let Some(id) = selected.get(KEY_HEADER) {
                let ctx = identity(&db, bucket)?;
                write = Some((
                    ctx.clone(),
                    id.clone(),
                    context(&ctx, bucket, key, &selected)?,
                ));
                remember(&db, &mut prepared, bucket)?;
            }
        }
    }
    for read in reads {
        let id = data_key_id(&read.arn, &read.context, &read.wrapped)?;
        if prepared.reads.contains_key(&id) {
            continue;
        }
        let result = services.json(&read.ctx,"kms","TrentService.Decrypt", &json!({"KeyId":read.arn,"CiphertextBlob":STANDARD.encode(&read.wrapped),"EncryptionContext":read.context})).await.map_err(relay)?;
        if response_key(&read.ctx, &result)? != read.arn {
            return Err(Error::internal("Unexpected KMS decryption key"));
        }
        prepared.reads.insert(id, plaintext(&result)?);
    }
    if let Some((ctx, requested, context)) = write {
        let result = services
            .json(
                &ctx,
                "kms",
                "TrentService.GenerateDataKey",
                &json!({"KeyId":requested,"KeySpec":"AES_256","EncryptionContext":context}),
            )
            .await
            .map_err(relay)?;
        let arn = response_key(&ctx, &result)?;
        let wrapped = STANDARD
            .decode(
                result["CiphertextBlob"]
                    .as_str()
                    .ok_or_else(|| Error::internal("Missing wrapped KMS data key"))?,
            )
            .map_err(|_| Error::internal("Invalid wrapped KMS data key"))?;
        if wrapped.is_empty() || wrapped.len() > 6144 {
            return Err(Error::internal("Invalid wrapped KMS data key size"));
        }
        prepared.resolved = Some((requested, arn.clone()));
        prepared.write = Some(DataKey {
            arn,
            context,
            wrapped,
            plaintext: plaintext(&result)?,
        });
    }
    Ok(prepared)
}

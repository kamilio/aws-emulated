use super::*;

pub(super) const CONTEXT: &str = "x-amz-server-side-encryption-context";

#[cfg(feature = "kms")]
fn identity(db: &Connection, bucket: &str) -> Result<Context, Error> {
    let (account, region) = db.query_row(
        "SELECT account,region FROM s3_buckets WHERE name=?1",
        [bucket],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    Ok(Context {
        identity: None,
        access_key: String::new(),
        account,
        region,
        endpoint: String::new(),
    })
}

#[cfg(feature = "kms")]
fn relay(mut error: Error) -> Error {
    error.code = format!("KMS.{}", error.code);
    error
}

#[cfg_attr(not(feature = "kms"), allow(unused_variables))]
pub(super) fn headers(
    db: &Connection,
    bucket: &str,
    request: &HeaderMap,
    config: &Value,
) -> Result<BTreeMap<String, String>, Error> {
    if request.keys().any(|name| {
        name.as_str()
            .starts_with("x-amz-server-side-encryption-customer-")
    }) {
        return Err(Error::unsupported("S3 customer-provided encryption"));
    }
    let additional = request
        .get(CONTEXT)
        .map(|value| {
            let raw = value
                .to_str()
                .map_err(|_| invalid("Invalid encryption context header"))?;
            extra_context(raw)?;
            Ok::<_, Error>(raw)
        })
        .transpose()?;
    let configuration = config["encryption"]
        .as_str()
        .map(roxmltree::Document::parse)
        .transpose()
        .map_err(|_| Error::internal("Invalid stored encryption configuration"))?;
    let explicit = header(request, "x-amz-server-side-encryption");
    if request.contains_key("x-amz-server-side-encryption-aws-kms-key-id") && explicit != "aws:kms"
    {
        return Err(invalid("A KMS key requires explicit aws:kms encryption"));
    }
    let algorithm = if explicit.is_empty() {
        configuration
            .as_ref()
            .and_then(|doc| text(doc, "SSEAlgorithm"))
            .unwrap_or("AES256")
    } else {
        explicit
    };
    let result = BTreeMap::from([("x-amz-server-side-encryption".into(), algorithm.to_owned())]);
    if algorithm == "AES256" {
        if additional.is_some() {
            return Err(invalid("Additional encryption context requires SSE-KMS"));
        }
        return Ok(result);
    }
    if algorithm != "aws:kms" {
        return Err(Error::unsupported("S3 encryption algorithm"));
    }
    #[cfg(feature = "kms")]
    {
        let mut result = result;
        let key = request
            .get("x-amz-server-side-encryption-aws-kms-key-id")
            .and_then(|h| h.to_str().ok())
            .or_else(|| {
                explicit
                    .is_empty()
                    .then(|| {
                        configuration
                            .as_ref()
                            .and_then(|doc| text(doc, "KMSMasterKeyID"))
                    })
                    .flatten()
            })
            .unwrap_or("alias/aws/s3");
        let ctx = identity(db, bucket)?;
        let alias_arn = format!(
            "arn:{}:kms:{}:{}:alias/aws/s3",
            ctx.partition(),
            ctx.region,
            ctx.account
        );
        let key = if key == "alias/aws/s3" || key == alias_arn {
            crate::kms::default_service_key(db, &ctx, "s3")
        } else {
            crate::kms::key_arn(db, &ctx, key)
        }
        .map_err(relay)?;
        if let Some(additional) = additional {
            result.insert(CONTEXT.into(), additional.into());
        }
        result.insert("x-amz-server-side-encryption-aws-kms-key-id".into(), key);
        let bucket_key = request
            .get("x-amz-server-side-encryption-bucket-key-enabled")
            .and_then(|h| h.to_str().ok())
            .or_else(|| {
                configuration
                    .as_ref()
                    .and_then(|doc| text(doc, "BucketKeyEnabled"))
            })
            .unwrap_or("false");
        if !matches!(bucket_key, "true" | "false") {
            return Err(invalid("Invalid BucketKeyEnabled value"));
        }
        result.insert(
            "x-amz-server-side-encryption-bucket-key-enabled".into(),
            bucket_key.into(),
        );
        Ok(result)
    }
    #[cfg(not(feature = "kms"))]
    Err(Error::unsupported("S3 SSE-KMS requires the kms feature"))
}

#[cfg(feature = "kms")]
fn context(
    ctx: &Context,
    bucket: &str,
    key: &str,
    headers: &BTreeMap<String, String>,
) -> Result<Value, Error> {
    let arn = if headers
        .get("x-amz-server-side-encryption-bucket-key-enabled")
        .is_some_and(|value| value == "true")
    {
        format!("arn:{}:s3:::{bucket}", ctx.partition())
    } else {
        format!("arn:{}:s3:::{bucket}/{key}", ctx.partition())
    };
    let mut context = headers
        .get(CONTEXT)
        .map(|raw| extra_context(raw))
        .transpose()?
        .unwrap_or_else(|| json!({}));
    context["aws:s3:arn"] = json!(arn);
    Ok(context)
}

#[cfg_attr(not(feature = "kms"), allow(unused_variables))]
pub(super) fn encode(
    db: &Connection,
    bucket: &str,
    key: &str,
    headers: &BTreeMap<String, String>,
    body: &[u8],
) -> Result<Option<Vec<u8>>, Error> {
    if headers
        .get("x-amz-server-side-encryption")
        .is_none_or(|value| value != "aws:kms")
    {
        return Ok(None);
    }
    #[cfg(feature = "kms")]
    {
        let ctx = identity(db, bucket)?;
        let id = headers
            .get("x-amz-server-side-encryption-aws-kms-key-id")
            .ok_or_else(|| Error::internal("Missing stored KMS key ID"))?;
        crate::kms::encrypt_data(db, &ctx, id, body, &context(&ctx, bucket, key, headers)?)
            .map(Some)
            .map_err(relay)
    }
    #[cfg(not(feature = "kms"))]
    Err(Error::unsupported("S3 SSE-KMS requires the kms feature"))
}

#[cfg_attr(not(feature = "kms"), allow(unused_variables))]
pub(super) fn decode(
    db: &Connection,
    bucket: &str,
    key: &str,
    headers: &BTreeMap<String, String>,
    body: Vec<u8>,
) -> Result<Vec<u8>, Error> {
    if headers
        .get("x-amz-server-side-encryption")
        .is_none_or(|value| value != "aws:kms")
    {
        return Ok(body);
    }
    #[cfg(feature = "kms")]
    {
        let ctx = identity(db, bucket)?;
        let id = headers
            .get("x-amz-server-side-encryption-aws-kms-key-id")
            .ok_or_else(|| Error::internal("Missing stored KMS key ID"))?;
        crate::kms::decrypt_data(db, &ctx, id, &body, &context(&ctx, bucket, key, headers)?)
            .map_err(relay)
    }
    #[cfg(not(feature = "kms"))]
    Err(Error::unsupported("S3 SSE-KMS requires the kms feature"))
}

fn extra_context(raw: &str) -> Result<Value, Error> {
    let bytes = STANDARD
        .decode(raw)
        .map_err(|_| invalid("Encryption context must be base64 JSON"))?;
    if bytes.len() > 8192 {
        return Err(invalid("Encryption context exceeds 8192 bytes"));
    }
    let value: Value = serde_json::from_slice(&bytes)
        .map_err(|_| invalid("Encryption context must contain a JSON string map"))?;
    if value
        .as_object()
        .is_none_or(|v| v.values().any(|v| !v.is_string()) || v.contains_key("aws:s3:arn"))
    {
        return Err(invalid(
            "Encryption context must be a string map without the reserved aws:s3:arn key",
        ));
    }
    Ok(value)
}

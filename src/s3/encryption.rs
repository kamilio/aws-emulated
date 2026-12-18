use super::*;
use aes_gcm::{
    Aes256Gcm, KeyInit,
    aead::{Aead, AeadCore, OsRng, Payload},
};
use sha2::Sha256;
#[cfg(feature = "discovery")]
mod discovered;
#[cfg(feature = "discovery")]
pub(super) use discovered::prepare;

#[derive(Default)]
pub struct Prepared {
    buckets: BTreeMap<String, Value>,
    resolved: Option<(String, String)>,
    write: Option<DataKey>,
    reads: BTreeMap<[u8; 32], [u8; 32]>,
}

struct DataKey {
    arn: String,
    context: Value,
    wrapped: Vec<u8>,
    plaintext: [u8; 32],
}

fn changed() -> Error {
    s3_error(
        StatusCode::CONFLICT,
        "OperationAborted",
        "S3 encryption source changed; retry the request",
    )
}

impl Prepared {
    pub(super) fn check(&self, db: &Connection) -> Result<(), Error> {
        for (bucket, expected) in &self.buckets {
            let current: Option<String> = db
                .query_row(
                    "SELECT configuration FROM s3_buckets WHERE name=?1",
                    [bucket],
                    |r| r.get(0),
                )
                .optional()?;
            let current: Value = current
                .map(|value| serde_json::from_str(&value))
                .transpose()?
                .ok_or_else(changed)?;
            if ["identity", "encryption", "kms_source"]
                .iter()
                .any(|field| current[field] != expected[field])
            {
                return Err(changed());
            }
        }
        Ok(())
    }
}

fn remote(config: &Value) -> bool {
    config["kms_source"] == "kms"
}

pub(super) fn owner(db: &Connection) -> Result<&'static str, Error> {
    let local: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='kms_keys')",
        [],
        |r| r.get(0),
    )?;
    Ok(if local { "local" } else { "kms" })
}

fn unavailable() -> Error {
    Error::new(
        "ServiceDisabled",
        "Independent S3 encryption requires KMS discovery",
    )
}

pub(super) const CONTEXT: &str = "x-amz-server-side-encryption-context";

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

#[cfg(any(feature = "kms", feature = "discovery"))]
fn relay(mut error: Error) -> Error {
    error.code = format!("KMS.{}", error.code);
    error
}

fn settings(request: &HeaderMap, config: &Value) -> Result<BTreeMap<String, String>, Error> {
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
    let configured = |name| configuration.as_ref().and_then(|doc| text(doc, name));
    let algorithm = if explicit.is_empty() {
        configured("SSEAlgorithm").unwrap_or("AES256")
    } else {
        explicit
    };
    let mut result =
        BTreeMap::from([("x-amz-server-side-encryption".into(), algorithm.to_owned())]);
    if algorithm == "AES256" {
        if additional.is_some() {
            return Err(invalid("Additional encryption context requires SSE-KMS"));
        }
        return Ok(result);
    }
    if algorithm != "aws:kms" {
        return Err(Error::unsupported("S3 encryption algorithm"));
    }
    let key = request
        .get("x-amz-server-side-encryption-aws-kms-key-id")
        .and_then(|h| h.to_str().ok())
        .or_else(|| {
            explicit
                .is_empty()
                .then(|| configured("KMSMasterKeyID"))
                .flatten()
        })
        .unwrap_or("alias/aws/s3");
    result.insert(
        "x-amz-server-side-encryption-aws-kms-key-id".into(),
        key.into(),
    );
    if let Some(additional) = additional {
        result.insert(CONTEXT.into(), additional.into());
    }
    let bucket_key = request
        .get("x-amz-server-side-encryption-bucket-key-enabled")
        .and_then(|h| h.to_str().ok())
        .or_else(|| configured("BucketKeyEnabled"))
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

#[cfg_attr(not(feature = "kms"), allow(unused_variables))]
pub(super) fn headers(
    db: &Connection,
    bucket: &str,
    request: &HeaderMap,
    config: &Value,
    prepared: Option<&Prepared>,
) -> Result<BTreeMap<String, String>, Error> {
    let mut result = settings(request, config)?;
    let Some(key) = result.get("x-amz-server-side-encryption-aws-kms-key-id") else {
        return Ok(result);
    };
    let resolved = if remote(config) || prepared.is_some_and(|p| p.resolved.is_some()) {
        let (requested, resolved) = prepared
            .and_then(|p| p.resolved.as_ref())
            .ok_or_else(unavailable)?;
        if requested != key {
            return Err(changed());
        }
        resolved.clone()
    } else {
        #[cfg(feature = "kms")]
        {
            let ctx = identity(db, bucket)?;
            let alias = format!(
                "arn:{}:kms:{}:{}:alias/aws/s3",
                ctx.partition(),
                ctx.region,
                ctx.account
            );
            if key == "alias/aws/s3" || *key == alias {
                crate::kms::default_service_key(db, &ctx, "s3")
            } else {
                crate::kms::key_arn(db, &ctx, key)
            }
            .map_err(relay)?
        }
        #[cfg(not(feature = "kms"))]
        return Err(Error::unsupported(
            "Local S3 SSE-KMS requires the kms feature",
        ));
    };
    result.insert(
        "x-amz-server-side-encryption-aws-kms-key-id".into(),
        resolved,
    );
    Ok(result)
}

#[cfg(all(feature = "kms", feature = "logs"))]
pub(crate) fn authorize_delivery_encryption(
    db: &Connection,
    ctx: &Context,
    bucket: &str,
    key: &str,
    config: &Value,
    request: &HeaderMap,
) -> Result<Option<Prepared>, Error> {
    if ctx.identity.is_none() || remote(config) {
        return Ok(None);
    }
    let settings = settings(request, config)?;
    let Some(requested) = settings.get("x-amz-server-side-encryption-aws-kms-key-id") else {
        return Ok(None);
    };
    // Full key ARNs identify the key owner independently of the bucket and writer.
    // Names and aliases still resolve against the bucket's existing KMS configuration.
    let arn = if requested.starts_with("arn:") && requested.contains(":key/") {
        requested.clone()
    } else {
        headers(db, bucket, request, config, None)?["x-amz-server-side-encryption-aws-kms-key-id"].clone()
    };
    let encryption_context = context(ctx, bucket, key, &settings)?;
    crate::kms::authorize_s3_key(db, ctx, "GenerateDataKey", &arn, &encryption_context)?;
    Ok(Some(Prepared {
        resolved: Some((requested.clone(), arn)),
        ..Prepared::default()
    }))
}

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
    prepared: Option<&Prepared>,
) -> Result<Option<Vec<u8>>, Error> {
    if headers
        .get("x-amz-server-side-encryption")
        .is_none_or(|value| value != "aws:kms")
    {
        return Ok(None);
    }
    let config: String = db.query_row(
        "SELECT configuration FROM s3_buckets WHERE name=?1",
        [bucket],
        |r| r.get(0),
    )?;
    if remote(&serde_json::from_str(&config)?) {
        let prepared = prepared
            .and_then(|p| p.write.as_ref())
            .ok_or_else(unavailable)?;
        let ctx = identity(db, bucket)?;
        let context = context(&ctx, bucket, key, headers)?;
        if headers.get("x-amz-server-side-encryption-aws-kms-key-id") != Some(&prepared.arn)
            || context != prepared.context
        {
            return Err(changed());
        }
        let mut envelope = b"S3K1".to_vec();
        envelope.extend_from_slice(&(prepared.wrapped.len() as u32).to_be_bytes());
        envelope.extend_from_slice(&prepared.wrapped);
        let mut aad = envelope.clone();
        aad.extend(serde_json::to_vec(&context)?);
        let nonce = Aes256Gcm::generate_nonce(&mut OsRng);
        let cipher = Aes256Gcm::new_from_slice(&prepared.plaintext).expect("data key length");
        let encrypted = cipher
            .encrypt(
                &nonce,
                Payload {
                    msg: body,
                    aad: &aad,
                },
            )
            .map_err(|_| Error::internal("S3 encryption failed"))?;
        envelope.extend_from_slice(&nonce);
        envelope.extend(encrypted);
        return Ok(Some(envelope));
    }
    #[cfg(feature = "kms")]
    {
        let ctx = identity(db, bucket)?;
        let id = headers
            .get("x-amz-server-side-encryption-aws-kms-key-id")
            .ok_or_else(|| Error::internal("Missing stored KMS key ID"))?;
        let mut owner = ctx.clone();
        if let Some((_, authorized)) = prepared.and_then(|p| p.resolved.as_ref()) {
            if authorized != id { return Err(changed()); }
            owner.account = id.split(':').nth(4).ok_or_else(changed)?.to_owned();
        }
        crate::kms::encrypt_data(db, &owner, id, body, &context(&ctx, bucket, key, headers)?)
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
    prepared: Option<&Prepared>,
) -> Result<Vec<u8>, Error> {
    if headers
        .get("x-amz-server-side-encryption")
        .is_none_or(|value| value != "aws:kms")
    {
        return Ok(body);
    }
    let config: String = db.query_row(
        "SELECT configuration FROM s3_buckets WHERE name=?1",
        [bucket],
        |r| r.get(0),
    )?;
    if remote(&serde_json::from_str(&config)?) {
        let wrapped = wrapped(&body)?;
        let ctx = identity(db, bucket)?;
        let context = context(&ctx, bucket, key, headers)?;
        let arn = headers
            .get("x-amz-server-side-encryption-aws-kms-key-id")
            .ok_or_else(|| Error::internal("Missing stored KMS key ID"))?;
        let id = data_key_id(arn, &context, wrapped)?;
        let key = prepared
            .ok_or_else(unavailable)?
            .reads
            .get(&id)
            .ok_or_else(changed)?;
        let offset = 8 + wrapped.len();
        if body.len() < offset + 28 {
            return Err(invalid_ciphertext());
        }
        let mut aad = body[..offset].to_vec();
        aad.extend(serde_json::to_vec(&context)?);
        let cipher = Aes256Gcm::new_from_slice(key).expect("data key length");
        return cipher
            .decrypt(
                body[offset..offset + 12].into(),
                Payload {
                    msg: &body[offset + 12..],
                    aad: &aad,
                },
            )
            .map_err(|_| invalid_ciphertext());
    }
    #[cfg(feature = "kms")]
    {
        let ctx = identity(db, bucket)?;
        let id = headers
            .get("x-amz-server-side-encryption-aws-kms-key-id")
            .ok_or_else(|| Error::internal("Missing stored KMS key ID"))?;
        let encryption_context = context(&ctx, bucket, key, headers)?;
        let mut owner = ctx;
        if let Some(account) = id.split(':').nth(4)
            && account != owner.account
        {
            crate::kms::authorize_s3_key(db, &owner, "Decrypt", id, &encryption_context)
                .map_err(relay)?;
            owner.account = account.to_owned();
        }
        crate::kms::decrypt_data(db, &owner, id, &body, &encryption_context)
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

fn invalid_ciphertext() -> Error {
    Error::new(
        "KMS.InvalidCiphertextException",
        "S3 ciphertext or encryption context is invalid",
    )
}

fn wrapped(body: &[u8]) -> Result<&[u8], Error> {
    if body.len() < 8 || !body.starts_with(b"S3K1") {
        return Err(invalid_ciphertext());
    }
    let size = u32::from_be_bytes(body[4..8].try_into().expect("envelope length")) as usize;
    if size == 0 || size > 6144 || body.len() < 8 + size {
        return Err(invalid_ciphertext());
    }
    Ok(&body[8..8 + size])
}

fn data_key_id(arn: &str, context: &Value, wrapped: &[u8]) -> Result<[u8; 32], Error> {
    let mut hash = Sha256::new();
    hash.update(arn.as_bytes());
    hash.update([0]);
    hash.update(serde_json::to_vec(context)?);
    hash.update([0]);
    hash.update(wrapped);
    Ok(hash.finalize().into())
}

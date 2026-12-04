use super::*;

impl Discovery {
    /// Fetch an immutable deployment snapshot from the owning S3 service.
    #[cfg(feature = "lambda")]
    pub(crate) async fn s3_deployment(
        &self,
        ctx: &Context,
        bucket: &str,
        key: &str,
        version: Option<&str>,
    ) -> Result<Vec<u8>, Error> {
        let mut request = self
            .request(ctx, "s3")?
            .header("x-amz-expected-bucket-owner", &ctx.account)
            .header("x-aws-emulated-source-region", &ctx.region)
            .build()
            .map_err(|e| Error::internal(e.to_string()))?;
        *request.method_mut() = reqwest::Method::GET;
        request
            .url_mut()
            .path_segments_mut()
            .map_err(|_| Error::internal("Invalid S3 endpoint"))?
            .clear()
            .push(bucket)
            .push(key);
        if let Some(version) = version {
            request
                .url_mut()
                .query_pairs_mut()
                .append_pair("versionId", version);
        }
        let mut response = self
            .client
            .execute(request)
            .await
            .map_err(|e| Error::internal(format!("Calling local s3: {e}")))?;
        let status = response.status();
        let limit = if status == reqwest::StatusCode::OK {
            128 * 1024 * 1024
        } else {
            64 * 1024
        };
        if response
            .content_length()
            .is_some_and(|size| size > limit as u64)
        {
            return Err(Error::new(
                "InvalidParameterValueException",
                "S3 deployment response exceeds the size limit",
            ));
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|e| Error::internal(format!("Reading local s3: {e}")))?
        {
            if bytes.len() + chunk.len() > limit {
                return Err(Error::new(
                    "InvalidParameterValueException",
                    "S3 deployment response exceeds the size limit",
                ));
            }
            bytes.extend_from_slice(&chunk);
        }
        if status == reqwest::StatusCode::OK {
            return Ok(bytes);
        }
        let text = String::from_utf8_lossy(&bytes);
        let document = roxmltree::Document::parse(&text).ok();
        let field = |name| {
            document.as_ref().and_then(|doc| {
                doc.descendants()
                    .find(|n| n.has_tag_name(name))
                    .and_then(|n| n.text())
            })
        };
        let mut error = Error::new(
            field("Code").unwrap_or("InternalError"),
            field("Message").unwrap_or("Local S3 deployment read failed"),
        );
        error.status = if status.is_success() {
            reqwest::StatusCode::INTERNAL_SERVER_ERROR
        } else {
            status
        };
        Err(error)
    }

    pub async fn s3_bucket(&self, ctx: &Context, bucket: &str) -> Result<(), Error> {
        let mut request = self
            .request(ctx, "s3")?
            .header("x-amz-expected-bucket-owner", &ctx.account)
            .header("x-aws-emulated-source-region", &ctx.region)
            .build()
            .map_err(|error| Error::internal(error.to_string()))?;
        *request.method_mut() = reqwest::Method::HEAD;
        request
            .url_mut()
            .path_segments_mut()
            .map_err(|_| Error::internal("Invalid S3 endpoint"))?
            .clear()
            .push(bucket);
        let response = self
            .client
            .execute(request)
            .await
            .map_err(|error| Error::internal(format!("Calling local s3: {error}")))?;
        let status = response.status();
        if status == reqwest::StatusCode::OK
            && response
                .headers()
                .get("x-amz-bucket-region")
                .and_then(|v| v.to_str().ok())
                == Some(ctx.region.as_str())
        {
            return Ok(());
        }
        let mut error = Error::new(
            "InvalidArgumentException",
            "S3 destination must exist in this account and region",
        );
        if !status.is_success() {
            error.status = status;
        }
        Err(error)
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn s3_object(
        &self,
        ctx: &Context,
        bucket: &str,
        key: &str,
        data: Vec<u8>,
        encoding: Option<&str>,
        kms: Option<&str>,
    ) -> Result<(), Error> {
        self.s3_object_typed(
            ctx,
            bucket,
            key,
            data,
            encoding,
            kms,
            "application/octet-stream",
            None,
        )
        .await
    }

    pub(crate) async fn s3_object_typed(
        &self,
        ctx: &Context,
        bucket: &str,
        key: &str,
        data: Vec<u8>,
        encoding: Option<&str>,
        kms: Option<&str>,
        content_type: &str,
        cloudtrail_region: Option<&str>,
    ) -> Result<(), Error> {
        let mut builder = self
            .request(ctx, "s3")?
            .header("x-amz-expected-bucket-owner", &ctx.account)
            // The receiver checks region in the same transaction as the write,
            // including when a bucket was deleted and recreated after validation.
            .header("x-aws-emulated-source-region", &ctx.region)
            .header("content-type", content_type)
            .header("x-amz-checksum-algorithm", "CRC32")
            .body(data);
        if let Some(region) = cloudtrail_region {
            builder = builder
                .header("x-aws-emulated-cloudtrail-event-region", region)
                .header("user-agent", "cloudtrail.amazonaws.com");
        }
        if let Some(encoding) = encoding {
            builder = builder.header("content-encoding", encoding);
        }
        if let Some(kms) = kms {
            builder = builder
                .header("x-amz-server-side-encryption", "aws:kms")
                .header("x-amz-server-side-encryption-aws-kms-key-id", kms);
        }
        let mut request = builder
            .build()
            .map_err(|error| Error::internal(error.to_string()))?;
        *request.method_mut() = reqwest::Method::PUT;
        request
            .url_mut()
            .path_segments_mut()
            .map_err(|_| Error::internal("Invalid S3 endpoint"))?
            .clear()
            .push(bucket)
            .push(key);
        let response = self
            .client
            .execute(request)
            .await
            .map_err(|error| Error::internal(format!("Calling local s3: {error}")))?;
        let status = response.status();
        if status == reqwest::StatusCode::OK {
            return Ok(());
        }
        let body = response
            .text()
            .await
            .map_err(|error| Error::internal(format!("Reading local s3 response: {error}")))?;
        let parsed = roxmltree::Document::parse(&body).ok();
        let field = |name| {
            parsed.as_ref().and_then(|doc| {
                doc.descendants()
                    .find(|n| n.has_tag_name(name))
                    .and_then(|n| n.text())
            })
        };
        let mut error = Error::new(
            field("Code").unwrap_or("InternalError"),
            field("Message").unwrap_or("Local S3 write failed"),
        );
        error.status = if status.is_success() {
            reqwest::StatusCode::INTERNAL_SERVER_ERROR
        } else {
            status
        };
        Err(error)
    }
}

use super::*;

impl Discovery {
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

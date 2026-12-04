//! Browser POST uploads share the ordinary object write, encryption and versioning path.
use super::*;
use std::{collections::BTreeSet, io::Read};

pub(super) fn is_request(method: &Method, headers: &HeaderMap) -> bool {
    method == Method::POST
        && header(headers, "content-type")
            .split(';')
            .next()
            .is_some_and(|value| value.trim().eq_ignore_ascii_case("multipart/form-data"))
}

pub(super) struct Upload {
    pub ctx: Context,
    pub uri: Uri,
    pub headers: HeaderMap,
    pub body: Bytes,
    bucket: String,
    key: String,
    status: StatusCode,
    redirect: Option<url::Url>,
}

fn malformed() -> Error {
    s3_error(
        StatusCode::BAD_REQUEST,
        "MalformedPOSTRequest",
        "Invalid multipart form upload",
    )
}
fn denied(message: &str) -> Error {
    s3_error(StatusCode::FORBIDDEN, "AccessDenied", message)
}

impl Upload {
    pub fn parse(
        ctx: &Context,
        uri: &Uri,
        headers: &HeaderMap,
        body: &[u8],
    ) -> Result<Self, Error> {
        let content_type: mime::Mime = header(headers, "content-type")
            .parse()
            .map_err(|_| malformed())?;
        let boundary = content_type
            .get_param("boundary")
            .ok_or_else(malformed)?
            .as_str();
        if boundary.is_empty() || boundary.len() > 70 || uri.query().is_some() {
            return Err(malformed());
        }
        let path = decode(uri.path().trim_start_matches('/'))?;
        let (bucket, object) = bucket_key(ctx, &path, headers)?;
        if bucket.is_empty() || !object.is_empty() {
            return Err(malformed());
        }
        let mut form = ::multipart::server::Multipart::with_body(body, boundary);
        let mut fields = BTreeMap::new();
        let mut file = None;
        let mut filename = String::new();
        let mut field_bytes = 0;
        while let Some(mut entry) = form.read_entry().map_err(|_| malformed())? {
            // S3 requires the file to be the last field and accepts exactly one file.
            if file.is_some() {
                return Err(malformed());
            }
            let name = entry.headers.name.to_ascii_lowercase();
            if name == "file" {
                filename = entry.headers.filename.clone().unwrap_or_default();
                let mut bytes = Vec::new();
                entry
                    .data
                    .read_to_end(&mut bytes)
                    .map_err(|_| malformed())?;
                file = Some(Bytes::from(bytes));
            } else {
                let mut value = String::new();
                entry
                    .data
                    .take(20 * 1024 + 1)
                    .read_to_string(&mut value)
                    .map_err(|_| malformed())?;
                field_bytes += name.len() + value.len();
                if field_bytes > 20 * 1024 || fields.insert(name, value).is_some() {
                    return Err(malformed());
                }
            }
        }
        let body = file.ok_or_else(malformed)?;
        let key = fields.get("key").ok_or_else(malformed)?.replace(
            "${filename}",
            filename.rsplit(['/', '\\']).next().unwrap_or_default(),
        );
        if key.is_empty() || key.len() > 1024 {
            return Err(malformed());
        }
        fields.insert("key".into(), key.clone());
        if fields.get("bucket").is_some_and(|value| value != bucket) {
            return Err(denied("Bucket does not match upload target"));
        }
        fields.insert("bucket".into(), bucket.into());
        validate_policy(&fields, body.len())?;
        if fields.get("x-amz-algorithm").map(String::as_str) != Some("AWS4-HMAC-SHA256") {
            return Err(invalid("Only SigV4 POST uploads are supported"));
        }
        let credential = fields.get("x-amz-credential").ok_or_else(malformed)?;
        let scope: Vec<_> = credential.split('/').collect();
        let date = fields.get("x-amz-date").ok_or_else(malformed)?;
        if scope.len() != 5
            || scope[0].is_empty()
            || scope[1].len() != 8
            || scope[2].is_empty()
            || scope[3] != "s3"
            || scope[4] != "aws4_request"
            || date.get(..8) != Some(scope[1])
            || chrono::NaiveDateTime::parse_from_str(date, "%Y%m%dT%H%M%SZ").is_err()
        {
            return Err(malformed());
        }
        let signature = fields.get("x-amz-signature").ok_or_else(malformed)?;
        if signature.len() != 64 || !signature.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(malformed());
        }
        // Like ordinary S3 requests, resolve account/session credentials without claiming
        // general SigV4 signature or IAM policy enforcement.
        let mut object_headers = HeaderMap::new();
        object_headers.insert("authorization", format!("AWS4-HMAC-SHA256 Credential={credential}, SignedHeaders=host, Signature={signature}").parse().map_err(|_| malformed())?);
        for (name, value) in &fields {
            let target = match name.as_str() {
                "acl" => "x-amz-acl",
                "tagging" => return Err(Error::unsupported("POST object tagging")),
                "content-type"
                | "cache-control"
                | "content-disposition"
                | "content-encoding"
                | "expires" => name,
                "x-amz-security-token"
                | "x-amz-storage-class"
                | "x-amz-server-side-encryption"
                | "x-amz-server-side-encryption-aws-kms-key-id"
                | "x-amz-server-side-encryption-context" => name,
                name if name.starts_with("x-amz-meta-") => name,
                "key"
                | "bucket"
                | "policy"
                | "success_action_status"
                | "success_action_redirect"
                | "x-amz-algorithm"
                | "x-amz-credential"
                | "x-amz-signature"
                | "x-amz-date" => continue,
                name if name.starts_with("x-ignore-") => continue,
                _ => return Err(invalid("Unsupported POST form field")),
            };
            object_headers.insert(
                axum::http::HeaderName::from_bytes(target.as_bytes()).map_err(|_| malformed())?,
                value.parse().map_err(|_| malformed())?,
            );
        }
        if let Some(origin) = headers.get("origin") {
            object_headers.insert("origin", origin.clone());
        }
        let uri: Uri = format!(
            "/{bucket}/{}",
            percent_encoding::utf8_percent_encode(&key, URL_CHARS)
        )
        .parse()
        .map_err(|_| malformed())?;
        let ctx = Context::from_request(&object_headers, &uri, &ctx.endpoint);
        let status = match fields.get("success_action_status").map(String::as_str) {
            Some("200") => StatusCode::OK,
            Some("201") => StatusCode::CREATED,
            _ => StatusCode::NO_CONTENT,
        };
        let redirect = fields
            .get("success_action_redirect")
            .filter(|v| !v.is_empty())
            .map(|value| {
                url::Url::parse(value)
                    .ok()
                    .filter(|u| matches!(u.scheme(), "http" | "https") && u.host_str().is_some())
                    .ok_or_else(|| invalid("Invalid success_action_redirect"))
            })
            .transpose()?;
        Ok(Self {
            ctx,
            uri,
            headers: object_headers,
            body,
            bucket: bucket.into(),
            key,
            status,
            redirect,
        })
    }

    pub fn finish(self, mut response: Response) -> Response {
        if !response.status().is_success() {
            return response;
        }
        let etag = header(response.headers(), "etag").to_owned();
        if let Some(mut redirect) = self.redirect {
            redirect
                .query_pairs_mut()
                .append_pair("bucket", &self.bucket)
                .append_pair("key", &self.key)
                .append_pair("etag", &etag);
            response
                .headers_mut()
                .insert("location", redirect.as_str().parse().expect("URL header"));
            *response.status_mut() = StatusCode::SEE_OTHER;
            *response.body_mut() = axum::body::Body::empty();
        } else {
            *response.status_mut() = self.status;
            *response.body_mut() = if self.status == StatusCode::CREATED {
                response
                    .headers_mut()
                    .insert("content-type", "application/xml".parse().expect("header"));
                xml_response(
                    self.status,
                    "PostResponse",
                    &format!(
                        "{}{}{}{}",
                        field("Location", &format!("{}{}", self.ctx.endpoint, self.uri)),
                        field("Bucket", &self.bucket),
                        field("Key", &self.key),
                        field("ETag", &etag)
                    ),
                )
                .into_body()
            } else {
                axum::body::Body::empty()
            };
        }
        response.headers_mut().remove("content-length");
        response
    }
}

fn validate_policy(fields: &BTreeMap<String, String>, size: usize) -> Result<(), Error> {
    let policy = STANDARD
        .decode(fields.get("policy").ok_or_else(malformed)?)
        .map_err(|_| malformed())?;
    let policy: Value = serde_json::from_slice(&policy).map_err(|_| malformed())?;
    let expiration = policy["expiration"]
        .as_str()
        .and_then(|v| chrono::DateTime::parse_from_rfc3339(v).ok())
        .ok_or_else(malformed)?;
    if expiration <= chrono::Utc::now() {
        return Err(denied("POST policy has expired"));
    }
    let conditions = policy["conditions"].as_array().ok_or_else(malformed)?;
    let mut covered = BTreeSet::new();
    for condition in conditions {
        if let Some(object) = condition.as_object() {
            for (name, expected) in object {
                let name = name.to_ascii_lowercase();
                let expected = expected.as_str().ok_or_else(malformed)?;
                if fields.get(&name).map(String::as_str) != Some(expected) {
                    return Err(denied("POST policy condition failed"));
                }
                covered.insert(name);
            }
        } else {
            let parts = condition
                .as_array()
                .filter(|v| v.len() == 3)
                .ok_or_else(malformed)?;
            let operation = parts[0].as_str().ok_or_else(malformed)?;
            if operation == "content-length-range" {
                let min = parts[1].as_u64().ok_or_else(malformed)?;
                let max = parts[2]
                    .as_u64()
                    .filter(|max| *max >= min)
                    .ok_or_else(malformed)?;
                if (size as u64) < min || size as u64 > max {
                    return Err(denied("POST policy content-length-range failed"));
                }
            } else {
                let name = parts[1]
                    .as_str()
                    .and_then(|v| v.strip_prefix('$'))
                    .ok_or_else(malformed)?
                    .to_ascii_lowercase();
                let expected = parts[2].as_str().ok_or_else(malformed)?;
                let actual = fields.get(&name).map(String::as_str).unwrap_or_default();
                let matches = match operation {
                    "eq" => actual == expected,
                    "starts-with" if name == "content-type" => {
                        actual.split(',').all(|v| v.starts_with(expected))
                    }
                    "starts-with" => actual.starts_with(expected),
                    _ => return Err(malformed()),
                };
                if !matches {
                    return Err(denied("POST policy condition failed"));
                }
                covered.insert(name);
            }
        }
    }
    for name in fields.keys() {
        if !matches!(name.as_str(), "policy" | "x-amz-signature")
            && !name.starts_with("x-ignore-")
            && !covered.contains(name)
        {
            return Err(denied("POST form field is missing a policy condition"));
        }
    }
    Ok(())
}

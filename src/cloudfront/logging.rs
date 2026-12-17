//! Default viewer records. Capture response selection, without buffering streamed bodies.
use super::*;
use std::{net::SocketAddr, time::Instant};

pub(super) struct Record {
    ctx: Context,
    group: String,
    event: Value,
    timestamp: i64,
    started: Instant,
}

impl Record {
    pub(super) fn new(
        (doc, partition, account): &(Value, String, String),
        method: &Method,
        uri: &Uri,
        peer: Option<SocketAddr>,
        https: bool,
    ) -> Self {
        let timestamp = chrono::Utc::now();
        let raw = uri
            .path()
            .strip_prefix("/_cloudfront/")
            .map(|path| path.find('/').map(|i| &path[i..]).unwrap_or("/"))
            .unwrap_or(uri.path());
        // Bound automatic capture; never retain queries, cookies, request bodies,
        // Authorization, Referer, or untrusted forwarded identity headers.
        let mut end = raw.len().min(4096);
        while !raw.is_char_boundary(end) {
            end -= 1;
        }
        Self {
            ctx: Context {
                account: account.clone(),
                region: match partition.as_str() {
                    "aws-cn" => "cn-north-1",
                    "aws-us-gov" => "us-gov-west-1",
                    _ => "us-east-1",
                }
                .into(),
                endpoint: String::new(),
                identity: None,
                access_key: String::new(),
            },
            group: format!("/aws/cloudfront/{}", text(doc, "Id")),
            event: json!({
                "eventType": "viewer-response", "timestamp": timestamp.to_rfc3339(),
                "distributionId": text(doc, "Id"), "method": method.as_str(),
                "path": &raw[..end], "pathTruncated": end < raw.len(),
                "scheme": if https { "https" } else { "http" },
                "clientIp": peer.map(|peer| peer.ip().to_string()),
            }),
            timestamp: timestamp.timestamp_millis(),
            started: Instant::now(),
        }
    }

    pub(super) fn finish(mut self, store: &Store, mut response: Response) -> Response {
        let request_id = response
            .headers()
            .get("x-amz-cf-id")
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned)
            .unwrap_or_else(etag);
        response.headers_mut().insert(
            "x-amz-cf-id",
            request_id.parse().expect("CloudFront request identifier"),
        );
        self.event["requestId"] = json!(request_id);
        self.event["status"] = json!(response.status().as_u16());
        self.event["responseReadyMs"] = json!(self.started.elapsed().as_secs_f64() * 1000.0);
        let result = (|| -> Result<(), Error> {
            let db = store.lock()?;
            let tx = db.unchecked_transaction()?;
            crate::native_logs::write(
                &tx,
                &self.ctx,
                &self.group,
                "access",
                &[json!({"timestamp":self.timestamp,"message":self.event.to_string()})],
                !cfg!(feature = "logs"),
            )?;
            #[cfg(feature = "cloudwatch")]
            super::monitoring::record(&tx, &self.ctx, text(&self.event, "distributionId"), response.status().as_u16())?;
            tx.commit()?;
            Ok(())
        })();
        if let Err(error) = result {
            tracing::warn!(%error, group = %self.group, "CloudFront viewer log capture failed");
        }
        response
    }
}

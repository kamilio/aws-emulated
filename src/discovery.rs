//! Resolve separately running services from the launcher's endpoint publication.
use crate::{Context, Error};
use serde_json::Value;
use std::{path::PathBuf, time::Duration};

pub struct Discovery {
    path: PathBuf,
    client: reqwest::Client,
}

impl Discovery {
    pub fn new(path: impl Into<PathBuf>) -> Result<Self, Error> {
        Ok(Self {
            path: path.into(),
            client: reqwest::Client::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .connect_timeout(Duration::from_secs(2))
                .timeout(Duration::from_secs(5))
                .build()
                .map_err(|error| Error::internal(error.to_string()))?,
        })
    }

    // Resolve each request again: independently restarted services can change ports.
    pub async fn json(
        &self,
        ctx: &Context,
        service: &str,
        target: &str,
        input: &Value,
    ) -> Result<Value, Error> {
        let bytes = std::fs::read(&self.path).map_err(|error| {
            if error.kind() == std::io::ErrorKind::NotFound {
                Error::new(
                    "ServiceDisabled",
                    "Local service discovery is not available",
                )
            } else {
                Error::internal(format!("Reading service discovery: {error}"))
            }
        })?;
        let publication: Value = serde_json::from_slice(&bytes)?;
        let endpoint = publication["services"][service]
            .as_str()
            .ok_or_else(|| Error::new("ServiceDisabled", format!("No local {service} endpoint")))?;
        let endpoint =
            url::Url::parse(endpoint).map_err(|error| Error::internal(error.to_string()))?;
        // Discovery is local IPC. Never fall through to AWS, a proxy or a redirect.
        if endpoint.scheme() != "http"
            || !matches!(endpoint.host(), Some(url::Host::Ipv4(ip)) if ip.is_loopback())
                && !matches!(endpoint.host(), Some(url::Host::Ipv6(ip)) if ip.is_loopback())
            || endpoint.path() != "/"
            || endpoint.query().is_some()
            || endpoint.fragment().is_some()
            || !endpoint.username().is_empty()
            || endpoint.password().is_some()
        {
            return Err(Error::internal(
                "Service discovery requires a loopback HTTP origin",
            ));
        }
        let response = self.client.post(endpoint)
            .header("content-type", "application/x-amz-json-1.0")
            .header("x-amz-target", target)
            // The local AWS wire protocol selects account/region from the credential scope.
            .header("authorization", format!("AWS4-HMAC-SHA256 Credential={}/19700101/{}/{service}/aws4_request, SignedHeaders=host, Signature=local", ctx.account, ctx.region))
            .json(input).send().await
            .map_err(|error| Error::internal(format!("Calling local {service}: {error}")))?;
        let status = response.status();
        let body: Value = response.json().await.map_err(|error| {
            Error::internal(format!("Reading local {service} response: {error}"))
        })?;
        if !status.is_success() {
            let mut error = Error::new(
                body["__type"]
                    .as_str()
                    .unwrap_or("InternalError")
                    .rsplit('#')
                    .next()
                    .unwrap_or("InternalError"),
                body["message"]
                    .as_str()
                    .or_else(|| body["Message"].as_str())
                    .unwrap_or("Local service request failed"),
            );
            error.status = status;
            return Err(error);
        }
        Ok(body)
    }
}

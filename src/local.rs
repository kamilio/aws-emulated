//! CLI access to the local emulator, never to an upstream AWS endpoint.
use serde_json::Value;
use std::{path::PathBuf, time::Duration};

pub(crate) type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

#[derive(Clone, clap::Args)]
#[group(id = "LocalConnection")]
pub(crate) struct Args {
    #[arg(long)]
    endpoint: Option<String>,
    #[arg(long, env = "AWS_CA_BUNDLE")]
    ca_bundle: Option<PathBuf>,
    #[arg(long, env = "AWS_MOCK_ACCOUNT", default_value = "000000000000")]
    account: String,
    #[arg(long, env = "AWS_REGION", default_value = "us-east-1")]
    region: String,
}

pub(crate) struct Client {
    pub endpoint: url::Url,
    pub http: reqwest::Client,
    account: String,
    region: String,
}

impl Args {
    pub fn client(self, service: &str) -> Result<Client> {
        let address = self
            .endpoint
            .or_else(|| std::env::var(format!("AWS_ENDPOINT_URL_{}", service.to_uppercase())).ok())
            .or_else(|| std::env::var("AWS_ENDPOINT_URL").ok())
            .ok_or("Set AWS_ENDPOINT_URL or pass --endpoint")?;
        let endpoint = url::Url::parse(&address)?;
        if !matches!(endpoint.scheme(), "http" | "https")
            || !(matches!(endpoint.host(), Some(url::Host::Ipv4(ip)) if ip.is_loopback())
                || matches!(endpoint.host(), Some(url::Host::Ipv6(ip)) if ip.is_loopback())
                || endpoint.host_str() == Some("localhost"))
            || endpoint.path() != "/"
            || endpoint.query().is_some()
            || endpoint.fragment().is_some()
            || !endpoint.username().is_empty()
            || endpoint.password().is_some()
        {
            return Err("Local commands require a loopback emulator origin".into());
        }
        let mut http = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(30));
        if let Some(path) = self.ca_bundle {
            for certificate in reqwest::Certificate::from_pem_bundle(&std::fs::read(path)?)? {
                http = http.add_root_certificate(certificate);
            }
        }
        Ok(Client {
            endpoint,
            http: http.build()?,
            account: self.account,
            region: self.region,
        })
    }
}

impl Client {
    pub async fn json(&self, service: &str, target: &str, input: Value) -> Result<Value> {
        // The same account bootstrap identity used by local service discovery.
        let response = self.http.post(self.endpoint.clone())
            .header("authorization", format!("AWS4-HMAC-SHA256 Credential={}/19700101/{}/{service}/aws4_request, SignedHeaders=host, Signature=local", self.account, self.region))
            .header("content-type", "application/x-amz-json-1.1")
            .header("x-amz-target", target).json(&input).send().await?;
        let status = response.status();
        let body = response.text().await?;
        if !status.is_success() {
            return Err(format!("{target} failed ({status}): {body}").into());
        }
        Ok(serde_json::from_str(&body)?)
    }
}

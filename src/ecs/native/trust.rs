//! Add the local public roots to a stopped container's writable image layer.
//! The image, host trust store, application entrypoint and runtime user stay intact.
use super::*;
use tokio::io::AsyncWriteExt;

pub(in crate::ecs) const BUNDLE: &str = "/etc/aws-emulated/ca.pem";
pub(in crate::ecs) const VARIABLES: [&str; 5] = [
    "NODE_EXTRA_CA_CERTS",
    "AWS_CA_BUNDLE",
    "SSL_CERT_FILE",
    "REQUESTS_CA_BUNDLE",
    "PGSSLROOTCERT",
];

impl Native {
    pub(in crate::ecs) async fn trust(
        &self,
        name: &str,
        container: &Value,
        internal: &Value,
        inspected: &Value,
    ) -> Result<(), Error> {
        let mut endpoint = url::Url::parse(required(internal, "endpoint")?)
            .map_err(|_| invalid("Invalid ECS endpoint"))?;
        // Bootstrap trust only from the local owner, over its dual HTTP/TLS socket.
        // Never disable verification or follow a redirect to obtain trust material.
        if !endpoint.host_str().is_some_and(|host| {
            host == "localhost"
                || host
                    .parse::<std::net::IpAddr>()
                    .is_ok_and(|ip| ip.is_loopback())
        }) {
            return Ok(());
        }
        let port = endpoint.port_or_known_default();
        endpoint
            .set_scheme("http")
            .map_err(|_| invalid("Invalid ECS endpoint"))?;
        endpoint
            .set_port(port)
            .map_err(|_| invalid("Invalid ECS endpoint"))?;
        endpoint.set_path("/_aws/ca.pem");
        endpoint.set_query(None);
        let response = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(10))
            .build()
            .map_err(|e| Error::internal(e.to_string()))?
            .get(endpoint)
            .send()
            .await
            .and_then(reqwest::Response::error_for_status)
            .map_err(|e| Error::internal(format!("Cannot obtain local task trust: {e}")))?;
        let bundle = response
            .text()
            .await
            .map_err(|e| Error::internal(e.to_string()))?;
        if bundle.len() > 1024 * 1024
            || bundle.contains("PRIVATE KEY")
            || !bundle.is_empty() && !bundle.contains("-----BEGIN CERTIFICATE-----")
        {
            return Err(Error::internal("Invalid public task trust bundle"));
        }
        let mut paths = BTreeSet::new();
        for env in inspected["Config"]["Env"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
        {
            if let Some((key, path)) = env.split_once('=')
                && VARIABLES.contains(&key)
                && !(key == "PGSSLROOTCERT" && path == "system")
            {
                paths.insert(path.to_owned());
            }
        }
        // An init container may read the same CA file as a sibling using the same
        // image, before writing its configuration to a shared task volume.
        for sibling in internal["definition"]["containerDefinitions"]
            .as_array()
            .into_iter()
            .flatten()
        {
            if sibling["image"] == container["image"] {
                for env in sibling["environment"].as_array().into_iter().flatten() {
                    if env["name"]
                        .as_str()
                        .is_some_and(|key| VARIABLES.contains(&key))
                        && !(env["name"] == "PGSSLROOTCERT" && env["value"] == "system")
                    {
                        paths.insert(required(env, "value")?.to_owned());
                    }
                }
            }
        }
        let input = json!({"container":name,"bundle":bundle,"paths":paths,"default":BUNDLE});
        let mut command = crate::docker::ssh(&self.root, self.ssh);
        command
            .arg(format!(
                "python3 -c '{}'",
                include_str!("trust.py").replace('\'', "'\"'\"'")
            ))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        let mut child = command.spawn().map_err(io)?;
        child
            .stdin
            .take()
            .expect("piped input")
            .write_all(input.to_string().as_bytes())
            .await
            .map_err(io)?;
        let result = tokio::time::timeout(Duration::from_secs(30), child.wait_with_output())
            .await
            .map_err(|_| Error::internal("Task trust setup timed out"))?
            .map_err(io)?;
        if !result.status.success() {
            return Err(Error::internal(format!(
                "Cannot prepare local task trust: {}",
                String::from_utf8_lossy(&result.stderr)
                    .chars()
                    .take(2000)
                    .collect::<String>()
            )));
        }
        Ok(())
    }
}

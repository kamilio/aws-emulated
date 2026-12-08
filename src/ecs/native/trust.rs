//! Add the local public roots to a stopped container's writable image layer.
//! The image, host trust store, application entrypoint and runtime user stay intact.
use super::*;
use std::collections::BTreeMap;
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
        let bundle = bundle(internal).await?;
        if bundle.is_empty() {
            return Ok(());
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

async fn bundle(internal: &Value) -> Result<String, Error> {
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
        return Ok(String::new());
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
    Ok(bundle)
}

// PEM-valued trust settings also occur in task definitions, overrides, secrets,
// and image ENV. Only complete bundles of CA certificates qualify: never leaf
// identities, private keys, JSON, or arbitrary application strings.
fn ca_bundle(value: &str) -> bool {
    let mut rest = value.trim().as_bytes();
    let mut count = 0;
    while !rest.is_empty() {
        if !rest.starts_with(b"-----BEGIN CERTIFICATE-----") {
            return false;
        }
        let Ok((remaining, pem)) = x509_parser::pem::parse_x509_pem(rest) else {
            return false;
        };
        let Ok(cert) = pem.parse_x509() else {
            return false;
        };
        if !cert
            .basic_constraints()
            .ok()
            .flatten()
            .is_some_and(|v| v.value.ca)
        {
            return false;
        }
        count += 1;
        rest = remaining.trim_ascii();
    }
    count > 0
}

pub(in crate::ecs) async fn environment(
    config: &mut Value,
    image: &Value,
    internal: &Value,
) -> Result<(), Error> {
    let explicit = config["Env"].as_array().cloned().unwrap_or_default();
    let candidates = explicit
        .iter()
        .chain(image["Config"]["Env"].as_array().into_iter().flatten());
    let mut roots = BTreeMap::new();
    for value in candidates.filter_map(Value::as_str) {
        if let Some((key, value)) = value.split_once('=') {
            // Explicit task values win over image defaults, including non-PEM overrides.
            if roots.contains_key(key) {
                continue;
            }
            roots.insert(key.to_owned(), value.to_owned());
        }
    }
    roots.retain(|_, value| ca_bundle(value));
    if roots.is_empty() {
        return Ok(());
    }
    let local = bundle(internal).await?;
    if local.is_empty() {
        return Ok(());
    }
    let env = config["Env"].as_array_mut().expect("environment");
    for (key, value) in roots {
        let prefix = format!("{key}=");
        env.retain(|entry| {
            !entry
                .as_str()
                .is_some_and(|entry| entry.starts_with(&prefix))
        });
        let combined = if value.contains(local.trim()) {
            value
        } else {
            format!("{}\n{local}", value.trim_end())
        };
        env.push(json!(format!("{prefix}{combined}")));
    }
    Ok(())
}

#[cfg(all(test, feature = "cli"))]
mod tests {
    use super::*;

    fn certificate(ca: bool) -> String {
        let mut params = rcgen::CertificateParams::new(vec!["local.test".into()]).unwrap();
        if ca {
            params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        }
        params
            .self_signed(&rcgen::KeyPair::generate().unwrap())
            .unwrap()
            .pem()
    }

    #[test]
    fn only_complete_ca_bundles_qualify() {
        let ca = certificate(true);
        assert!(ca_bundle(&ca));
        assert!(ca_bundle(&format!("  {ca}\n{ca}\n")));
        for input in [
            String::new(),
            certificate(false),
            format!("{ca}garbage"),
            format!("{{\"ca\":{ca:?}}}"),
            format!("{ca}-----BEGIN PRIVATE KEY-----"),
            "-----BEGIN CERTIFICATE-----\ninvalid\n-----END CERTIFICATE-----".into(),
        ] {
            assert!(!ca_bundle(&input));
        }
    }

    #[tokio::test]
    async fn inline_roots_preserve_task_precedence_and_image_values() {
        let public = certificate(true);
        let local = certificate(true);
        let leaf = certificate(false);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let served = local.clone();
        let server = tokio::spawn(async move {
            axum::serve(
                listener,
                axum::Router::new().route(
                    "/_aws/ca.pem",
                    axum::routing::get(move || {
                        let value = served.clone();
                        async move { value }
                    }),
                ),
            )
            .await
            .unwrap();
        });
        let image = json!({"Config":{"Env":[format!("IMAGE_CA={public}"),format!("OVERRIDE_CA={public}")]}});
        let mut config = json!({"Env":[format!("DATABASE_CA={public}"),"OVERRIDE_CA=disabled",format!("IDENTITY={leaf}"),"TOKEN=unchanged"]});
        let original_image = image.clone();
        environment(&mut config, &image, &json!({"endpoint":endpoint}))
            .await
            .unwrap();
        let env = config["Env"].as_array().unwrap();
        for key in ["DATABASE_CA", "IMAGE_CA"] {
            let value = env
                .iter()
                .filter_map(Value::as_str)
                .find(|v| v.starts_with(&format!("{key}=")))
                .unwrap();
            assert!(value.contains(&public) && value.contains(&local));
        }
        for expected in [
            "OVERRIDE_CA=disabled".to_owned(),
            format!("IDENTITY={leaf}"),
            "TOKEN=unchanged".into(),
        ] {
            assert!(env.contains(&json!(expected)));
        }
        let once = config.clone();
        environment(&mut config, &image, &json!({"endpoint":endpoint}))
            .await
            .unwrap();
        assert_eq!(config, once);
        assert_eq!(image, original_image);
        server.abort();
    }
}

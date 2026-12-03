use rusqlite::OptionalExtension;
use super::*;
use tokio_rustls::rustls::{
    self, ServerConfig, SupportedCipherSuite, SupportedProtocolVersion,
    server::{ClientHello, ResolvesServerCert},
    sign::CertifiedKey,
};
use x509_parser::prelude::*;

pub(super) const DEFAULT_POLICY: &str = "ELBSecurityPolicy-2016-08";
const POLICIES: &[&str] = &[
    DEFAULT_POLICY,
    "ELBSecurityPolicy-TLS-1-2-2017-01",
    "ELBSecurityPolicy-FS-1-2-Res-2020-10",
    "ELBSecurityPolicy-TLS13-1-2-2021-06",
    "ELBSecurityPolicy-TLS13-1-2-Res-2021-06",
    "ELBSecurityPolicy-TLS13-1-3-2021-06",
];
fn versions(name: &str) -> Result<Vec<&'static SupportedProtocolVersion>, Error> {
    if !POLICIES.contains(&name) {
        return Err(Error::new(
            "SSLPolicyNotFound",
            "Unsupported local TLS policy",
        ));
    }
    if name == "ELBSecurityPolicy-TLS13-1-3-2021-06" {
        Ok(vec![&rustls::version::TLS13])
    } else if name.contains("TLS13") {
        Ok(vec![&rustls::version::TLS13, &rustls::version::TLS12])
    } else {
        Ok(vec![&rustls::version::TLS12])
    }
}
fn suites(name: &str) -> Result<Vec<SupportedCipherSuite>, Error> {
    use rustls::crypto::ring::cipher_suite::*;
    let versions = versions(name)?;
    let mut suites = vec![];
    if versions.contains(&&rustls::version::TLS13) {
        suites.extend([
            TLS13_AES_128_GCM_SHA256,
            TLS13_AES_256_GCM_SHA384,
            TLS13_CHACHA20_POLY1305_SHA256,
        ])
    }
    if versions.contains(&&rustls::version::TLS12) {
        suites.extend([
            TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256,
            TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256,
            TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384,
            TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384,
        ])
    }
    Ok(suites)
}
fn cipher_name(suite: SupportedCipherSuite) -> &'static str {
    use rustls::CipherSuite::*;
    match suite.suite() {
        TLS13_AES_128_GCM_SHA256 => "TLS_AES_128_GCM_SHA256",
        TLS13_AES_256_GCM_SHA384 => "TLS_AES_256_GCM_SHA384",
        TLS13_CHACHA20_POLY1305_SHA256 => "TLS_CHACHA20_POLY1305_SHA256",
        TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256 => "ECDHE-ECDSA-AES128-GCM-SHA256",
        TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256 => "ECDHE-RSA-AES128-GCM-SHA256",
        TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384 => "ECDHE-ECDSA-AES256-GCM-SHA384",
        TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384 => "ECDHE-RSA-AES256-GCM-SHA384",
        _ => unreachable!("configured suite"),
    }
}
pub(super) fn policies(ctx: &Context, input: &Value) -> Result<Value, Error> {
    let names = strings(input, "Names");
    for name in &names {
        versions(name)?;
    }
    let rows=POLICIES.iter().filter(|name|names.is_empty() || names.iter().any(|n|n==**name)).map(|name|{
        let protocols=versions(name)?.iter().map(|v|if v.version==rustls::ProtocolVersion::TLSv1_3{"TLSv1.3"}else{"TLSv1.2"}).collect::<Vec<_>>();
        let ciphers=suites(name)?.iter().enumerate().map(|(i,s)|json!({"Name":cipher_name(*s),"Priority":i+1})).collect::<Vec<_>>();
        Ok(json!({"Name":name,"SslProtocols":protocols,"Ciphers":ciphers,"SupportedLoadBalancerTypes":["application","network"]}))
    }).collect::<Result<Vec<_>,Error>>()?;
    page(ctx, "DescribeSSLPolicies", input, "SslPolicies", rows)
}
fn identity(db: &Connection, ctx: &Context, arn: &str, checked: &Value) -> Result<CertifiedKey, Error> {
    let missing = || Error::new("CertificateNotFound", "The specified certificate does not exist.");
    if arn.starts_with(&format!("arn:{}:iam::{}:server-certificate/", ctx.partition(), ctx.account)) {
        let document = if checked["iamRemote"] == true {
            json!({"Material":checked["materials"].get(arn).ok_or_else(missing)?})
        } else {
            let exists: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='iam_resources')", [], |row| row.get(0))?;
            if !exists { return Err(missing()); }
            let row: Option<String> = db.query_row("SELECT document FROM iam_resources WHERE account=?1 AND partition=?2 AND kind='ServerCertificate' AND name=?3", params![ctx.account, ctx.partition(), arn.rsplit('/').next().unwrap_or_default()], |row| row.get(0)).optional()?;
            let document: Value = serde_json::from_str(&row.ok_or_else(missing)?)?;
            if document["ServerCertificateMetadata"]["Arn"] != arn { return Err(missing()); }
            document
        };
        let key = aws_mock::elbv2_catalog::certified_key(&document["Material"])
            .map_err(|e| Error::new("UnsupportedCertificate", e.message))?;
        let (_, leaf) = X509Certificate::from_der(&key.cert[0])
            .map_err(|_| Error::new("UnsupportedCertificate", "Invalid stored certificate"))?;
        if !leaf.validity().is_valid() { return Err(Error::new("UnsupportedCertificate", "Certificate is expired or not yet valid")); }
        return Ok(key);
    }
    if checked["acmRemote"] == true {
        let material = checked["materials"].get(arn).ok_or_else(missing)?;
        return aws_mock::elbv2_catalog::certified_key(material).map_err(certificate_error);
    }
    #[cfg(feature = "acm")]
    { aws_mock::acm::identity(db, ctx, arn).map_err(certificate_error) }
    #[cfg(not(feature = "acm"))]
    { Err(Error::unsupported("Restore ACM to use the saved local certificate catalog")) }
}
pub(super) fn certificate_error(e: Error) -> Error {
    match e.code.as_str() {
        "ResourceNotFoundException" | "NoSuchEntity" => Error::new("CertificateNotFound", "The specified certificate does not exist."),
        "ValidationException" | "ValidationError" => Error::new("UnsupportedCertificate", e.message),
        _ => e,
    }
}

pub(super) fn validate(
    db: &Connection,
    ctx: &Context,
    listener: &mut Value,
    input: &Value,
    checked: &Value,
) -> Result<(), Error> {
    if listener["Protocol"] != "TLS" && input.get("AlpnPolicy").is_some() {
        return Err(invalid("ALPN policies require a TLS listener"));
    }
    if listener["Protocol"] == "TLS" {
        if let Some(policy) = input.get("AlpnPolicy") {
            if policy.as_array().is_none_or(|a| {
                a.len() != 1
                    || !matches!(
                        a[0].as_str(),
                        Some(
                            "None" | "HTTP1Only" | "HTTP2Only" | "HTTP2Optional" | "HTTP2Preferred"
                        )
                    )
            }) {
                return Err(invalid("Invalid ALPN policy"));
            }
            listener["AlpnPolicy"] = policy.clone();
        }
    } else {
        listener
            .as_object_mut()
            .expect("listener")
            .remove("AlpnPolicy");
    }
    if matches!(listener["Protocol"].as_str(), Some("HTTP" | "TCP")) {
        if input.get("SslPolicy").is_some() {
            return Err(invalid("Plaintext listeners cannot specify TLS policies"));
        }
        for key in ["Certificates", "SslPolicy"] {
            listener.as_object_mut().expect("listener").remove(key);
        }
        return Ok(());
    }
    if let Some(certs) = input.get("Certificates") {
        let certs = certs
            .as_array()
            .filter(|c| c.len() == 1)
            .ok_or_else(|| invalid("Exactly one default certificate is required"))?;
        let arn = required(&certs[0], "CertificateArn")?;
        identity(db, ctx, arn, checked)?;
        // Additional SNI certificates are retained when the default is replaced.
        let old = list(listener, "Certificates");
        let mut updated = vec![json!({"CertificateArn":arn})];
        updated.extend(old.into_iter().skip(1));
        listener["Certificates"] = json!(updated);
    }
    if list(listener, "Certificates").is_empty() {
        return Err(Error::new("InvalidConfigurationRequest", "A TLS listener requires a default certificate"));
    }
    if let Some(policy) = input.get("SslPolicy") {
        listener["SslPolicy"] = policy.clone()
    }
    if listener.get("SslPolicy").is_none() {
        listener["SslPolicy"] = json!(DEFAULT_POLICY)
    }
    versions(required(listener, "SslPolicy")?)?;
    for cert in list(listener, "Certificates") {
        identity(db, ctx, required(&cert, "CertificateArn")?, checked)?;
    }
    Ok(())
}
pub(super) fn update_certificates(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
    checked: &Value,
) -> Result<Value, Error> {
    let (mut listener, mut private) = load(db, ctx, "listener", required(input, "ListenerArn")?)?;
    if !matches!(listener["Protocol"].as_str(), Some("HTTPS" | "TLS")) {
        return Err(Error::new(
            "InvalidConfigurationRequest",
            "Listener does not use TLS",
        ));
    }
    let mut certs = list(&listener, "Certificates");
    if action == "DescribeListenerCertificates" {
        for (index, cert) in certs.iter_mut().enumerate() {
            cert["IsDefault"] = json!(index == 0)
        }
        return page(ctx, action, input, "Certificates", certs);
    }
    let selected = list(input, "Certificates");
    if selected.len() != 1 {
        return Err(invalid("Specify exactly one certificate"));
    }
    let arn = required(&selected[0], "CertificateArn")?;
    if action == "AddListenerCertificates" {
        identity(db, ctx, arn, checked)?;
        if !certs.iter().skip(1).any(|c| c["CertificateArn"] == arn) {
            if certs.len() >= 26 {
                return Err(Error::new(
                    "TooManyCertificates",
                    "At most 25 additional certificates are supported",
                ));
            }
            certs.push(json!({"CertificateArn":arn}));
        }
    } else {
        if certs[0]["CertificateArn"] == arn
            && !certs.iter().skip(1).any(|c| c["CertificateArn"] == arn)
        {
            return Err(Error::new(
                "OperationNotPermitted",
                "The default certificate cannot be removed",
            ));
        }
        certs = certs
            .into_iter()
            .enumerate()
            .filter_map(|(i, c)| (i == 0 || c["CertificateArn"] != arn).then_some(c))
            .collect();
    }
    listener["Certificates"] = json!(certs);
    super::certificate_catalog::save(&mut private, checked);
    save(db, ctx, "listener", &listener, &private)?;
    if action == "AddListenerCertificates" {
        Ok(json!({"Certificates":[{"CertificateArn":arn,"IsDefault":false}]}))
    } else {
        Ok(json!({}))
    }
}
#[derive(Debug)]
struct Certificates {
    suites: Vec<SupportedCipherSuite>,
    entries: Vec<(Vec<String>, Arc<CertifiedKey>)>,
}
fn matches(pattern: &str, host: &str) -> bool {
    if let Some(suffix) = pattern.strip_prefix("*.") {
        host.split_once('.')
            .is_some_and(|(label, rest)| !label.is_empty() && rest.eq_ignore_ascii_case(suffix))
    } else {
        pattern.eq_ignore_ascii_case(host)
    }
}
impl ResolvesServerCert for Certificates {
    fn resolve(&self, hello: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        if let Some(host) = hello.server_name() {
            let mut candidates = self
                .entries
                .iter()
                .filter(|(names, key)| {
                    names.iter().any(|name| matches(name, host))
                        && key.key.choose_scheme(hello.signature_schemes()).is_some()
                        && self.suites.iter().any(|suite| {
                            hello.cipher_suites().contains(&suite.suite())
                                && suite.usable_for_signature_algorithm(key.key.algorithm())
                        })
                })
                .collect::<Vec<_>>();
            candidates
                .sort_by_key(|(_, key)| key.key.algorithm() != rustls::SignatureAlgorithm::ECDSA);
            if let Some((_, key)) = candidates.first() {
                return Some(key.clone());
            }
        }
        self.entries.first().map(|(_, key)| key.clone())
    }
}
pub(super) fn configuration(
    db: &Connection,
    ctx: &Context,
    listener: &Value,
    http2: bool,
    checked: &Value,
) -> Result<Arc<ServerConfig>, Error> {
    let policy = required(listener, "SslPolicy")?;
    let mut provider = rustls::crypto::ring::default_provider();
    provider.cipher_suites = suites(policy)?;
    let mut entries = vec![];
    for cert in list(listener, "Certificates") {
        let key = identity(db, ctx, required(&cert, "CertificateArn")?, checked)?;
        let (_, parsed) = X509Certificate::from_der(&key.cert[0])
            .map_err(|_| Error::internal("Invalid stored certificate"))?;
        let mut names = vec![];
        if let Some(san) = parsed
            .subject_alternative_name()
            .map_err(|_| Error::internal("Invalid stored SANs"))?
        {
            for name in &san.value.general_names {
                if let GeneralName::DNSName(name) = name {
                    names.push(name.to_string())
                }
            }
        }
        entries.push((names, Arc::new(key)));
    }
    let suites = provider.cipher_suites.clone();
    let mut config = ServerConfig::builder_with_provider(Arc::new(provider))
        .with_protocol_versions(&versions(policy)?)
        .map_err(|e| Error::internal(e.to_string()))?
        .with_no_client_auth()
        .with_cert_resolver(Arc::new(Certificates { entries, suites }));
    config.alpn_protocols = if listener["Protocol"] == "TLS" {
        match listener["AlpnPolicy"][0].as_str().unwrap_or("None") {
            "HTTP1Only" => vec![b"http/1.1".to_vec(), b"http/1.0".to_vec()],
            "HTTP2Only" => vec![b"h2".to_vec()],
            "HTTP2Optional" => vec![b"http/1.1".to_vec(), b"http/1.0".to_vec(), b"h2".to_vec()],
            "HTTP2Preferred" => vec![b"h2".to_vec(), b"http/1.1".to_vec(), b"http/1.0".to_vec()],
            _ => vec![],
        }
    } else if http2 {
        vec![b"h2".to_vec(), b"http/1.1".to_vec()]
    } else {
        vec![b"http/1.1".to_vec()]
    };
    Ok(Arc::new(config))
}

pub(super) fn public_listener(mut listener: Value) -> Value {
    if let Some(certs) = listener
        .get_mut("Certificates")
        .and_then(Value::as_array_mut)
    {
        certs.truncate(1);
    }
    listener
}

//! Persistent imported certificates, independently selectable from other services.
mod export;
mod issuance;
use crate::{Context, Error, Store};
use base64::{
    Engine,
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use tokio_rustls::rustls::{
    self,
    pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
};
use x509_parser::{prelude::*, public_key::PublicKey};

fn invalid(message: impl Into<String>) -> Error {
    Error::new("ValidationException", message)
}
fn required<'a>(input: &'a Value, key: &str) -> Result<&'a str, Error> {
    input[key]
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| invalid(format!("{key} is required")))
}
fn now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}
fn blob(input: &Value, key: &str, max: usize) -> Result<String, Error> {
    let bytes = STANDARD
        .decode(required(input, key)?)
        .map_err(|_| invalid(format!("Invalid {key} encoding")))?;
    if bytes.len() > max {
        return Err(invalid(format!("{key} exceeds {max} bytes")));
    }
    String::from_utf8(bytes).map_err(|_| invalid(format!("{key} must be PEM encoded")))
}
fn certificates(pem: &str) -> Result<Vec<CertificateDer<'static>>, Error> {
    let certs = CertificateDer::pem_slice_iter(pem.as_bytes())
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| invalid("Invalid PEM certificate"))?;
    if certs.is_empty() {
        return Err(invalid("Missing PEM certificate"));
    }
    Ok(certs)
}
/// Parse and match the private key to its leaf certificate. The chain is in TLS order.
pub fn certified_key(material: &Value) -> Result<rustls::sign::CertifiedKey, Error> {
    let mut certs = certificates(required(material, "Certificate")?)?;
    if let Some(chain) = material["CertificateChain"].as_str() {
        certs.extend(certificates(chain)?)
    }
    let key = PrivateKeyDer::from_pem_slice(required(material, "PrivateKey")?.as_bytes())
        .map_err(|_| invalid("Invalid or encrypted private key"))?;
    let provider = rustls::crypto::ring::default_provider();
    let key = rustls::sign::CertifiedKey::from_der(certs, key, &provider)
        .map_err(|_| invalid("Invalid private key or certificate/key mismatch"))?;
    key.keys_match()
        .map_err(|_| invalid("Certificate and private key do not match"))?;
    Ok(key)
}
fn metadata(material: &Value) -> Result<Value, Error> {
    let key = certified_key(material)?;
    if certificates(required(material, "Certificate")?)?.len() != 1 {
        return Err(invalid(
            "Certificate must contain exactly one leaf certificate",
        ));
    }
    let parsed = key
        .cert
        .iter()
        .map(|der| {
            let (rest, cert) =
                X509Certificate::from_der(der).map_err(|_| invalid("Invalid X.509 certificate"))?;
            if !rest.is_empty() {
                return Err(invalid("Trailing certificate data"));
            }
            Ok(cert)
        })
        .collect::<Result<Vec<_>, Error>>()?;
    for cert in &parsed {
        if !cert.validity().is_valid() {
            return Err(invalid("Certificate is expired or not yet valid"));
        }
    }
    for (index, pair) in parsed.windows(2).enumerate() {
        let repeated_self_signed =
            key.cert[index] == key.cert[index + 1] && pair[0].issuer() == pair[0].subject();
        if pair[0].issuer() != pair[1].subject()
            || (!pair[1].is_ca() && !repeated_self_signed)
            || pair[0]
                .verify_signature(Some(pair[1].public_key()))
                .is_err()
        {
            return Err(invalid("Invalid certificate chain or issuer signature"));
        }
    }
    if let Some(last) = parsed.last()
        && last.issuer() == last.subject()
        && last.verify_signature(None).is_err()
    {
        return Err(invalid("Invalid self-signed certificate signature"));
    }
    let cert = &parsed[0];
    let public = cert
        .public_key()
        .parsed()
        .map_err(|_| invalid("Unsupported public key"))?;
    let algorithm = match public {
        PublicKey::RSA(ref k) if [2048, 3072, 4096].contains(&k.key_size()) => {
            format!("RSA_{}", k.key_size())
        }
        PublicKey::EC(ref k) if [256, 384].contains(&k.key_size()) => {
            format!("EC_prime{}v1", k.key_size())
        }
        _ => return Err(invalid("Unsupported certificate key algorithm")),
    };
    let algorithm = if algorithm == "EC_prime384v1" {
        "EC_secp384r1".to_owned()
    } else {
        algorithm
    };
    let mut names = vec![];
    if let Some(san) = cert
        .subject_alternative_name()
        .map_err(|_| invalid("Invalid subject alternative names"))?
    {
        for name in &san.value.general_names {
            if let GeneralName::DNSName(name) = name
                && !names.contains(&name.to_string())
            {
                names.push(name.to_string())
            }
        }
    }
    let cn = cert
        .subject()
        .iter_common_name()
        .next()
        .and_then(|v| v.as_str().ok())
        .unwrap_or_default();
    let domain = if !cn.is_empty() {
        cn.to_owned()
    } else {
        names
            .first()
            .cloned()
            .ok_or_else(|| invalid("Certificate requires a domain name"))?
    };
    if names.is_empty() {
        names.push(domain.clone())
    }
    let mut usage = vec![];
    if let Some(ext) = cert.key_usage().map_err(|_| invalid("Invalid key usage"))? {
        for (enabled, name) in [
            (ext.value.digital_signature(), "DIGITAL_SIGNATURE"),
            (ext.value.non_repudiation(), "NON_REPUDIATION"),
            (ext.value.key_encipherment(), "KEY_ENCIPHERMENT"),
            (ext.value.data_encipherment(), "DATA_ENCIPHERMENT"),
            (ext.value.key_agreement(), "KEY_AGREEMENT"),
            (ext.value.key_cert_sign(), "CERTIFICATE_SIGNING"),
            (ext.value.crl_sign(), "CRL_SIGNING"),
            (ext.value.encipher_only(), "ENCIPHER_ONLY"),
            (ext.value.decipher_only(), "DECIPHER_ONLY"),
        ] {
            if enabled {
                usage.push(json!({"Name":name}))
            }
        }
    }
    let mut extended = vec![];
    if let Some(ext) = cert
        .extended_key_usage()
        .map_err(|_| invalid("Invalid extended key usage"))?
    {
        for (enabled, name, oid) in [
            (ext.value.any, "ANY", "2.5.29.37.0"),
            (
                ext.value.server_auth,
                "TLS_WEB_SERVER_AUTHENTICATION",
                "1.3.6.1.5.5.7.3.1",
            ),
            (
                ext.value.client_auth,
                "TLS_WEB_CLIENT_AUTHENTICATION",
                "1.3.6.1.5.5.7.3.2",
            ),
            (ext.value.code_signing, "CODE_SIGNING", "1.3.6.1.5.5.7.3.3"),
            (
                ext.value.email_protection,
                "EMAIL_PROTECTION",
                "1.3.6.1.5.5.7.3.4",
            ),
            (
                ext.value.time_stamping,
                "TIME_STAMPING",
                "1.3.6.1.5.5.7.3.8",
            ),
            (ext.value.ocsp_signing, "OCSP_SIGNING", "1.3.6.1.5.5.7.3.9"),
        ] {
            if enabled {
                extended.push(json!({"Name":name,"OID":oid}))
            }
        }
        for oid in &ext.value.other {
            extended.push(json!({"Name":"CUSTOM","OID":oid.to_id_string()}))
        }
    }
    let signature = match cert.signature_algorithm.algorithm.to_id_string().as_str() {
        "1.2.840.113549.1.1.5" => "SHA1WITHRSA",
        "1.2.840.113549.1.1.11" => "SHA256WITHRSA",
        "1.2.840.113549.1.1.12" => "SHA384WITHRSA",
        "1.2.840.113549.1.1.13" => "SHA512WITHRSA",
        "1.2.840.10045.4.3.2" => "SHA256WITHECDSA",
        "1.2.840.10045.4.3.3" => "SHA384WITHECDSA",
        _ => return Err(invalid("Unsupported certificate signature algorithm")),
    };
    Ok(
        json!({"DomainName":domain,"SubjectAlternativeNames":names,"Serial":cert.raw_serial_as_string(),"Subject":cert.subject().to_string(),"Issuer":cert.issuer().to_string(),"CreatedAt":now(),"ImportedAt":now(),"Status":"ISSUED","NotBefore":cert.validity().not_before.timestamp(),"NotAfter":cert.validity().not_after.timestamp(),"KeyAlgorithm":algorithm,"SignatureAlgorithm":signature,"Type":"IMPORTED","InUseBy":[],"RenewalEligibility":"INELIGIBLE","KeyUsages":usage,"ExtendedKeyUsages":extended,"Options":{"CertificateTransparencyLoggingPreference":"ENABLED","Export":"DISABLED"}}),
    )
}
fn load(db: &Connection, ctx: &Context, arn: &str) -> Result<(Value, Value, Value), Error> {
    let row:Option<(String,String,String)>=db.query_row("SELECT document,material,tags FROM acm_certificates WHERE account=?1 AND region=?2 AND arn=?3",params![ctx.account,ctx.region,arn],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
    let (doc, material, tags) =
        row.ok_or_else(|| Error::new("ResourceNotFoundException", "Certificate does not exist"))?;
    Ok((
        serde_json::from_str(&doc)?,
        serde_json::from_str(&material)?,
        serde_json::from_str(&tags)?,
    ))
}
/// Return validated certificate material for a local TLS consumer in the same scope.
pub fn identity(
    db: &Connection,
    ctx: &Context,
    arn: &str,
) -> Result<rustls::sign::CertifiedKey, Error> {
    let (doc, material, _) = load(db, ctx, arn)?;
    if doc["NotAfter"].as_i64().is_none_or(|t| t <= now()) {
        return Err(invalid("Certificate is expired"));
    }
    certified_key(&material)
}
fn in_use(db: &Connection, ctx: &Context, arn: &str) -> Result<Vec<String>, Error> {
    let exists: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='elbv2_resources' AND type='table')",
        [],
        |r| r.get(0),
    )?;
    let mut result = vec![];
    if exists {
        let mut stmt=db.prepare("SELECT document FROM elbv2_resources WHERE account=?1 AND region=?2 AND kind='listener'")?;
        for row in stmt.query_map(params![ctx.account, ctx.region], |r| r.get::<_, String>(0))? {
            let listener: Value = serde_json::from_str(&row?)?;
            if listener["Certificates"]
                .as_array()
                .is_some_and(|certs| certs.iter().any(|c| c["CertificateArn"] == arn))
                && let Some(lb) = listener["LoadBalancerArn"].as_str()
                && !result.contains(&lb.to_owned())
            {
                result.push(lb.to_owned())
            }
        }
    }
    Ok(result)
}
fn describe(db: &Connection, ctx: &Context, mut doc: Value) -> Result<Value, Error> {
    doc.as_object_mut().expect("certificate").remove("Exported");
    doc["InUseBy"] = json!(in_use(db, ctx, required(&doc, "CertificateArn")?)?);
    if doc["NotAfter"].as_i64().is_some_and(|t| t <= now()) {
        doc["Status"] = json!("EXPIRED")
    }
    Ok(doc)
}
fn tags(input: &Value) -> Result<BTreeMap<String, String>, Error> {
    let rows = input
        .as_array()
        .ok_or_else(|| invalid("Tags must be an array"))?;
    let mut tags = BTreeMap::new();
    for tag in rows {
        let key = required(tag, "Key")?;
        let value = tag["Value"].as_str().unwrap_or_default();
        if key.chars().count() > 128
            || key.to_ascii_lowercase().starts_with("aws:")
            || value.chars().count() > 256
        {
            return Err(invalid("Invalid tag"));
        }
        if tags.insert(key.to_owned(), value.to_owned()).is_some() {
            return Err(Error::new("InvalidTagException", "Duplicate tag key"));
        }
    }
    Ok(tags)
}
fn tag_values(tags: BTreeMap<String, String>) -> Result<Value, Error> {
    if tags.len() > 50 {
        return Err(Error::new(
            "TooManyTagsException",
            "At most 50 tags are allowed",
        ));
    }
    Ok(json!(
        tags.into_iter()
            .map(|(k, v)| json!({"Key":k,"Value":v}))
            .collect::<Vec<_>>()
    ))
}
/// Handle ACM JSON 1.1; private keys leave the service only through encrypted export.
pub fn handle(store: &Store, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    if action == "RequestCertificate" {
        return issuance::request(store, ctx, input);
    }
    if action == "ExportCertificate" {
        return export::certificate(store, ctx, input);
    }
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let result = match action {
        "ImportCertificate" => {
            let mut material = json!({"Certificate":blob(input,"Certificate",32768)?,"PrivateKey":blob(input,"PrivateKey",5120)?});
            if input.get("CertificateChain").is_some() {
                material["CertificateChain"] = json!(blob(input, "CertificateChain", 2097152)?)
            }
            let mut doc = metadata(&material)?;
            let (arn, tags) = if let Some(arn) = input["CertificateArn"].as_str() {
                if input.get("Tags").is_some() {
                    return Err(invalid("Tags cannot be supplied when reimporting"));
                }
                let (old, _, tags) = load(&tx, ctx, arn)?;
                if old["Type"] != "IMPORTED" {
                    return Err(invalid("Only imported certificates can be reimported"));
                }
                if old["KeyAlgorithm"] != doc["KeyAlgorithm"] {
                    return Err(invalid("Reimport must retain the key algorithm and size"));
                }
                for usage in ["KeyUsages", "ExtendedKeyUsages"] {
                    for entry in old[usage].as_array().into_iter().flatten() {
                        if !doc[usage]
                            .as_array()
                            .is_some_and(|rows| rows.contains(entry))
                        {
                            return Err(invalid("Reimport cannot remove existing key usages"));
                        }
                    }
                }
                doc["CreatedAt"] = old["CreatedAt"].clone();
                doc["Options"] = old["Options"].clone();
                (arn.to_owned(), tags)
            } else {
                (
                    format!(
                        "arn:{}:acm:{}:{}:certificate/{}",
                        ctx.partition(),
                        ctx.region,
                        ctx.account,
                        uuid::Uuid::new_v4()
                    ),
                    tag_values(tags(input.get("Tags").unwrap_or(&json!([])))?)?,
                )
            };
            doc["CertificateArn"] = json!(arn);
            tx.execute("INSERT INTO acm_certificates(account,region,arn,document,material,tags) VALUES(?1,?2,?3,?4,?5,?6) ON CONFLICT(account,region,arn) DO UPDATE SET document=excluded.document,material=excluded.material,tags=excluded.tags",params![ctx.account,ctx.region,arn,doc.to_string(),material.to_string(),tags.to_string()])?;
            json!({"CertificateArn":arn})
        }
        "DescribeCertificate" => {
            let (doc, _, _) = load(&tx, ctx, required(input, "CertificateArn")?)?;
            json!({"Certificate":describe(&tx,ctx,doc)?})
        }
        "GetCertificate" => {
            let (_, mut material, _) = load(&tx, ctx, required(input, "CertificateArn")?)?;
            material
                .as_object_mut()
                .expect("material")
                .remove("PrivateKey");
            material
        }
        "DeleteCertificate" => {
            let arn = required(input, "CertificateArn")?;
            load(&tx, ctx, arn)?;
            if !in_use(&tx, ctx, arn)?.is_empty() {
                return Err(Error::new(
                    "ResourceInUseException",
                    "Certificate is attached to a load balancer",
                ));
            }
            tx.execute(
                "DELETE FROM acm_certificates WHERE account=?1 AND region=?2 AND arn=?3",
                params![ctx.account, ctx.region, arn],
            )?;
            json!({})
        }
        "ListTagsForCertificate" => {
            let (_, _, tags) = load(&tx, ctx, required(input, "CertificateArn")?)?;
            json!({"Tags":tags})
        }
        "AddTagsToCertificate" | "RemoveTagsFromCertificate" => {
            let arn = required(input, "CertificateArn")?;
            let (_, _, old) = load(&tx, ctx, arn)?;
            let mut updated = tags(&old)?;
            for (key, value) in tags(&input["Tags"])? {
                if action == "AddTagsToCertificate" {
                    updated.insert(key, value);
                } else {
                    updated.remove(&key);
                }
            }
            tx.execute(
                "UPDATE acm_certificates SET tags=?1 WHERE account=?2 AND region=?3 AND arn=?4",
                params![
                    tag_values(updated)?.to_string(),
                    ctx.account,
                    ctx.region,
                    arn
                ],
            )?;
            json!({})
        }
        "UpdateCertificateOptions" => {
            let arn = required(input, "CertificateArn")?;
            let (mut doc, _, _) = load(&tx, ctx, arn)?;
            let options = input["Options"]
                .as_object()
                .ok_or_else(|| invalid("Options are required"))?;
            for (key, value) in options {
                match (key.as_str(), value.as_str()) {
                    ("CertificateTransparencyLoggingPreference", Some("ENABLED" | "DISABLED")) => {
                        doc["Options"][key] = value.clone();
                    }
                    ("Export", Some(value @ ("ENABLED" | "DISABLED"))) => {
                        if doc["Options"]["Export"].as_str().unwrap_or("DISABLED") != value {
                            return Err(invalid(
                                "Export cannot be changed after certificate creation",
                            ));
                        }
                    }
                    _ => return Err(Error::unsupported("Imported certificate option")),
                }
            }
            tx.execute(
                "UPDATE acm_certificates SET document=?1 WHERE account=?2 AND region=?3 AND arn=?4",
                params![doc.to_string(), ctx.account, ctx.region, arn],
            )?;
            json!({})
        }
        "ListCertificates" => list(&tx, ctx, input)?,
        _ => return Err(Error::unsupported(&format!("ACM {action}"))),
    };
    tx.commit()?;
    Ok(result)
}
fn list(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let max = input
        .get("MaxItems")
        .map(|v| {
            v.as_u64()
                .filter(|n| (1..=1000).contains(n))
                .ok_or_else(|| invalid("MaxItems must be between 1 and 1000"))
        })
        .transpose()?
        .unwrap_or(1000) as usize;
    let order = input["SortOrder"].as_str().unwrap_or("ASCENDING");
    if !["ASCENDING", "DESCENDING"].contains(&order)
        || input.get("SortBy").is_some_and(|v| v != "CREATED_AT")
    {
        return Err(invalid("Invalid certificate sort"));
    }
    let scope = json!([
        ctx.account,
        ctx.region,
        input["Includes"],
        input["CertificateStatuses"],
        input["SortBy"],
        order
    ]);
    let after = if let Some(token) = input["NextToken"].as_str() {
        let bytes = URL_SAFE_NO_PAD
            .decode(token)
            .map_err(|_| Error::new("InvalidArgsException", "Invalid NextToken"))?;
        let token: Value = serde_json::from_slice(&bytes)
            .map_err(|_| Error::new("InvalidArgsException", "Invalid NextToken"))?;
        if token["scope"] != scope {
            return Err(Error::new(
                "InvalidArgsException",
                "NextToken belongs to another query",
            ));
        }
        Some(required(&token, "after")?.to_owned())
    } else {
        None
    };
    let includes = input.get("Includes").cloned().unwrap_or_else(|| json!({}));
    for key in includes
        .as_object()
        .ok_or_else(|| invalid("Includes must be an object"))?
        .keys()
    {
        if ![
            "keyTypes",
            "keyUsage",
            "extendedKeyUsage",
            "exportOption",
            "managedBy",
        ]
        .contains(&key.as_str())
        {
            return Err(invalid("Unknown Includes filter"));
        }
    }
    for key in ["keyTypes", "keyUsage", "extendedKeyUsage"] {
        if includes.get(key).is_some_and(|v| {
            v.as_array()
                .is_none_or(|v| v.is_empty() || v.iter().any(|v| v.as_str().is_none()))
        }) {
            return Err(invalid("Invalid Includes filter"));
        }
    }
    if includes
        .get("exportOption")
        .is_some_and(|value| !matches!(value.as_str(), Some("ENABLED" | "DISABLED")))
    {
        return Err(invalid("Invalid exportOption filter"));
    }
    let keys = includes
        .get("keyTypes")
        .cloned()
        .unwrap_or_else(|| json!(["RSA_2048"]));
    let mut stmt=db.prepare("SELECT document FROM acm_certificates WHERE account=?1 AND region=?2 ORDER BY json_extract(document,'$.CreatedAt'),arn")?;
    let mut rows = vec![];
    for row in stmt.query_map(params![ctx.account, ctx.region], |r| r.get::<_, String>(0))? {
        let stored: Value = serde_json::from_str(&row?)?;
        let exported = stored["Exported"].as_bool().unwrap_or(false);
        let doc = describe(db, ctx, stored)?;
        if !keys
            .as_array()
            .expect("validated keys")
            .contains(&doc["KeyAlgorithm"])
        {
            continue;
        }
        if let Some(statuses) = input.get("CertificateStatuses") {
            let statuses = statuses
                .as_array()
                .ok_or_else(|| invalid("Invalid CertificateStatuses"))?;
            if !statuses.contains(&doc["Status"]) {
                continue;
            }
        }
        if includes.get("managedBy").is_some()
            || includes.get("exportOption").is_some_and(|v| {
                v.as_str() != Some(doc["Options"]["Export"].as_str().unwrap_or("DISABLED"))
            })
        {
            continue;
        }
        let mut matched = true;
        for (filter, field) in [
            ("keyUsage", "KeyUsages"),
            ("extendedKeyUsage", "ExtendedKeyUsages"),
        ] {
            if let Some(wanted) = includes[filter].as_array() {
                matched &= wanted.iter().any(|w| {
                    doc[field]
                        .as_array()
                        .is_some_and(|rows| rows.iter().any(|r| r["Name"] == *w))
                })
            }
        }
        if !matched {
            continue;
        }
        let mut summary = json!({});
        for key in [
            "CertificateArn",
            "DomainName",
            "Status",
            "Type",
            "KeyAlgorithm",
            "NotBefore",
            "NotAfter",
            "CreatedAt",
            "ImportedAt",
            "IssuedAt",
            "RenewalEligibility",
        ] {
            if let Some(value) = doc.get(key) {
                summary[key] = value.clone();
            }
        }
        let sans = doc["SubjectAlternativeNames"].as_array().expect("SANs");
        summary["SubjectAlternativeNameSummaries"] =
            json!(sans.iter().take(100).collect::<Vec<_>>());
        summary["HasAdditionalSubjectAlternativeNames"] = json!(sans.len() > 100);
        summary["InUse"] = json!(!doc["InUseBy"].as_array().expect("users").is_empty());
        summary["Exported"] = json!(exported);
        summary["ExportOption"] = json!(doc["Options"]["Export"].as_str().unwrap_or("DISABLED"));
        for field in ["KeyUsages", "ExtendedKeyUsages"] {
            summary[field] = json!(
                doc[field]
                    .as_array()
                    .expect("usage")
                    .iter()
                    .map(|u| u["Name"].clone())
                    .collect::<Vec<_>>()
            )
        }
        rows.push(summary);
    }
    if order == "DESCENDING" {
        rows.reverse()
    }
    let start = if let Some(after) = after {
        rows.iter()
            .position(|r| r["CertificateArn"] == after)
            .ok_or_else(|| {
                Error::new(
                    "InvalidArgsException",
                    "Pagination position no longer exists",
                )
            })?
            + 1
    } else {
        0
    };
    let end = (start + max).min(rows.len());
    let mut result = json!({"CertificateSummaryList":rows[start..end]});
    if end < rows.len() {
        result["NextToken"] = json!(
            URL_SAFE_NO_PAD
                .encode(json!({"scope":scope,"after":rows[end-1]["CertificateArn"]}).to_string())
        )
    }
    Ok(result)
}

/// Keep key generation and export key derivation off async runtime workers.
pub async fn dispatch(
    store: std::sync::Arc<Store>,
    ctx: Context,
    action: String,
    input: Value,
) -> Result<Value, Error> {
    if matches!(action.as_str(), "RequestCertificate" | "ExportCertificate") {
        tokio::task::spawn_blocking(move || handle(&store, &ctx, &action, &input))
            .await
            .map_err(|e| Error::internal(e.to_string()))?
    } else {
        handle(&store, &ctx, &action, &input)
    }
}
/// Open only ACM as an Axum router.
pub fn router(
    data: impl AsRef<std::path::Path>,
) -> Result<axum::Router, Box<dyn std::error::Error>> {
    use axum::{
        body::Bytes,
        extract::State,
        http::{HeaderMap, Method, Uri},
        response::IntoResponse,
    };
    let store = std::sync::Arc::new(Store::open(data.as_ref())?);
    Ok(axum::Router::new()
        .fallback(
            |State(store): State<std::sync::Arc<Store>>,
             method: Method,
             uri: Uri,
             headers: HeaderMap,
             body: Bytes| async move {
                let request = (|| {
                    if method != Method::POST {
                        return Err(Error::unsupported("ACM HTTP method"));
                    }
                    let action = headers
                        .get("x-amz-target")
                        .and_then(|h| h.to_str().ok())
                        .and_then(|t| t.strip_prefix("CertificateManager."))
                        .ok_or_else(|| Error::new("InvalidAction", "Missing ACM action"))?;
                    let input = serde_json::from_slice(&body)?;
                    let mut ctx = Context::from_request(&headers, &uri, "");
                    ctx.resolve_credentials(&store, &headers, &uri)?;
                    Ok((ctx, action.to_owned(), input))
                })();
                let result = match request {
                    Ok((ctx, action, input)) => dispatch(store, ctx, action, input).await,
                    Err(error) => Err(error),
                };
                let mut response = match result {
                    Ok(value) => axum::Json(value).into_response(),
                    Err(error) => error.json_response(),
                };
                response.headers_mut().insert(
                    "content-type",
                    "application/x-amz-json-1.1".parse().expect("content type"),
                );
                response
            },
        )
        .layer(axum::extract::DefaultBodyLimit::max(4 * 1024 * 1024))
        .with_state(store))
}

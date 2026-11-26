use super::*;
use rcgen::{
    CertificateParams, DistinguishedName, DnType, ExtendedKeyUsagePurpose, IsCa, KeyPair,
    KeyUsagePurpose,
};
use rsa::pkcs8::EncodePrivateKey;
use sha2::{Digest, Sha256};

fn crypto(error: impl std::fmt::Display) -> Error {
    Error::internal(format!("Certificate generation failed: {error}"))
}
fn domain(name: &str) -> Result<String, Error> {
    let normalized = name.to_ascii_lowercase();
    let bare = normalized.strip_prefix("*.").unwrap_or(&normalized);
    if name.len() > 253
        || !bare.contains('.')
        || bare.parse::<std::net::IpAddr>().is_ok()
        || bare.split('.').any(|part| {
            part.is_empty()
                || part.len() > 63
                || part.starts_with('-')
                || part.ends_with('-')
                || !part.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'-')
        })
    {
        return Err(invalid("Invalid fully qualified domain name"));
    }
    Ok(normalized)
}
fn options(input: &Value) -> Result<Value, Error> {
    let mut options =
        json!({"CertificateTransparencyLoggingPreference":"ENABLED","Export":"DISABLED"});
    if let Some(supplied) = input.get("Options") {
        for (name, value) in supplied
            .as_object()
            .ok_or_else(|| invalid("Options must be an object"))?
        {
            match (name.as_str(), value.as_str()) {
                ("CertificateTransparencyLoggingPreference", Some("ENABLED" | "DISABLED")) => {
                    options[name] = value.clone()
                }
                ("Export", Some("ENABLED" | "DISABLED")) => options[name] = value.clone(),
                _ => return Err(Error::unsupported("Requested ACM certificate option")),
            }
        }
    }
    Ok(options)
}
fn params(names: Vec<String>, common_name: &str, days: u64) -> Result<CertificateParams, Error> {
    let mut params = CertificateParams::new(names).map_err(crypto)?;
    params.distinguished_name = DistinguishedName::new();
    params
        .distinguished_name
        .push(DnType::CommonName, common_name);
    let current = rcgen::date_time_ymd(1970, 1, 1) + std::time::Duration::from_secs(now() as u64);
    params.not_before = current - std::time::Duration::from_secs(300);
    params.not_after = current + std::time::Duration::from_secs(days * 86400);
    params.use_authority_key_identifier_extension = true;
    params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
    Ok(params)
}
fn authority(store: &Store) -> Result<Value, Error> {
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let existing: Option<String> = tx
        .query_row("SELECT material FROM acm_authority WHERE id=1", [], |r| {
            r.get(0)
        })
        .optional()?;
    let material = if let Some(existing) = existing {
        let material: Value = serde_json::from_str(&existing)?;
        certified_key(&material).map_err(|_| Error::internal("Stored ACM authority is invalid"))?;
        material
    } else {
        let key = KeyPair::generate().map_err(crypto)?;
        let mut params = params(vec![], "AWS Emulated Local ACM CA", 3650)?;
        params.is_ca = IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
        let cert = params.self_signed(&key).map_err(crypto)?;
        let material = json!({"Certificate":cert.pem(),"PrivateKey":key.serialize_pem()});
        tx.execute(
            "INSERT INTO acm_authority(id,material) VALUES(1,?1)",
            [material.to_string()],
        )?;
        material
    };
    let der = certificates(required(&material, "Certificate")?)?;
    let (_, cert) = X509Certificate::from_der(&der[0])
        .map_err(|_| Error::internal("Invalid stored ACM authority"))?;
    if !cert.is_ca() || !cert.validity().is_valid() {
        return Err(Error::internal("Local ACM authority is expired or invalid"));
    }
    tx.commit()?;
    Ok(material)
}
fn existing(
    db: &Connection,
    ctx: &Context,
    token: Option<&str>,
    fingerprint: &str,
) -> Result<Option<String>, Error> {
    db.execute("DELETE FROM acm_requests WHERE expires<=?1", [now()])?;
    match token{
        Some(token)=>Ok(db.query_row("SELECT arn FROM acm_requests WHERE account=?1 AND region=?2 AND token=?3 AND fingerprint=?4",params![ctx.account,ctx.region,token,fingerprint],|r|r.get(0)).optional()?),
        None=>Ok(None),
    }
}
pub(super) fn request(store: &Store, ctx: &Context, input: &Value) -> Result<Value, Error> {
    for key in ["CertificateAuthorityArn", "ManagedBy"] {
        if input.get(key).is_some() {
            return Err(Error::unsupported(key));
        }
    }
    let name = domain(required(input, "DomainName")?)?;
    if name.len() > 64 {
        return Err(invalid("DomainName cannot exceed 64 characters"));
    }
    let mut names = vec![name.clone()];
    if let Some(sans) = input.get("SubjectAlternativeNames") {
        let sans = sans
            .as_array()
            .filter(|a| !a.is_empty() && a.len() <= 100)
            .ok_or_else(|| invalid("SubjectAlternativeNames must contain 1 to 100 names"))?;
        for san in sans {
            let san = domain(san.as_str().ok_or_else(|| invalid("Invalid SAN"))?)?;
            if !names.contains(&san) {
                names.push(san)
            }
        }
    }
    if names.len() > 100 {
        return Err(invalid("At most 100 unique names are supported"));
    }
    let algorithm = input["KeyAlgorithm"].as_str().unwrap_or("RSA_2048");
    if !["RSA_2048", "EC_prime256v1", "EC_secp384r1"].contains(&algorithm) {
        return Err(invalid("Unsupported requested key algorithm"));
    }
    let method = input["ValidationMethod"].as_str().unwrap_or("EMAIL");
    if !["DNS", "EMAIL"].contains(&method) {
        return Err(invalid("ValidationMethod must be DNS or EMAIL"));
    }
    let options = options(input)?;
    let tags = tag_values(tags(input.get("Tags").unwrap_or(&json!([])))?)?;
    let token = input
        .get("IdempotencyToken")
        .map(|v| {
            v.as_str()
                .filter(|s| {
                    !s.is_empty()
                        && s.len() <= 32
                        && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
                })
                .ok_or_else(|| invalid("Invalid IdempotencyToken"))
        })
        .transpose()?;
    let mut validation_domains = BTreeMap::new();
    if let Some(entries) = input.get("DomainValidationOptions") {
        let entries = entries
            .as_array()
            .filter(|v| !v.is_empty() && v.len() <= 100)
            .ok_or_else(|| invalid("Invalid DomainValidationOptions"))?;
        for entry in entries {
            let domain = domain(required(entry, "DomainName")?)?;
            let validation = domain_name(required(entry, "ValidationDomain")?)?;
            let bare = domain.trim_start_matches("*.");
            if !names.contains(&domain)
                || !(bare == validation || bare.ends_with(&format!(".{validation}")))
                || validation_domains.insert(domain, validation).is_some()
            {
                return Err(Error::new(
                    "InvalidDomainValidationOptionsException",
                    "ValidationDomain must be a parent of a certificate domain",
                ));
            }
        }
    }
    let validation=names.iter().map(|domain|{
        let bare=domain.trim_start_matches("*.");
        let parent=validation_domains.get(domain).map(String::as_str).unwrap_or(bare);
        let mut record=json!({"DomainName":domain,"ValidationDomain":parent,"ValidationMethod":method,"ValidationStatus":"SUCCESS"});
        if method=="DNS"{
            let digest=format!("{:x}",Sha256::digest(format!("{}:{bare}",ctx.account)));
            record["ResourceRecord"]=json!({"Name":format!("_{}.{bare}.",&digest[..32]),"Type":"CNAME","Value":format!("_{}.acm-validations.aws.",&digest[32..])});
        }else{record["ValidationEmails"]=json!(["admin","administrator","hostmaster","postmaster","webmaster"].iter().map(|mailbox|format!("{mailbox}@{parent}")).collect::<Vec<_>>())}
        record
    }).collect::<Vec<_>>();
    let mut sorted_names = names.clone();
    sorted_names.sort();
    let fingerprint = format!(
        "{:x}",
        Sha256::digest(
            json!([
                name,
                sorted_names,
                algorithm,
                method,
                options,
                tags,
                validation_domains
            ])
            .to_string()
        )
    );
    {
        let db = store.lock()?;
        if let Some(arn) = existing(&db, ctx, token, &fingerprint)? {
            return Ok(json!({"CertificateArn":arn}));
        }
    }
    // RSA generation runs outside the state lock. dispatch() also keeps it off Tokio workers.
    let key = match algorithm {
        "RSA_2048" => {
            let key = rsa::RsaPrivateKey::new(&mut rand::rngs::OsRng, 2048).map_err(crypto)?;
            let der = key.to_pkcs8_der().map_err(crypto)?;
            KeyPair::from_pkcs8_der_and_sign_algo(&der.as_bytes().into(), &rcgen::PKCS_RSA_SHA256)
                .map_err(crypto)?
        }
        "EC_secp384r1" => KeyPair::generate_for(&rcgen::PKCS_ECDSA_P384_SHA384).map_err(crypto)?,
        _ => KeyPair::generate().map_err(crypto)?,
    };
    let ca = authority(store)?;
    let issuer = rcgen::Issuer::from_ca_cert_pem(
        required(&ca, "Certificate")?,
        KeyPair::from_pem(required(&ca, "PrivateKey")?).map_err(crypto)?,
    )
    .map_err(crypto)?;
    let mut params = params(names.clone(), &name, 395)?;
    params.extended_key_usages = vec![
        ExtendedKeyUsagePurpose::ServerAuth,
        ExtendedKeyUsagePurpose::ClientAuth,
    ];
    if algorithm == "RSA_2048" {
        params.key_usages.push(KeyUsagePurpose::KeyEncipherment)
    }
    let cert = params.signed_by(&key, &issuer).map_err(crypto)?;
    let material = json!({"Certificate":cert.pem(),"PrivateKey":key.serialize_pem(),"CertificateChain":ca["Certificate"]});
    let mut doc = metadata(&material)?;
    doc.as_object_mut()
        .expect("certificate")
        .remove("ImportedAt");
    doc["Type"] = json!("AMAZON_ISSUED");
    doc["IssuedAt"] = json!(now());
    doc["DomainValidationOptions"] = json!(validation);
    doc["Options"] = options;
    doc["DomainName"] = json!(name);
    doc["SubjectAlternativeNames"] = json!(names);
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    if let Some(arn) = existing(&tx, ctx, token, &fingerprint)? {
        return Ok(json!({"CertificateArn":arn}));
    }
    let arn = format!(
        "arn:{}:acm:{}:{}:certificate/{}",
        ctx.partition(),
        ctx.region,
        ctx.account,
        uuid::Uuid::new_v4()
    );
    doc["CertificateArn"] = json!(arn);
    tx.execute("INSERT INTO acm_certificates(account,region,arn,document,material,tags) VALUES(?1,?2,?3,?4,?5,?6)",params![ctx.account,ctx.region,arn,doc.to_string(),material.to_string(),tags.to_string()])?;
    if let Some(token) = token {
        tx.execute("INSERT INTO acm_requests(account,region,token,fingerprint,arn,expires) VALUES(?1,?2,?3,?4,?5,?6)",params![ctx.account,ctx.region,token,fingerprint,arn,now()+3600])?;
    }
    tx.commit()?;
    Ok(json!({"CertificateArn":arn}))
}
fn domain_name(value: &str) -> Result<String, Error> {
    let name = domain(value)?;
    if name.starts_with("*.") {
        return Err(Error::new(
            "InvalidDomainValidationOptionsException",
            "ValidationDomain cannot be a wildcard",
        ));
    }
    Ok(name)
}

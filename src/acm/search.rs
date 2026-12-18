use super::*;
use sha2::{Digest, Sha256};

fn single(value: &Value) -> Result<(&str, &Value), Error> {
    let fields = value.as_object().filter(|v| v.len() == 1)
        .ok_or_else(|| invalid("A filter union must contain exactly one member"))?;
    let (key, value) = fields.iter().next().expect("one member");
    Ok((key, value))
}

fn scalar(key: &str, value: &Value) -> Result<(), Error> {
    if matches!(key, "InUse" | "Exported") {
        return value.as_bool().map(|_| ()).ok_or_else(|| invalid("Expected boolean filter"));
    }
    let text = value.as_str().ok_or_else(|| invalid("Expected string filter"))?;
    let choices: &[&str] = match key {
        "Status" => &["PENDING_VALIDATION", "ISSUED", "INACTIVE", "EXPIRED", "VALIDATION_TIMED_OUT", "REVOKED", "FAILED"],
        "RenewalStatus" => &["PENDING_AUTO_RENEWAL", "PENDING_VALIDATION", "SUCCESS", "FAILED"],
        "Type" => &["IMPORTED", "AMAZON_ISSUED", "PRIVATE"],
        "ExportOption" => &["ENABLED", "DISABLED"],
        "ManagedBy" => &["CLOUDFRONT"],
        "ValidationMethod" => &["EMAIL", "DNS", "HTTP"],
        "CertificateKeyPairOrigin" => &["AWS_MANAGED", "ACME", "CUSTOMER_PROVIDED"],
        "KeyAlgorithm" => &["RSA_1024", "RSA_2048", "RSA_3072", "RSA_4096", "EC_prime256v1", "EC_secp384r1", "EC_secp521r1"],
        "KeyUsage" => &["DIGITAL_SIGNATURE", "NON_REPUDIATION", "KEY_ENCIPHERMENT", "DATA_ENCIPHERMENT", "KEY_AGREEMENT", "CERTIFICATE_SIGNING", "CRL_SIGNING", "ENCIPHER_ONLY", "DECIPHER_ONLY", "ANY", "CUSTOM"],
        "ExtendedKeyUsage" => &["TLS_WEB_SERVER_AUTHENTICATION", "TLS_WEB_CLIENT_AUTHENTICATION", "CODE_SIGNING", "EMAIL_PROTECTION", "TIME_STAMPING", "OCSP_SIGNING", "IPSEC_END_SYSTEM", "IPSEC_TUNNEL", "IPSEC_USER", "ANY", "NONE", "CUSTOM"],
        "CertificateArn" | "AcmeEndpointArn" => {
            let parts: Vec<_> = text.splitn(6, ':').collect();
            if !(20..=2048).contains(&text.len()) || parts.len() != 6 || parts[0] != "arn" || parts[2] != "acm" || parts[4].is_empty() || !parts[4].bytes().all(|b| b.is_ascii_digit()) || parts[5].is_empty() {
                return Err(invalid("Invalid certificate ARN filter"));
            }
            return Ok(());
        }
        "AcmeAccountId" => return if text.chars().count() == 36 { Ok(()) } else { Err(invalid("AcmeAccountId must have 36 characters")) },
        "SerialNumber" => {
            let parts: Vec<_> = text.split(':').collect();
            return if (2..=20).contains(&parts.len()) && text.len() <= 59 && parts.iter().all(|p| p.len() == 2 && p.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))) { Ok(()) } else { Err(invalid("Invalid serial number")) };
        }
        _ => return Err(invalid("Unknown certificate filter")),
    };
    if choices.contains(&text) { Ok(()) } else { Err(invalid(format!("Invalid {key}"))) }
}

fn validate(value: &Value, kind: &str, depth: usize) -> Result<(), Error> {
    if depth > 64 { return Err(invalid("Filter nesting exceeds 64 levels")); }
    let (key, value) = single(value)?;
    match (kind, key) {
        ("statement", "And" | "Or") => {
            let rows = value.as_array().filter(|v| (1..=15).contains(&v.len())).ok_or_else(|| invalid("And and Or require 1 to 15 statements"))?;
            for row in rows { validate(row, "statement", depth + 1)?; }
            Ok(())
        }
        ("statement", "Not") => validate(value, "statement", depth + 1),
        ("statement", "Filter") => validate(value, "filter", depth + 1),
        ("filter", "CertificateArn") => scalar(key, value),
        ("filter", "X509AttributeFilter") => validate(value, "x509", depth + 1),
        ("filter", "AcmCertificateMetadataFilter") => validate(value, "metadata", depth + 1),
        ("x509", "Subject") => validate(value, "subject", depth + 1),
        ("x509", "SubjectAlternativeName") => validate(value, "san", depth + 1),
        ("subject", "CommonName") | ("san", "DnsName") => {
            let object = value.as_object().ok_or_else(|| invalid("Invalid name filter"))?;
            if object.len() != 2 || !matches!(value["ComparisonOperator"].as_str(), Some("EQUALS" | "CONTAINS")) || value["Value"].as_str().is_none_or(|v| !(1..=256).contains(&v.chars().count())) { return Err(invalid("Invalid name comparison")); }
            Ok(())
        }
        ("x509", "NotAfter" | "NotBefore") => {
            let object = value.as_object().ok_or_else(|| invalid("Invalid timestamp range"))?;
            if object.iter().any(|(k, v)| !matches!(k.as_str(), "Start" | "End") || v.as_f64().is_none()) || matches!((value["Start"].as_f64(), value["End"].as_f64()), (Some(a), Some(b)) if a > b) { return Err(invalid("Invalid timestamp range")); }
            Ok(())
        }
        ("x509", "ExtendedKeyUsage" | "KeyUsage" | "KeyAlgorithm" | "SerialNumber") |
        ("metadata", "Status" | "RenewalStatus" | "Type" | "InUse" | "Exported" | "ExportOption" | "ManagedBy" | "ValidationMethod" | "CertificateKeyPairOrigin" | "AcmeEndpointArn" | "AcmeAccountId") => scalar(key, value),
        _ => Err(invalid("Unknown certificate filter member")),
    }
}

fn matches_filter(filter: &Value, result: &Value) -> bool {
    let (key, wanted) = single(filter).expect("validated filter");
    let x509 = &result["X509Attributes"];
    let metadata = &result["CertificateMetadata"]["AcmCertificateMetadata"];
    match key {
        "And" => wanted.as_array().expect("validated list").iter().all(|v| matches_filter(v, result)),
        "Or" => wanted.as_array().expect("validated list").iter().any(|v| matches_filter(v, result)),
        "Not" => !matches_filter(wanted, result),
        "Filter" | "X509AttributeFilter" | "AcmCertificateMetadataFilter" | "Subject" | "SubjectAlternativeName" => matches_filter(wanted, result),
        "CertificateArn" => result[key] == *wanted,
        "CommonName" | "DnsName" => {
            let compare = |value: &Value| value.as_str().is_some_and(|text| {
                let wanted_text = wanted["Value"].as_str().expect("validated name");
                if wanted["ComparisonOperator"] == "CONTAINS" { text.contains(wanted_text) } else { text == wanted_text }
            });
            if key == "CommonName" { compare(&x509["Subject"]["CommonName"]) } else { x509["SubjectAlternativeNames"].as_array().is_some_and(|rows| rows.iter().any(|r| compare(&r["DnsName"]))) }
        }
        "NotAfter" | "NotBefore" => x509[key].as_f64().is_some_and(|time| wanted["Start"].as_f64().is_none_or(|v| time >= v) && wanted["End"].as_f64().is_none_or(|v| time <= v)),
        "KeyUsage" | "ExtendedKeyUsage" => x509[format!("{key}s")].as_array().is_some_and(|rows| rows.contains(wanted)),
        "KeyAlgorithm" | "SerialNumber" => x509[key] == *wanted,
        _ => metadata.get(key).is_some_and(|v| v == wanted),
    }
}

fn distinguished_name(text: &Value) -> Value {
    let mut result = json!({});
    // Stored metadata contains the rendered X.509 name, not its ASN.1 tree.
    for part in text.as_str().unwrap_or_default().split(", ") {
        let Some((key, value)) = part.split_once('=') else { continue; };
        let field = match key {
            "CN" => "CommonName", "C" => "Country", "L" => "Locality", "ST" => "State",
            "O" => "Organization", "OU" => "OrganizationalUnit", "serialNumber" => "SerialNumber",
            "SN" => "Surname", "GN" => "GivenName", "title" => "Title", "initials" => "Initials",
            _ => continue,
        };
        result[field] = json!(value);
    }
    result
}

fn project(doc: &Value, exported: bool) -> Value {
    let mut x509 = json!({"Issuer": distinguished_name(&doc["Issuer"]), "Subject": distinguished_name(&doc["Subject"])});
    for key in ["KeyAlgorithm", "NotAfter", "NotBefore"] { if let Some(v) = doc.get(key) { x509[key] = v.clone(); } }
    if let Some(v) = doc.get("Serial") { x509["SerialNumber"] = v.clone(); }
    if let Some(names) = doc["SubjectAlternativeNames"].as_array() { x509["SubjectAlternativeNames"] = json!(names.iter().map(|v| json!({"DnsName":v})).collect::<Vec<_>>()); }
    for key in ["KeyUsages", "ExtendedKeyUsages"] { if let Some(rows) = doc[key].as_array() { x509[key] = json!(rows.iter().map(|r| r["Name"].clone()).collect::<Vec<_>>()); } }
    let mut metadata = json!({"Exported":exported,"InUse":doc["InUseBy"].as_array().is_some_and(|v| !v.is_empty()),"ExportOption":doc["Options"]["Export"].as_str().unwrap_or("DISABLED")});
    for key in ["CreatedAt", "ImportedAt", "IssuedAt", "RenewalEligibility", "RevokedAt", "Status", "Type", "ManagedBy", "CertificateKeyPairOrigin", "AcmeEndpointArn", "AcmeAccountId"] { if let Some(v) = doc.get(key) { metadata[key] = v.clone(); } }
    if let Some(v) = doc["RenewalSummary"].get("RenewalStatus") { metadata["RenewalStatus"] = v.clone(); }
    if let Some(v) = doc["DomainValidationOptions"].as_array().and_then(|v| v.first()).and_then(|v| v.get("ValidationMethod")) { metadata["ValidationMethod"] = v.clone(); }
    if metadata.get("CertificateKeyPairOrigin").is_none() { metadata["CertificateKeyPairOrigin"] = json!(if doc["Type"] == "IMPORTED" { "CUSTOMER_PROVIDED" } else { "AWS_MANAGED" }); }
    json!({"CertificateArn":doc["CertificateArn"],"X509Attributes":x509,"CertificateMetadata":{"AcmCertificateMetadata":metadata}})
}

pub(super) fn search(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    if let Some(filter) = input.get("FilterStatement") { validate(filter, "statement", 0)?; }
    let max = input.get("MaxResults").map(|v| v.as_u64().filter(|n| (1..=500).contains(n)).ok_or_else(|| invalid("MaxResults must be between 1 and 500"))).transpose()?.unwrap_or(100) as usize;
    let order = input.get("SortOrder").map(|v| v.as_str().filter(|v| matches!(*v, "ASCENDING" | "DESCENDING")).ok_or_else(|| invalid("Invalid SortOrder"))).transpose()?.unwrap_or("ASCENDING");
    let sort = input.get("SortBy").map(|v| v.as_str().ok_or_else(|| invalid("Invalid SortBy"))).transpose()?.unwrap_or("CREATED_AT");
    let (section, field) = match sort {
        "COMMON_NAME" => ("subject", "CommonName"), "CERTIFICATE_ARN" => ("root", "CertificateArn"),
        "NOT_AFTER" => ("x509", "NotAfter"), "NOT_BEFORE" => ("x509", "NotBefore"), "KEY_ALGORITHM" => ("x509", "KeyAlgorithm"),
        "CREATED_AT" => ("metadata", "CreatedAt"), "STATUS" => ("metadata", "Status"), "RENEWAL_STATUS" => ("metadata", "RenewalStatus"), "EXPORTED" => ("metadata", "Exported"), "IN_USE" => ("metadata", "InUse"), "TYPE" => ("metadata", "Type"), "REVOKED_AT" => ("metadata", "RevokedAt"), "RENEWAL_ELIGIBILITY" => ("metadata", "RenewalEligibility"), "ISSUED_AT" => ("metadata", "IssuedAt"), "MANAGED_BY" => ("metadata", "ManagedBy"), "EXPORT_OPTION" => ("metadata", "ExportOption"), "VALIDATION_METHOD" => ("metadata", "ValidationMethod"), "IMPORTED_AT" => ("metadata", "ImportedAt"), "ACME_ENDPOINT_ARN" => ("metadata", "AcmeEndpointArn"), "ACME_ACCOUNT_ID" => ("metadata", "AcmeAccountId"), "CERTIFICATE_KEY_PAIR_ORIGIN" => ("metadata", "CertificateKeyPairOrigin"),
        _ => return Err(invalid("Invalid SortBy")),
    };
    let scope = json!(["SearchCertificates", ctx.account, ctx.region, input["FilterStatement"], sort, order]);
    let scope = URL_SAFE_NO_PAD.encode(Sha256::digest(scope.to_string()));
    let after = input.get("NextToken").map(|v| {
        let text = v.as_str().filter(|s| !s.is_empty() && s.len() <= 10000).ok_or_else(|| invalid("Invalid NextToken"))?;
        let bytes = URL_SAFE_NO_PAD.decode(text).map_err(|_| invalid("Invalid NextToken"))?;
        let token: Value = serde_json::from_slice(&bytes).map_err(|_| invalid("Invalid NextToken"))?;
        if token["scope"] != scope { return Err(invalid("NextToken belongs to another query")); }
        Ok(required(&token, "after")?.to_owned())
    }).transpose()?;
    let mut statement = db.prepare("SELECT document FROM acm_certificates WHERE account=?1 AND region=?2")?;
    let mut results = vec![];
    for row in statement.query_map(params![ctx.account, ctx.region], |r| r.get::<_, String>(0))? {
        let stored: Value = serde_json::from_str(&row?)?;
        let exported = stored["Exported"].as_bool().unwrap_or(false);
        let result = project(&describe(db, ctx, stored)?, exported);
        if input.get("FilterStatement").is_none_or(|f| matches_filter(f, &result)) { results.push(result); }
    }
    results.sort_by(|a, b| {
        let [left, right] = [a, b].map(|v| match section {
            "root" => &v[field], "subject" => &v["X509Attributes"]["Subject"][field],
            "x509" => &v["X509Attributes"][field], _ => &v["CertificateMetadata"]["AcmCertificateMetadata"][field],
        });
        let cmp = match (left, right) {
            (Value::Null, Value::Null) => std::cmp::Ordering::Equal,
            (Value::Null, _) => std::cmp::Ordering::Less,
            (_, Value::Null) => std::cmp::Ordering::Greater,
            (Value::Number(a), Value::Number(b)) => a.as_f64().partial_cmp(&b.as_f64()).unwrap_or(std::cmp::Ordering::Equal),
            (Value::Bool(a), Value::Bool(b)) => a.cmp(b),
            _ => left.as_str().cmp(&right.as_str()),
        }.then_with(|| a["CertificateArn"].as_str().cmp(&b["CertificateArn"].as_str()));
        if order == "DESCENDING" { cmp.reverse() } else { cmp }
    });
    let start = after.map(|arn| results.iter().position(|r| r["CertificateArn"] == arn).map(|n| n + 1).ok_or_else(|| invalid("Pagination position no longer exists"))).transpose()?.unwrap_or(0);
    let end = (start + max).min(results.len());
    let mut response = json!({"Results":results[start..end]});
    if end < results.len() { response["NextToken"] = json!(URL_SAFE_NO_PAD.encode(json!({"scope":scope,"after":results[end-1]["CertificateArn"]}).to_string())); }
    Ok(response)
}

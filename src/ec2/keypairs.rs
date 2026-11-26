use super::*;
use base64::{Engine, engine::general_purpose::STANDARD};
use md5::{Digest, Md5};
use rsa::{
    pkcs1::EncodeRsaPrivateKey,
    pkcs8::{EncodePrivateKey, EncodePublicKey, LineEnding, der::Decode},
    traits::PublicKeyParts,
};
use ssh_key::{Algorithm, PublicKey, public::KeyData};

pub(super) fn handles(action: &str) -> bool {
    matches!(
        action,
        "CreateKeyPair" | "ImportKeyPair" | "DescribeKeyPairs" | "DeleteKeyPair"
    )
}

pub(super) fn by_name(db: &Connection, ctx: &Context, name: &str) -> Result<Value, Error> {
    list(db, ctx, "key-pair")?
        .into_iter()
        .find(|key| key["keyName"] == name)
        .ok_or_else(|| missing("key-pair", name))
}

pub(super) async fn handle(
    app: &App,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let material = if matches!(action, "CreateKeyPair" | "ImportKeyPair") {
        let name = required(input, "KeyName")?;
        validate_name(name)?;
        let input = input.clone();
        let create = action == "CreateKeyPair";
        Some(
            tokio::task::spawn_blocking(move || {
                if create {
                    generate(&input)
                } else {
                    import(&input)
                }
            })
            .await
            .map_err(|e| Error::internal(e.to_string()))??,
        )
    } else {
        None
    };
    let mut db = app.store.lock()?;
    let tx = db.transaction()?;
    let result = match action {
        "CreateKeyPair" | "ImportKeyPair" => {
            let name = required(input, "KeyName")?;
            if list(&tx, ctx, "key-pair")?
                .iter()
                .any(|v| v["keyName"] == name)
            {
                return Err(Error::new(
                    "InvalidKeyPair.Duplicate",
                    "A key pair with that name already exists",
                ));
            }
            let (public, fingerprint, private) = material.expect("key material");
            let id = new_id("key");
            let mut key = json!({"keyPairId":id,"keyName":name,"keyType":if matches!(public.key_data(),KeyData::Rsa(_)){"rsa"}else{"ed25519"},"keyFingerprint":fingerprint,"publicKey":public.to_openssh().map_err(crypto_error)?,"createTime":chrono::Utc::now().to_rfc3339(),"tagSet":tags(input,"key-pair")?});
            // Private material is returned once and is never written to persistent state.
            save(&tx, ctx, "key-pair", &id, &key)?;
            key.as_object_mut().expect("key").remove("publicKey");
            if let Some(private) = private {
                key["keyMaterial"] = json!(private);
            }
            key
        }
        "DescribeKeyPairs" => {
            for filter in indexed(input, "Filter") {
                let name = required(&filter, "Name")?;
                if !matches!(
                    name,
                    "key-name" | "key-pair-id" | "fingerprint" | "key-type" | "tag-key"
                ) && !name.starts_with("tag:")
                {
                    return Err(invalid("Unsupported key pair filter"));
                }
            }
            let names = values(input, "KeyName");
            for name in &names {
                validate_name(name)?;
            }
            for id in values(input, "KeyPairId") {
                validate_id(&id)?;
            }
            for name in &names {
                by_name(&tx, ctx, name)?;
            }
            let mut keys = selected(&tx, ctx, "key-pair", "KeyPairId", input)?;
            let mut seen = std::collections::BTreeSet::new();
            keys.retain(|k| {
                (names.is_empty() || names.iter().any(|n| k["keyName"] == *n))
                    && seen.insert(text(k, "keyPairId").to_owned())
            });
            let public = input["IncludePublicKey"]
                .as_str()
                .map(boolean)
                .transpose()?
                .unwrap_or(false);
            if !public {
                for key in &mut keys {
                    key.as_object_mut().expect("key").remove("publicKey");
                }
            }
            json!({"keySet":keys})
        }
        "DeleteKeyPair" => {
            let id = input["KeyPairId"].as_str().filter(|v| !v.is_empty());
            let name = input["KeyName"].as_str().filter(|v| !v.is_empty());
            if let Some(id) = id {
                validate_id(id)?;
            }
            if let Some(name) = name {
                validate_name(name)?;
            }
            if id.is_none() && name.is_none() {
                return Err(Error::new(
                    "MissingParameter",
                    "KeyName or KeyPairId is required",
                ));
            }
            let key = if let Some(id) = id {
                load(&tx, ctx, "key-pair", id)
            } else {
                by_name(&tx, ctx, name.expect("key name"))
            };
            let key = match key {
                Ok(key) => Some(key),
                Err(error) if error.code == "InvalidKeyPair.NotFound" => None,
                Err(error) => return Err(error),
            };
            let mut result = json!({"return":true});
            if let Some(key) = key {
                if name.is_some_and(|name| key["keyName"] != name) {
                    return Err(Error::new(
                        "InvalidParameterCombination",
                        "KeyPairId and KeyName identify different key pairs",
                    ));
                }
                let id = text(&key, "keyPairId");
                remove(&tx, ctx, "key-pair", id)?;
                result["keyPairId"] = json!(id);
            }
            result
        }
        _ => return Err(Error::unsupported(action)),
    };
    tx.commit()?;
    Ok(result)
}

fn validate_name(name: &str) -> Result<(), Error> {
    if name.is_empty()
        || name.len() > 255
        || !name.is_ascii()
        || name.trim() != name
        || name.bytes().any(|b| b.is_ascii_control())
    {
        return Err(invalid(
            "KeyName must contain 1 to 255 ASCII characters without leading or trailing whitespace or control characters",
        ));
    }
    Ok(())
}
fn validate_id(id: &str) -> Result<(), Error> {
    if !id.strip_prefix("key-").is_some_and(|value| {
        [8, 17].contains(&value.len())
            && value
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    }) {
        return Err(invalid(
            "KeyPairId must be key- followed by 8 or 17 lowercase hexadecimal digits",
        ));
    }
    Ok(())
}

fn malformed() -> Error {
    Error::new(
        "InvalidKey.Format",
        "Key is not in a supported public key format",
    )
}
fn crypto_error(error: impl std::fmt::Display) -> Error {
    Error::internal(error.to_string())
}
fn colon_hex(bytes: &[u8]) -> String {
    bytes
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect::<Vec<_>>()
        .join(":")
}

fn rsa_public(key: &rsa::RsaPublicKey) -> Result<PublicKey, Error> {
    let key = ssh_key::public::RsaPublicKey::try_from(key).map_err(|_| malformed())?;
    Ok(PublicKey::new(KeyData::Rsa(key), ""))
}
fn generate(input: &Value) -> Result<(PublicKey, String, Option<String>), Error> {
    if input["KeyFormat"].as_str().unwrap_or("pem") != "pem" {
        return Err(Error::unsupported(
            "Only PEM/OpenSSH key material is supported; PuTTY PPK is not implemented",
        ));
    }
    match input["KeyType"].as_str().unwrap_or("rsa") {
        "rsa" => {
            let key =
                rsa::RsaPrivateKey::new(&mut rand::rngs::OsRng, 2048).map_err(crypto_error)?;
            let fingerprint = colon_hex(&sha1::Sha1::digest(
                key.to_pkcs8_der().map_err(crypto_error)?.as_bytes(),
            ));
            let private = key
                .to_pkcs1_pem(LineEnding::LF)
                .map_err(crypto_error)?
                .to_string();
            Ok((
                rsa_public(&key.to_public_key())?,
                fingerprint,
                Some(private),
            ))
        }
        "ed25519" => {
            let key = ssh_key::PrivateKey::random(&mut rand::rngs::OsRng, Algorithm::Ed25519)
                .map_err(crypto_error)?;
            let public = key.public_key().clone();
            let fingerprint = STANDARD.encode(sha2::Sha256::digest(
                public.to_bytes().map_err(crypto_error)?,
            ));
            Ok((
                public,
                fingerprint,
                Some(
                    key.to_openssh(ssh_key::LineEnding::LF)
                        .map_err(crypto_error)?
                        .to_string(),
                ),
            ))
        }
        _ => Err(invalid("KeyType must be rsa or ed25519")),
    }
}
fn import(input: &Value) -> Result<(PublicKey, String, Option<String>), Error> {
    let bytes = STANDARD
        .decode(required(input, "PublicKeyMaterial")?)
        .map_err(|_| malformed())?;
    let material = std::str::from_utf8(&bytes).map_err(|_| malformed())?.trim();
    let mut public = if material.starts_with("ssh-") {
        if material.contains(['\n', '\r']) {
            return Err(malformed());
        }
        PublicKey::from_openssh(material).map_err(|_| malformed())?
    } else if material.starts_with("---- BEGIN SSH2 PUBLIC KEY ----") {
        let lines: Vec<_> = material.lines().map(str::trim).collect();
        if lines.last() != Some(&"---- END SSH2 PUBLIC KEY ----") {
            return Err(malformed());
        }
        let mut encoded = String::new();
        let mut continuation = false;
        for line in &lines[1..lines.len() - 1] {
            if encoded.is_empty() && (continuation || line.contains(':')) {
                continuation = line.ends_with('\\');
            } else {
                encoded.push_str(line);
            }
        }
        let public = PublicKey::from_bytes(&STANDARD.decode(encoded).map_err(|_| malformed())?)
            .map_err(|_| malformed())?;
        if !matches!(public.key_data(), KeyData::Rsa(_)) {
            return Err(malformed());
        }
        public
    } else {
        let bytes = if material.starts_with("-----BEGIN PUBLIC KEY-----") {
            let (label, document) =
                rsa::pkcs8::Document::from_pem(material).map_err(|_| malformed())?;
            if label != "PUBLIC KEY" {
                return Err(malformed());
            }
            document.as_bytes().to_vec()
        } else {
            STANDARD
                .decode(material.split_whitespace().collect::<String>())
                .map_err(|_| malformed())?
        };
        let spki =
            rsa::pkcs8::SubjectPublicKeyInfoRef::from_der(&bytes).map_err(|_| malformed())?;
        spki.algorithm
            .assert_algorithm_oid(rsa::pkcs1::ALGORITHM_OID)
            .map_err(|_| malformed())?;
        if spki.algorithm.parameters_any().map_err(|_| malformed())?
            != rsa::pkcs8::der::asn1::Null.into()
        {
            return Err(malformed());
        }
        let key = rsa::pkcs1::RsaPublicKey::from_der(
            spki.subject_public_key.as_bytes().ok_or_else(malformed)?,
        )
        .map_err(|_| malformed())?;
        let key = rsa::RsaPublicKey::new_with_max_size(
            rsa::BigUint::from_bytes_be(key.modulus.as_bytes()),
            rsa::BigUint::from_bytes_be(key.public_exponent.as_bytes()),
            16384,
        )
        .map_err(|_| malformed())?;
        rsa_public(&key)?
    };
    public.set_comment("");
    let fingerprint = match public.key_data() {
        KeyData::Rsa(key) => {
            let n = rsa::BigUint::from_bytes_be(key.n.as_positive_bytes().ok_or_else(malformed)?);
            let e = rsa::BigUint::from_bytes_be(key.e.as_positive_bytes().ok_or_else(malformed)?);
            let key = rsa::RsaPublicKey::new_with_max_size(n, e, 16384).map_err(|_| malformed())?;
            if !(1024..=16384).contains(&key.n().bits()) {
                return Err(malformed());
            }
            colon_hex(&Md5::digest(
                key.to_public_key_der().map_err(|_| malformed())?.as_bytes(),
            ))
        }
        KeyData::Ed25519(_) => STANDARD.encode(sha2::Sha256::digest(
            public.to_bytes().map_err(|_| malformed())?,
        )),
        _ => return Err(malformed()),
    };
    Ok((public, fingerprint, None))
}

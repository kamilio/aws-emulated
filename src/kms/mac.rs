use super::{Error, Key, STANDARD, Value, decode, json, required, usable, validation};
use base64::Engine;
use hmac::{Hmac, Mac};
use sha2::{Sha224, Sha256, Sha384, Sha512};

pub(super) fn algorithm(spec: &str) -> Option<(&'static str, usize)> {
    Some(match spec {
        "HMAC_224" => ("HMAC_SHA_224", 28),
        "HMAC_256" => ("HMAC_SHA_256", 32),
        "HMAC_384" => ("HMAC_SHA_384", 48),
        "HMAC_512" => ("HMAC_SHA_512", 64),
        _ => return None,
    })
}

pub(super) fn handle(key: &Key, action: &str, input: &Value) -> Result<Value, Error> {
    let requested = required(input, "MacAlgorithm")?;
    if !matches!(
        requested,
        "HMAC_SHA_224" | "HMAC_SHA_256" | "HMAC_SHA_384" | "HMAC_SHA_512"
    ) {
        return Err(validation("Invalid MacAlgorithm"));
    }
    usable(key)?;
    let supported = algorithm(required(&key.metadata, "KeySpec")?);
    if key.metadata["KeyUsage"] != "GENERATE_VERIFY_MAC"
        || !supported.is_some_and(|(algorithm, _)| algorithm == requested)
    {
        return Err(Error::new(
            "InvalidKeyUsageException",
            "The MAC algorithm is incompatible with the key",
        ));
    }
    let message = decode(input, "Message")?;
    if message.is_empty() || message.len() > 4096 {
        return Err(validation("Message must contain 1 to 4096 bytes"));
    }
    let supplied = if action == "VerifyMac" {
        let mac = decode(input, "Mac")?;
        if mac.is_empty() || mac.len() > 6144 {
            return Err(validation("Mac must contain 1 to 6144 bytes"));
        }
        Some(mac)
    } else {
        None
    };
    let mut result = json!({"KeyId":key.metadata["Arn"],"MacAlgorithm":requested});
    macro_rules! authenticate {
        ($digest:ty) => {{
            let mut mac = <Hmac<$digest> as Mac>::new_from_slice(&key.material)
                .map_err(|_| Error::internal("Invalid stored HMAC key"))?;
            mac.update(&message);
            if let Some(supplied) = supplied {
                mac.verify_slice(&supplied).map_err(|_| {
                    Error::new(
                        "KMSInvalidMacException",
                        "The MAC is not valid for the message",
                    )
                })?;
                result["MacValid"] = json!(true);
            } else {
                result["Mac"] = json!(STANDARD.encode(mac.finalize().into_bytes()));
            }
        }};
    }
    match requested {
        "HMAC_SHA_224" => authenticate!(Sha224),
        "HMAC_SHA_256" => authenticate!(Sha256),
        "HMAC_SHA_384" => authenticate!(Sha384),
        "HMAC_SHA_512" => authenticate!(Sha512),
        _ => unreachable!("validated MAC algorithm"),
    }
    Ok(result)
}

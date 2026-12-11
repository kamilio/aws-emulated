//! Persistent grant management. Authorization is handled separately from grant metadata.
use super::*;
use sha2::{Digest, Sha256};

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    match action {
        "CreateGrant" => create(db, ctx, input),
        "ListGrants" | "ListRetirableGrants" => list(db, ctx, action, input),
        "RevokeGrant" | "RetireGrant" => remove(db, ctx, action, input),
        _ => Err(Error::unsupported(action)),
    }
}

fn key(db: &Connection, ctx: &Context, identifier: &str) -> Result<Key, Error> {
    if identifier.starts_with("alias/") || identifier.contains(":alias/") {
        return Err(Error::new(
            "InvalidArnException",
            "Grant operations require a key ID or key ARN",
        ));
    }
    load_public(db, ctx, identifier)
}

fn text<'a>(input: &'a Value, name: &str, max: usize) -> Result<Option<&'a str>, Error> {
    input
        .get(name)
        .map(|value| {
            value
                .as_str()
                .filter(|s| !s.is_empty() && s.len() <= max)
                .ok_or_else(|| validation(&format!("{name} must contain 1 to {max} characters")))
        })
        .transpose()
}

fn principal(value: &str) -> Result<(), Error> {
    if !value
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b"_+=,.@:/-".contains(&b))
    {
        return Err(validation("Invalid principal characters"));
    }
    let parts: Vec<_> = value.splitn(6, ':').collect();
    if parts.len() != 6
        || parts[0] != "arn"
        || parts[1].is_empty()
        || !matches!(parts[2], "iam" | "sts")
        || !parts[3].is_empty()
        || parts[4].len() != 12
        || !parts[4].bytes().all(|b| b.is_ascii_digit())
        || !(parts[5] == "root"
            || ["user/", "role/", "federated-user/", "assumed-role/"]
                .iter()
                .any(|prefix| {
                    parts[5]
                        .strip_prefix(prefix)
                        .is_some_and(|tail| !tail.is_empty())
                }))
    {
        return Err(Error::new(
            "InvalidArnException",
            "A principal must be an IAM or STS principal ARN",
        ));
    }
    Ok(())
}

fn service_principal(value: &str) -> Result<(), Error> {
    if value.split('.').count() < 3
        || value.split('.').any(|part| {
            part.is_empty() || !part.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
        })
    {
        return Err(validation("Invalid service principal"));
    }
    Ok(())
}

fn create(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let key = key(db, ctx, required(input, "KeyId")?)?;
    customer_key(&key)?;
    usable(&key)?;
    let mut grant = json!({"KeyId":key.metadata["Arn"],
        "IssuingAccount":format!("arn:{}:iam::{}:root",ctx.partition(),ctx.account)});
    for field in [
        "GranteePrincipal",
        "RetiringPrincipal",
        "GranteeServicePrincipal",
        "RetiringServicePrincipal",
    ] {
        let service = field.ends_with("ServicePrincipal");
        if let Some(value) = text(input, field, if service { 128 } else { 256 })? {
            if service {
                service_principal(value)?;
            } else {
                principal(value)?;
            }
            grant[field] = json!(value);
        }
    }
    if grant.get("GranteePrincipal").is_some() == grant.get("GranteeServicePrincipal").is_some() {
        return Err(validation("Specify exactly one grantee principal"));
    }
    if grant.get("RetiringPrincipal").is_some() && grant.get("RetiringServicePrincipal").is_some() {
        return Err(validation("Specify at most one retiring principal"));
    }
    if let Some(name) = text(input, "Name", 256)? {
        if !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b":/_-".contains(&b))
        {
            return Err(validation("Invalid grant name"));
        }
        grant["Name"] = json!(name);
    }
    let mut operations = input["Operations"]
        .as_array()
        .filter(|ops| !ops.is_empty())
        .ok_or_else(|| validation("Operations is required"))?
        .iter()
        .map(|value| {
            value
                .as_str()
                .ok_or_else(|| validation("Invalid grant operation"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    for operation in &operations {
        let allowed = match *operation {
            "CreateGrant" | "RetireGrant" | "DescribeKey" => true,
            "Encrypt" | "Decrypt" | "ReEncryptFrom" | "ReEncryptTo" => {
                key.metadata["KeyUsage"] == "ENCRYPT_DECRYPT"
            }
            "GenerateDataKey"
            | "GenerateDataKeyWithoutPlaintext"
            | "GenerateDataKeyPair"
            | "GenerateDataKeyPairWithoutPlaintext" => {
                key.metadata["KeySpec"] == "SYMMETRIC_DEFAULT"
            }
            "Sign" | "Verify" => key.metadata["KeyUsage"] == "SIGN_VERIFY",
            "GenerateMac" | "VerifyMac" => key.metadata["KeyUsage"] == "GENERATE_VERIFY_MAC",
            "DeriveSharedSecret" => key.metadata["KeyUsage"] == "KEY_AGREEMENT",
            "GetPublicKey" => {
                key.metadata["KeySpec"] != "SYMMETRIC_DEFAULT"
                    && key.metadata["KeyUsage"] != "GENERATE_VERIFY_MAC"
            }
            _ => false,
        };
        if !allowed {
            return Err(validation(
                "The grant operation is not supported by this key",
            ));
        }
    }
    operations.sort_unstable();
    operations.dedup();
    grant["Operations"] = json!(operations);
    if let Some(constraints) = input.get("Constraints") {
        let constraints = constraints
            .as_object()
            .ok_or_else(|| validation("Constraints must be an object"))?;
        for (name, value) in constraints {
            match name.as_str() {
                "EncryptionContextEquals" | "EncryptionContextSubset" => {
                    if key.metadata["KeySpec"] != "SYMMETRIC_DEFAULT"
                        && value.as_object().is_some_and(|map| !map.is_empty())
                    {
                        return Err(validation(
                            "Encryption context constraints require a symmetric encryption key",
                        ));
                    }
                    let context =
                        value
                            .as_object()
                            .filter(|map| map.len() <= 8)
                            .ok_or_else(|| {
                                validation(
                                    "Grant encryption context must contain at most eight pairs",
                                )
                            })?;
                    let mut length = 0;
                    for (name, value) in context {
                        let value = value.as_str().ok_or_else(|| {
                            validation("Encryption context values must be strings")
                        })?;
                        length += name.chars().count() + value.chars().count();
                    }
                    if length > 384 {
                        return Err(validation(
                            "Grant encryption context exceeds 384 characters",
                        ));
                    }
                }
                "SourceArn" => {
                    let value = value
                        .as_str()
                        .ok_or_else(|| validation("SourceArn must be a string"))?;
                    let parts: Vec<_> = value.splitn(6, ':').collect();
                    if !(20..=512).contains(&value.len())
                        || parts.len() != 6
                        || parts[0] != "arn"
                        || !parts[1].starts_with("aws")
                        || !parts[1]
                            .bytes()
                            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
                        || parts[2].is_empty()
                        || !parts[2]
                            .bytes()
                            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
                        || !parts[3]
                            .bytes()
                            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
                        || parts[4].len() != 12
                        || !parts[4].bytes().all(|b| b.is_ascii_digit())
                        || parts[5].is_empty()
                    {
                        return Err(validation("Invalid SourceArn"));
                    }
                }
                _ => return Err(validation("Unknown grant constraint")),
            }
        }
        let constraints: serde_json::Map<String, Value> = constraints
            .iter()
            .filter(|(_, value)| !value.as_object().is_some_and(|map| map.is_empty()))
            .map(|(name, value)| (name.clone(), value.clone()))
            .collect();
        if !constraints.is_empty() {
            grant["Constraints"] = json!(constraints);
        }
    }
    if grant.get("GranteeServicePrincipal").is_some()
        && (grant["Constraints"].get("SourceArn").is_none()
            || (grant.get("RetiringPrincipal").is_none()
                && grant.get("RetiringServicePrincipal").is_none()))
    {
        return Err(validation(
            "Service grants require SourceArn and a retiring principal",
        ));
    }
    if let Some(tokens) = input.get("GrantTokens") {
        let tokens = tokens
            .as_array()
            .filter(|tokens| tokens.len() <= 10)
            .ok_or_else(|| validation("GrantTokens must contain at most ten tokens"))?;
        if tokens.iter().any(|token| {
            token
                .as_str()
                .is_none_or(|s| s.is_empty() || s.len() > 8192)
        }) {
            return Err(validation("Invalid grant token length"));
        }
    }
    // Canonical operations and JSON map order make named retries independent of input ordering.
    let id = if grant.get("Name").is_some() {
        format!("{:x}", Sha256::digest(grant.to_string()))
    } else {
        random(32)?
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect()
    };
    grant["GrantId"] = json!(id);
    grant["CreationDate"] = json!(now());
    db.execute("INSERT INTO kms_grants(id,key_id,account,region,document) VALUES(?1,?2,?3,?4,?5) ON CONFLICT(id) DO NOTHING",
        params![id,key.id,key.metadata["AWSAccountId"].as_str(),ctx.region,grant.to_string()])?;
    let token = STANDARD.encode(random(48)?);
    db.execute(
        "INSERT INTO kms_grant_tokens(token,grant_id) VALUES(?1,?2)",
        params![token, id],
    )?;
    Ok(json!({"GrantId":id,"GrantToken":token,"KeyOrigin":key.metadata["Origin"]}))
}

fn list(db: &Connection, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    let limit = number(input, "Limit", 50, 1, 1000)?;
    let mut sql = "SELECT id,document FROM kms_grants WHERE account=? AND region=?".to_owned();
    let mut values: Vec<rusqlite::types::Value> =
        vec![ctx.account.clone().into(), ctx.region.clone().into()];
    if action == "ListGrants" {
        let key = key(db, ctx, required(input, "KeyId")?)?;
        values[0] = required(&key.metadata,"AWSAccountId")?.to_owned().into();
        sql.push_str(" AND key_id=?");
        values.push(key.id.into());
        if input.get("GranteePrincipal").is_some() && input.get("GranteeServicePrincipal").is_some()
        {
            return Err(validation("Specify at most one grantee principal filter"));
        }
        for (field, column, max) in [
            ("GrantId", "id", 128),
            (
                "GranteePrincipal",
                "json_extract(document,'$.GranteePrincipal')",
                256,
            ),
            (
                "GranteeServicePrincipal",
                "json_extract(document,'$.GranteeServicePrincipal')",
                128,
            ),
        ] {
            if let Some(value) = text(input, field, max)? {
                sql.push_str(&format!(" AND {column}=?"));
                values.push(value.to_owned().into());
            }
        }
    } else {
        let retiring = text(input, "RetiringPrincipal", 256)?;
        let service = text(input, "RetiringServicePrincipal", 128)?;
        match (retiring, service) {
            (Some(value), None) => {
                principal(value)?;
                sql.push_str(" AND json_extract(document,'$.RetiringPrincipal')=?");
                values.push(value.to_owned().into());
            }
            (None, Some(value)) => {
                service_principal(value)?;
                sql.push_str(" AND json_extract(document,'$.RetiringServicePrincipal')=?");
                values.push(value.to_owned().into());
            }
            _ => return Err(validation("Specify exactly one retiring principal")),
        }
    }
    let scope = format!("{:x}", Sha256::digest(format!("{sql}:{values:?}")));
    let last = if let Some(marker) = input.get("Marker") {
        let invalid = || {
            Error::new(
                "InvalidMarkerException",
                "The pagination marker does not match this request",
            )
        };
        let marker = marker
            .as_str()
            .filter(|s| s.len() <= 1024)
            .ok_or_else(invalid)?;
        let decoded = STANDARD.decode(marker).map_err(|_| invalid())?;
        let cursor: Vec<String> = serde_json::from_slice(&decoded).map_err(|_| invalid())?;
        if cursor.len() != 2
            || cursor[0] != scope
            || cursor[1].len() != 64
            || !cursor[1].bytes().all(|b| b.is_ascii_hexdigit())
        {
            return Err(invalid());
        }
        cursor[1].clone()
    } else {
        String::new()
    };
    sql.push_str(" AND id>? ORDER BY id LIMIT ?");
    values.push(last.into());
    values.push((limit + 1).into());
    let mut statement = db.prepare(&sql)?;
    let mut grants = statement
        .query_map(rusqlite::params_from_iter(values), |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    let truncated = grants.len() > limit as usize;
    grants.truncate(limit as usize);
    let mut result = json!({"Truncated":truncated});
    if truncated {
        let last = &grants.last().expect("nonempty page").0;
        result["NextMarker"] = json!(STANDARD.encode(serde_json::to_vec(&[&scope, last])?));
    }
    result["Grants"] = json!(
        grants
            .into_iter()
            .map(|(_, document)| serde_json::from_str::<Value>(&document))
            .collect::<Result<Vec<_>, _>>()?
    );
    Ok(result)
}

fn remove(db: &Connection, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    let supplied_key = text(input, "KeyId", 2048)?
        .map(|id| key(db, ctx, id))
        .transpose()?;
    let supplied_id = text(input, "GrantId", 128)?;
    let token = text(input, "GrantToken", 8192)?;
    let (id, key_id) = if action == "RetireGrant" && token.is_some() {
        db.query_row("SELECT g.id,g.key_id FROM kms_grant_tokens t JOIN kms_grants g ON g.id=t.grant_id WHERE t.token=?1 AND g.region=?2",
            params![token,ctx.region],|row| Ok((row.get::<_,String>(0)?,row.get::<_,String>(1)?)))
            .optional()?.ok_or_else(|| Error::new("InvalidGrantTokenException","The grant token is not valid"))?
    } else {
        let key = supplied_key
            .as_ref()
            .ok_or_else(|| validation("KeyId is required without a grant token"))?;
        let id =
            supplied_id.ok_or_else(|| validation("GrantId is required without a grant token"))?;
        (id.to_owned(), key.id.clone())
    };
    if supplied_key.as_ref().is_some_and(|key| key.id != key_id)
        || supplied_id.is_some_and(|value| value != id)
    {
        return Err(Error::new(
            "NotFoundException",
            "The grant does not belong to the supplied key or grant ID",
        ));
    }
    let owner: String = db.query_row("SELECT account FROM kms_keys WHERE id=?1 AND region=?2",params![key_id,ctx.region],|r|r.get(0))?;
    let removed = db.execute(
        "DELETE FROM kms_grants WHERE id=?1 AND key_id=?2 AND account=?3 AND region=?4",
        params![id, key_id, owner, ctx.region],
    )?;
    if removed == 0 {
        return Err(Error::new("NotFoundException", "The grant does not exist"));
    }
    Ok(json!({}))
}

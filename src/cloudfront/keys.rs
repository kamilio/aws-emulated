use super::*;
use rsa::{pkcs8::DecodePublicKey, traits::PublicKeyParts};
use std::collections::BTreeSet;

pub(super) fn validate_pem(pem: &str) -> Result<(), Error> {
    if rsa::RsaPublicKey::from_public_key_pem(pem.trim()).is_ok_and(|key| key.n().bits() == 2048)
        || p256::PublicKey::from_public_key_pem(pem.trim()).is_ok()
    {
        Ok(())
    } else {
        Err(invalid(
            "The encoded public key must be RSA-2048 or ECDSA P-256 in X.509 PEM format",
        ))
    }
}
fn names(kind: &str) -> (&'static str, &'static str, &'static str) {
    if kind == "public-key" {
        ("PublicKey", "PublicKeyConfig", "PublicKeyList")
    } else {
        ("KeyGroup", "KeyGroupConfig", "KeyGroupList")
    }
}
pub(super) fn load(
    db: &Connection,
    ctx: &Context,
    kind: &str,
    id: &str,
) -> Result<(Value, String), Error> {
    let row: Option<(String, String)> = db.query_row(
        "SELECT document,etag FROM cloudfront_policies WHERE partition=?1 AND account=?2 AND kind=?3 AND id=?4",
        params![ctx.partition(),ctx.account,kind,id], |r| Ok((r.get(0)?,r.get(1)?)),
    ).optional()?;
    let (doc, version) = row.ok_or_else(|| {
        error(
            if kind == "public-key" {
                "NoSuchPublicKey"
            } else {
                "NoSuchResource"
            },
            "The specified resource does not exist",
            StatusCode::NOT_FOUND,
        )
    })?;
    Ok((serde_json::from_str(&doc)?, version))
}
fn all(db: &Connection, ctx: &Context, kind: &str) -> Result<Vec<Value>, Error> {
    let mut stmt = db.prepare("SELECT document FROM cloudfront_policies WHERE partition=?1 AND account=?2 AND kind=?3 ORDER BY id")?;
    stmt.query_map(params![ctx.partition(), ctx.account, kind], |r| {
        r.get::<_, String>(0)
    })?
    .map(|r| Ok(serde_json::from_str(&r?)?))
    .collect()
}
fn members(config: &Value) -> &[Value] {
    config["Items"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or_default()
}
fn behaviors(config: &Value) -> impl Iterator<Item = &Value> {
    std::iter::once(&config["DefaultCacheBehavior"]).chain(items(&config["CacheBehaviors"]))
}
pub(super) fn validate_behavior(
    db: &Connection,
    ctx: &Context,
    behavior: &Value,
) -> Result<(), Error> {
    if let Some(groups) = behavior.get("TrustedKeyGroups") {
        if boolean(&groups["Enabled"])? && items(groups).is_empty() {
            return Err(invalid(
                "TrustedKeyGroups cannot be enabled without a key group",
            ));
        }
        for id in items(groups) {
            load(db, ctx, "key-group", id.as_str().unwrap_or_default()).map_err(|e| {
                if e.status == StatusCode::NOT_FOUND {
                    Error::new(
                        "TrustedKeyGroupDoesNotExist",
                        "The specified key group does not exist",
                    )
                } else {
                    e
                }
            })?;
        }
    }
    Ok(())
}
pub(super) fn active(db: &Connection, ctx: &Context, doc: &mut Value) -> Result<(), Error> {
    let mut seen = BTreeSet::new();
    let mut groups = Vec::new();
    for behavior in behaviors(&doc["DistributionConfig"]) {
        let trusted = &behavior["TrustedKeyGroups"];
        if !boolean(&trusted["Enabled"]).unwrap_or(false) {
            continue;
        }
        for id in items(trusted) {
            let id = id.as_str().unwrap_or_default();
            if seen.insert(id) {
                let (group, _) = match load(db, ctx, "key-group", id) {
                    Ok(group) => group,
                    // Older versions allowed dangling groups. Keep their configurations
                    // readable and repairable; the viewer still rejects those references.
                    Err(e) if e.status == StatusCode::NOT_FOUND => continue,
                    Err(e) => return Err(e),
                };
                let keys = members(&group["KeyGroupConfig"]);
                groups.push(
                    json!({"KeyGroupId":id,"KeyPairIds":{"Quantity":keys.len(),"Items":keys}}),
                );
            }
        }
    }
    doc["ActiveTrustedKeyGroups"] = if groups.is_empty() {
        json!({"Enabled":false,"Quantity":0})
    } else {
        json!({"Enabled":true,"Quantity":groups.len(),"Items":groups})
    };
    Ok(())
}
pub(super) fn trusted_pem(
    db: &Connection,
    ctx: &Context,
    groups: &Value,
    key: &str,
) -> Result<String, Error> {
    for id in items(groups) {
        let (group, _) = load(db, ctx, "key-group", id.as_str().unwrap_or_default())?;
        if members(&group["KeyGroupConfig"])
            .iter()
            .any(|v| v.as_str() == Some(key))
        {
            let (key, _) = load(db, ctx, "public-key", key)?;
            return Ok(text(&key["PublicKeyConfig"], "EncodedKey").into());
        }
    }
    Err(error(
        "AccessDenied",
        "Key-Pair-Id is not a trusted signer",
        StatusCode::FORBIDDEN,
    ))
}
fn validate(db: &Connection, ctx: &Context, kind: &str, input: &mut Value) -> Result<(), Error> {
    if required(input, "Name")?.trim().is_empty() {
        return Err(invalid("Name is required"));
    }
    control::defaults(input, json!({"Comment":""}));
    if !input["Comment"].is_string() || text(input, "Comment").chars().count() > 128 {
        return Err(invalid("The comment must be 128 characters or fewer"));
    }
    if kind == "public-key" {
        if required(input, "CallerReference")?.trim().is_empty() {
            return Err(invalid("CallerReference is required"));
        }
        validate_pem(required(input, "EncodedKey")?)?;
    } else {
        let keys = members(input);
        if keys.is_empty() {
            return Err(invalid("A key group must contain at least one public key"));
        }
        if keys.len() > 5 {
            return Err(Error::new(
                "TooManyPublicKeysInKeyGroup",
                "A key group can contain at most five public keys",
            ));
        }
        let mut seen = BTreeSet::new();
        for key in keys {
            let key = key
                .as_str()
                .filter(|s| !s.trim().is_empty())
                .ok_or_else(|| invalid("Invalid public key ID"))?;
            if !seen.insert(key) {
                return Err(invalid("Duplicate public key ID"));
            }
            load(db, ctx, "public-key", key).map_err(|e| {
                if e.status == StatusCode::NOT_FOUND {
                    invalid("The specified public key does not exist")
                } else {
                    e
                }
            })?;
        }
    }
    Ok(())
}
fn check_match(headers: &HeaderMap, current: &str) -> Result<(), Error> {
    let version = headers
        .get("if-match")
        .and_then(|h| h.to_str().ok())
        .filter(|s| !s.is_empty())
        .ok_or_else(|| Error::new("InvalidIfMatchVersion", "The If-Match version is required"))?;
    if version != current {
        return Err(error(
            "PreconditionFailed",
            "The resource version has changed",
            StatusCode::PRECONDITION_FAILED,
        ));
    }
    Ok(())
}
#[allow(clippy::too_many_arguments)]
pub(super) fn dispatch(
    db: &Connection,
    ctx: &Context,
    method: &Method,
    segments: &[&str],
    query: &Value,
    headers: &HeaderMap,
    root: &str,
    mut input: Value,
) -> Result<Output, Error> {
    let kind = segments[0];
    let (name, config_key, list_name) = names(kind);
    match (method.as_str(), &segments[1..]) {
        ("POST", []) | ("PUT", [_]) | ("PUT", [_, "config"]) => {
            let updating = method == Method::PUT;
            if updating && (kind == "public-key") != (segments.len() == 3) {
                return Err(Error::unsupported("Key update path"));
            }
            if root != config_key {
                return Err(invalid(format!("Expected {config_key}")));
            }
            let id = if updating {
                segments[1].to_owned()
            } else if kind == "public-key" {
                identifier("K")
            } else {
                etag()
            };
            let old = if updating {
                // Missing If-Match is rejected before resource lookup, as in Floci's controller.
                if headers.get("if-match").is_none_or(|h| h.is_empty()) {
                    check_match(headers, "")?;
                }
                let (doc, version) = load(db, ctx, kind, &id)?;
                check_match(headers, &version)?;
                Some(doc)
            } else {
                None
            };
            validate(db, ctx, kind, &mut input)?;
            if kind == "public-key"
                && let Some(old) = &old
            {
                for field in ["Name", "CallerReference", "EncodedKey"] {
                    if old[config_key][field] != input[field] {
                        return Err(Error::new(
                            "CannotChangeImmutablePublicKeyFields",
                            "CallerReference, Name and EncodedKey cannot be changed",
                        ));
                    }
                }
            }
            let unique = text(
                &input,
                if kind == "public-key" {
                    "CallerReference"
                } else {
                    "Name"
                },
            );
            if db.query_row("SELECT EXISTS(SELECT 1 FROM cloudfront_policies WHERE partition=?1 AND account=?2 AND kind=?3 AND name=?4 AND id<>?5)",params![ctx.partition(),ctx.account,kind,unique,id],|r|r.get::<_,bool>(0))? {
                return Err(error(&format!("{name}AlreadyExists"),"A resource with this identity already exists",StatusCode::CONFLICT));
            }
            let doc = if kind == "public-key" {
                json!({"Id":id,"CreatedTime":old.as_ref().map(|v|v["CreatedTime"].clone()).unwrap_or_else(|| json!(now())),config_key:input})
            } else {
                json!({"Id":id,"LastModifiedTime":now(),config_key:input})
            };
            let version = etag();
            db.execute("INSERT INTO cloudfront_policies(partition,account,kind,id,name,document,etag) VALUES(?1,?2,?3,?4,?5,?6,?7) ON CONFLICT(partition,account,kind,id) DO UPDATE SET name=excluded.name,document=excluded.document,etag=excluded.etag",params![ctx.partition(),ctx.account,kind,id,unique,doc.to_string(),version])?;
            let out = Output::new(name, doc).version(version);
            Ok(if updating {
                out
            } else {
                out.created(format!("/2020-05-31/{kind}/{id}"))
            })
        }
        ("GET", []) => {
            let mut page = control::page(all(db, ctx, kind)?, query)?;
            if let Some(rows) = page["Items"].as_array_mut() {
                for row in rows {
                    *row = if kind == "public-key" {
                        let config = &row[config_key];
                        json!({"Id":row["Id"],"CreatedTime":row["CreatedTime"],"Name":config["Name"],"EncodedKey":config["EncodedKey"],"Comment":config["Comment"]})
                    } else {
                        json!({"KeyGroup":row.clone()})
                    };
                }
            }
            page.as_object_mut().unwrap().remove("Marker");
            page.as_object_mut().unwrap().remove("IsTruncated");
            Ok(Output::new(list_name, page))
        }
        ("GET", [id]) | ("GET", [id, "config"]) => {
            let (doc, version) = load(db, ctx, kind, id)?;
            Ok(if segments.len() == 3 {
                Output::new(config_key, doc[config_key].clone())
            } else {
                Output::new(name, doc)
            }
            .version(version))
        }
        ("DELETE", [id]) => {
            if headers.get("if-match").is_none_or(|h| h.is_empty()) {
                check_match(headers, "")?;
            }
            let (_, version) = load(db, ctx, kind, id)?;
            check_match(headers, &version)?;
            let used = if kind == "public-key" {
                all(db, ctx, "key-group")?.iter().any(|g| {
                    members(&g["KeyGroupConfig"])
                        .iter()
                        .any(|k| k.as_str() == Some(id))
                })
            } else {
                control::all(db, ctx)?.iter().any(|d| {
                    behaviors(&d["DistributionConfig"]).any(|b| {
                        items(&b["TrustedKeyGroups"])
                            .iter()
                            .any(|k| k.as_str() == Some(id))
                    })
                })
            };
            if used {
                return Err(error(
                    if kind == "public-key" {
                        "PublicKeyInUse"
                    } else {
                        "ResourceInUse"
                    },
                    "The resource is in use",
                    StatusCode::CONFLICT,
                ));
            }
            db.execute("DELETE FROM cloudfront_policies WHERE partition=?1 AND account=?2 AND kind=?3 AND id=?4",params![ctx.partition(),ctx.account,kind,id])?;
            Ok(Output::empty(StatusCode::NO_CONTENT))
        }
        _ => Err(Error::unsupported(kind)),
    }
}

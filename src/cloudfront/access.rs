use super::*;

fn names(kind: &str) -> (&'static str, &'static str, &'static str) {
    if kind == "origin-access-control" {
        (
            "OriginAccessControl",
            "OriginAccessControlConfig",
            "OriginAccessControlList",
        )
    } else {
        (
            "CloudFrontOriginAccessIdentity",
            "CloudFrontOriginAccessIdentityConfig",
            "CloudFrontOriginAccessIdentityList",
        )
    }
}
pub(super) fn load(
    db: &Connection,
    ctx: &Context,
    kind: &str,
    id: &str,
) -> Result<(Value, String), Error> {
    let row:Option<(String,String)>=db.query_row("SELECT document,etag FROM cloudfront_policies WHERE partition=?1 AND account=?2 AND kind=?3 AND id=?4",params![ctx.partition(),ctx.account,kind,id],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    let (doc, version) = row.ok_or_else(|| {
        error(
            &format!("NoSuch{}", names(kind).0),
            "The specified origin access resource does not exist",
            StatusCode::NOT_FOUND,
        )
    })?;
    Ok((serde_json::from_str(&doc)?, version))
}
pub(super) fn identity(origin: &Value) -> Result<&str, Error> {
    let value = text(&origin["S3OriginConfig"], "OriginAccessIdentity");
    if value.is_empty() {
        return Ok("");
    }
    value
        .strip_prefix("origin-access-identity/cloudfront/")
        .filter(|s| !s.is_empty() && !s.contains('/'))
        .ok_or_else(|| {
            Error::new(
                "InvalidOriginAccessIdentity",
                "Invalid origin access identity path",
            )
        })
}
pub(super) fn validate(db: &Connection, ctx: &Context, origin: &Value) -> Result<(), Error> {
    let oac = text(origin, "OriginAccessControlId");
    let oai = identity(origin)?;
    if !oac.is_empty() && !oai.is_empty() {
        return Err(Error::new(
            "IllegalOriginAccessConfiguration",
            "An origin cannot use both OAC and OAI",
        ));
    }
    if !oai.is_empty() {
        load(db, ctx, "origin-access-identity", oai).map_err(|e| {
            if e.status == StatusCode::NOT_FOUND {
                Error::new(
                    "InvalidOriginAccessIdentity",
                    "Origin access identity does not exist",
                )
            } else {
                e
            }
        })?;
    }
    if !oac.is_empty() {
        let (doc, _) = load(db, ctx, "origin-access-control", oac).map_err(|e| {
            if e.status == StatusCode::NOT_FOUND {
                Error::new(
                    "InvalidOriginAccessControl",
                    "Origin access control does not exist",
                )
            } else {
                e
            }
        })?;
        if origin.get("S3OriginConfig").is_some()
            && text(
                &doc["OriginAccessControlConfig"],
                "OriginAccessControlOriginType",
            ) != "s3"
        {
            return Err(Error::new(
                "IllegalOriginAccessConfiguration",
                "An S3 origin requires an S3 origin access control",
            ));
        }
    }
    Ok(())
}
fn used(db: &Connection, ctx: &Context, kind: &str, id: &str) -> Result<bool, Error> {
    Ok(control::all(db, ctx)?.iter().any(|doc| {
        items(&doc["DistributionConfig"]["Origins"])
            .iter()
            .any(|origin| {
                if kind == "origin-access-control" {
                    text(origin, "OriginAccessControlId") == id
                } else {
                    identity(origin).ok() == Some(id)
                }
            })
    }))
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
    let oac = kind == "origin-access-control";
    let path = if oac {
        &segments[1..]
    } else if segments.get(1) == Some(&"cloudfront") {
        &segments[2..]
    } else {
        return Err(Error::unsupported("origin access identity path"));
    };
    let (name, key, list) = names(kind);
    match (method.as_str(), path) {
        ("POST", []) | ("PUT", [_, "config"]) => {
            if root != key {
                return Err(invalid(format!("Expected {key}")));
            }
            let update = method == Method::PUT;
            let id = if update {
                path[0].to_owned()
            } else if oac {
                etag()
            } else {
                identifier("E")
            };
            let previous = if update {
                let (doc, version) = load(db, ctx, kind, &id)?;
                control::check_match(headers, &version)?;
                Some(doc)
            } else {
                None
            };
            let label = if oac {
                let label = required(&input, "Name")?;
                if label.len() > 64 {
                    return Err(invalid("Origin access control name exceeds 64 characters"));
                }
                if !matches!(text(&input, "SigningProtocol"), "sigv4" | "sigv4a")
                    || !matches!(
                        text(&input, "SigningBehavior"),
                        "always" | "never" | "no-override" | "always-amz-auth"
                    )
                    || !matches!(
                        text(&input, "OriginAccessControlOriginType"),
                        "s3" | "mediastore" | "mediapackagev2" | "lambda"
                    )
                {
                    return Err(invalid(
                        "Invalid origin access control signing configuration",
                    ));
                }
                if let Some(old) = &previous
                    && (old[key]["OriginAccessControlOriginType"]
                        != input["OriginAccessControlOriginType"]
                        || old[key]["SigningProtocol"] != input["SigningProtocol"]
                        || (text(&old[key], "SigningBehavior") == "always-amz-auth")
                            != (text(&input, "SigningBehavior") == "always-amz-auth"))
                    && used(db, ctx, kind, &id)?
                {
                    return Err(Error::new(
                        "IllegalUpdate",
                        "An attached origin access control cannot change its origin type or signing protocol",
                    ));
                }
                label.to_owned()
            } else {
                let label = required(&input, "CallerReference")?;
                if let Some(old) = &previous
                    && old[key]["CallerReference"] != input["CallerReference"]
                {
                    return Err(invalid("CallerReference cannot be changed"));
                }
                if !input["Comment"].is_string() {
                    return Err(invalid("Comment is required"));
                }
                label.to_owned()
            };
            if db.query_row("SELECT EXISTS(SELECT 1 FROM cloudfront_policies WHERE partition=?1 AND account=?2 AND kind=?3 AND name=?4 AND id<>?5)",params![ctx.partition(),ctx.account,kind,label,id],|r|r.get::<_,bool>(0))? {return Err(error(&format!("{name}AlreadyExists"),"The name or caller reference already exists",StatusCode::CONFLICT));}
            if oac {
                control::defaults(&mut input, json!({"Description":""}));
            }
            let version = etag();
            let mut doc = json!({"Id":id,key:input});
            if !oac {
                doc["S3CanonicalUserId"] = previous
                    .map(|v| v["S3CanonicalUserId"].clone())
                    .unwrap_or_else(|| {
                        json!(format!(
                            "{}{}",
                            uuid::Uuid::new_v4().simple(),
                            uuid::Uuid::new_v4().simple()
                        ))
                    });
            }
            db.execute("INSERT INTO cloudfront_policies(partition,account,kind,id,name,document,etag) VALUES(?1,?2,?3,?4,?5,?6,?7) ON CONFLICT(partition,account,kind,id) DO UPDATE SET name=excluded.name,document=excluded.document,etag=excluded.etag",params![ctx.partition(),ctx.account,kind,id,label,doc.to_string(),version])?;
            let out = Output::new(name, doc).version(version);
            Ok(if update {
                out
            } else {
                out.created(format!(
                    "/2020-05-31/{kind}{}/{id}",
                    if oac { "" } else { "/cloudfront" }
                ))
            })
        }
        ("GET", []) => {
            let mut stmt=db.prepare("SELECT document FROM cloudfront_policies WHERE partition=?1 AND account=?2 AND kind=?3 ORDER BY id")?;
            let rows = stmt
                .query_map(params![ctx.partition(), ctx.account, kind], |r| {
                    r.get::<_, String>(0)
                })?
                .map(|r| {
                    let doc: Value = serde_json::from_str(&r?)?;
                    let mut summary = doc[key].clone();
                    summary["Id"] = doc["Id"].clone();
                    if !oac {
                        summary.as_object_mut().unwrap().remove("CallerReference");
                        summary["S3CanonicalUserId"] = doc["S3CanonicalUserId"].clone();
                    }
                    Ok(summary)
                })
                .collect::<Result<Vec<Value>, Error>>()?;
            Ok(Output::new(list, control::page(rows, query)?))
        }
        ("GET", [id]) => {
            let (doc, version) = load(db, ctx, kind, id)?;
            Ok(Output::new(name, doc).version(version))
        }
        ("GET", [id, "config"]) => {
            let (doc, version) = load(db, ctx, kind, id)?;
            Ok(Output::new(key, doc[key].clone()).version(version))
        }
        ("DELETE", [id]) => {
            let (_, version) = load(db, ctx, kind, id)?;
            control::check_match(headers, &version)?;
            if used(db, ctx, kind, id)? {
                return Err(error(
                    &format!("{name}InUse"),
                    "The origin access resource is attached to a distribution",
                    StatusCode::CONFLICT,
                ));
            }
            db.execute("DELETE FROM cloudfront_policies WHERE partition=?1 AND account=?2 AND kind=?3 AND id=?4",params![ctx.partition(),ctx.account,kind,id])?;
            Ok(Output::empty(StatusCode::NO_CONTENT))
        }
        _ => Err(Error::unsupported(kind)),
    }
}

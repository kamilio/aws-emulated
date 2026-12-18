use super::*;
use std::collections::BTreeSet;

pub(super) fn load(db: &Connection, ctx: &Context, id: &str) -> Result<(Value, String), Error> {
    let row: Option<(String, String)> = db.query_row("SELECT document,etag FROM cloudfront_distributions WHERE partition=?1 AND account=?2 AND id=?3", params![ctx.partition(), ctx.account, id], |r| Ok((r.get(0)?,r.get(1)?))).optional()?;
    let (document, version) = row.ok_or_else(|| {
        error(
            "NoSuchDistribution",
            "The specified distribution does not exist",
            StatusCode::NOT_FOUND,
        )
    })?;
    let mut document: Value = serde_json::from_str(&document)?;
    defaults(
        &mut document["DistributionConfig"],
        json!({"OriginGroups":{"Quantity":0}}),
    );
    keys::active(db, ctx, &mut document)?;
    Ok((document, version))
}
fn save(db: &Connection, ctx: &Context, doc: &Value, version: &str) -> Result<(), Error> {
    db.execute("UPDATE cloudfront_distributions SET document=?1,etag=?2 WHERE partition=?3 AND account=?4 AND id=?5", params![doc.to_string(), version, ctx.partition(), ctx.account, text(doc,"Id")])?;
    origins::bind(db, ctx, doc)?;
    Ok(())
}
pub(super) fn all(db: &Connection, ctx: &Context) -> Result<Vec<Value>, Error> {
    let mut statement = db.prepare("SELECT document FROM cloudfront_distributions WHERE partition=?1 AND account=?2 ORDER BY id")?;
    statement
        .query_map(params![ctx.partition(), ctx.account], |r| {
            r.get::<_, String>(0)
        })?
        .map(|r| Ok(serde_json::from_str(&r?)?))
        .collect()
}
pub(super) fn check_match(headers: &HeaderMap, version: &str) -> Result<(), Error> {
    if headers.get("if-match").and_then(|h| h.to_str().ok()) != Some(version) {
        return Err(Error::new(
            "InvalidIfMatchVersion",
            "The If-Match version is missing or not valid for the resource",
        ));
    }
    Ok(())
}
pub(super) fn quantity(v: &Value) -> Result<(), Error> {
    if let Some(map) = v.as_object() {
        if let Some(q) = map.get("Quantity")
            && number(q) != Some(items(v).len() as u64)
        {
            return Err(Error::new(
                "InconsistentQuantities",
                "Quantity does not match Items",
            ));
        }
        for value in map.values() {
            quantity(value)?;
        }
    } else if let Some(rows) = v.as_array() {
        for row in rows {
            quantity(row)?;
        }
    }
    Ok(())
}
pub(super) fn defaults(v: &mut Value, values: Value) {
    for (k, value) in values.as_object().expect("defaults object") {
        if v.get(k).is_none() {
            v[k] = value.clone();
        }
    }
}
fn normalize(
    db: &Connection,
    ctx: &Context,
    id: Option<&str>,
    config: &mut Value,
) -> Result<(), Error> {
    required(config, "CallerReference")?;
    match config.get("ConnectionMode").and_then(Value::as_str) {
        None | Some("direct") => {}
        Some("tenant-only") => {
            if !items(&config["Aliases"]).is_empty()
                || config.get("Staging").map(boolean).transpose()?.unwrap_or(false)
            {
                return Err(invalid("Tenant-only distributions cannot have aliases or be staging distributions"));
            }
        }
        _ => return Err(invalid("Invalid connection mode")),
    }
    if let Some(id) = id && config["ConnectionMode"] != "tenant-only" {
        tenants::check_distribution_unused(db, ctx, id)?;
    }
    if !config["Comment"].is_string() {
        return Err(invalid("Comment is required"));
    }
    boolean(&config["Enabled"])?;
    quantity(config)?;
    let origins = items(&config["Origins"]);
    if origins.is_empty() {
        return Err(invalid("At least one origin is required"));
    }
    let mut ids = BTreeSet::new();
    for origin in origins {
        if !ids.insert(required(origin, "Id")?) {
            return Err(invalid("Duplicate origin Id"));
        }
        access::validate(db, ctx, origin)?;
        let domain = required(origin, "DomainName")?;
        if domain.contains(['/', ' ', '\r', '\n']) {
            return Err(invalid("Invalid origin domain name"));
        }
        if !text(origin, "OriginPath").is_empty() && !text(origin, "OriginPath").starts_with('/') {
            return Err(invalid("OriginPath must begin with /"));
        }
        if ["CustomOriginConfig", "S3OriginConfig", "VpcOriginConfig"]
            .iter().filter(|key| origin.get(**key).is_some()).count() != 1
        {
            return Err(invalid(
                "Each origin requires exactly one origin configuration",
            ));
        }
        for row in items(&origin["CustomHeaders"]) {
            let name = required(row, "HeaderName")?;
            let lower = name.to_ascii_lowercase();
            if name.parse::<axum::http::HeaderName>().is_err()
                || text(row, "HeaderValue")
                    .parse::<axum::http::HeaderValue>()
                    .is_err()
                || matches!(
                    lower.as_str(),
                    "host"
                        | "content-length"
                        | "connection"
                        | "transfer-encoding"
                        | "trailer"
                        | "te"
                        | "upgrade"
                        | "proxy-authorization"
                        | "proxy-authenticate"
                )
                || lower.starts_with("x-amz-")
                || lower.starts_with("x-edge-")
            {
                return Err(invalid("Invalid origin custom header"));
            }
        }
        for (field, minimum, maximum) in
            [("ConnectionAttempts", 1, 3), ("ConnectionTimeout", 1, 10)]
        {
            if let Some(value) = origin.get(field)
                && !number(value).is_some_and(|n| (minimum..=maximum).contains(&n))
            {
                return Err(invalid(format!("Invalid {field}")));
            }
        }
        if let Some(vpc) = origin.get("VpcOriginConfig") {
            if let Some(owner) = vpc.get("OwnerAccountId")
                && owner != &ctx.account
            {
                return Err(Error::unsupported("Cross-account VPC origins"));
            }
            vpc_origins::check(db, ctx, required(vpc, "VpcOriginId")?)?;
        }
        if let Some(custom) = origin.get("CustomOriginConfig").or_else(|| origin.get("VpcOriginConfig")) {
            for (field, maximum) in [("OriginReadTimeout", 120), ("OriginKeepaliveTimeout", 300)] {
                if let Some(value) = custom.get(field)
                    && !number(value).is_some_and(|n| (1..=maximum).contains(&n))
                {
                    return Err(invalid(format!("Invalid {field}")));
                }
            }
            if let Some(value) = origin.get("ResponseCompletionTimeout")
                && !number(value).is_some_and(|n| {
                    n == 0 || n >= number(&custom["OriginReadTimeout"]).unwrap_or(30)
                })
            {
                return Err(invalid(
                    "ResponseCompletionTimeout must be zero or at least OriginReadTimeout",
                ));
            }
        }
        if let Some(custom) = origin.get("CustomOriginConfig") {
            if !matches!(
                text(custom, "OriginProtocolPolicy"),
                "http-only" | "https-only" | "match-viewer"
            ) {
                return Err(invalid("Invalid OriginProtocolPolicy"));
            }
            for port in ["HTTPPort", "HTTPSPort"] {
                if !number(&custom[port]).is_some_and(|n| n > 0 && n <= 65535) {
                    return Err(invalid(format!("Invalid {port}")));
                }
            }
        }
    }
    let origin_ids = ids.clone();
    for group in items(&config["OriginGroups"]) {
        if !ids.insert(required(group, "Id")?) {
            return Err(invalid("Duplicate origin group Id"));
        }
        let members = items(&group["Members"]);
        if members.len() != 2 || members[0]["OriginId"] == members[1]["OriginId"] {
            return Err(invalid("An origin group requires two distinct origins"));
        }
        for member in members {
            if !origin_ids.contains(required(member, "OriginId")?) {
                return Err(invalid(
                    "An origin group member must name an existing origin",
                ));
            }
        }
        let codes = items(&group["FailoverCriteria"]["StatusCodes"]);
        let mut unique = BTreeSet::new();
        if codes.is_empty()
            || codes.iter().any(|code| {
                !number(code).is_some_and(|code| {
                    [400, 403, 404, 416, 500, 502, 503, 504].contains(&code) && unique.insert(code)
                })
            })
        {
            return Err(invalid("Invalid or duplicate origin failover status codes"));
        }
        if !matches!(text(group, "SelectionCriteria"), "" | "default") {
            return Err(invalid("Only default origin selection is supported"));
        }
    }
    let mut errors = BTreeSet::new();
    for custom in items(&config["CustomErrorResponses"]) {
        let code = number(&custom["ErrorCode"])
            .filter(|code| (400..=599).contains(code))
            .ok_or_else(|| invalid("Invalid custom error status"))?;
        if !errors.insert(code) {
            return Err(invalid("Duplicate custom error status"));
        }
        if let Some(code) = custom.get("ResponseCode")
            && !number(code).is_some_and(|code| (200..=599).contains(&code))
        {
            return Err(invalid("Invalid custom response status"));
        }
        let path = text(custom, "ResponsePagePath");
        if !path.is_empty()
            && (!path.starts_with('/') || path.contains(['?', '#']) || path.parse::<Uri>().is_err())
        {
            return Err(invalid(
                "ResponsePagePath must be a path without query or fragment",
            ));
        }
        if let Some(ttl) = custom.get("ErrorCachingMinTTL")
            && number(ttl).is_none()
        {
            return Err(invalid("ErrorCachingMinTTL must be nonnegative"));
        }
    }
    for behavior in
        std::iter::once(&config["DefaultCacheBehavior"]).chain(items(&config["CacheBehaviors"]))
    {
        super::realtime_logs::validate_association(db,ctx,behavior)?;
        if !ids.contains(required(behavior, "TargetOriginId")?) {
            return Err(error(
                "NoSuchOrigin",
                "The target origin does not exist",
                StatusCode::NOT_FOUND,
            ));
        }
        if !matches!(
            text(behavior, "ViewerProtocolPolicy"),
            "allow-all" | "https-only" | "redirect-to-https"
        ) {
            return Err(invalid("Invalid ViewerProtocolPolicy"));
        }
        for (field, kind) in [
            ("CachePolicyId", "cache-policy"),
            ("OriginRequestPolicyId", "origin-request-policy"),
            ("ResponseHeadersPolicyId", "response-headers-policy"),
        ] {
            if !text(behavior, field).is_empty() {
                policies::load(db, ctx, kind, text(behavior, field))?;
            }
        }
        keys::validate_behavior(db, ctx, behavior)?;
        let methods = items(&behavior["AllowedMethods"]);
        if !methods.is_empty() {
            let methods: BTreeSet<_> = methods.iter().filter_map(Value::as_str).collect();
            if ![
                vec!["GET", "HEAD"],
                vec!["GET", "HEAD", "OPTIONS"],
                vec!["GET", "HEAD", "OPTIONS", "PUT", "PATCH", "POST", "DELETE"],
            ]
            .iter()
            .any(|v| v.iter().copied().collect::<BTreeSet<_>>() == methods)
            {
                return Err(invalid("Invalid AllowedMethods"));
            }
        }
    }
    let aliases: Vec<_> = items(&config["Aliases"])
        .iter()
        .map(|v| v.as_str().unwrap_or_default().to_ascii_lowercase())
        .collect();
    if aliases
        .iter()
        .any(|s| s.is_empty() || s.contains(['/', ':', ' ']))
        || aliases.iter().collect::<BTreeSet<_>>().len() != aliases.len()
    {
        return Err(invalid("Invalid or duplicate aliases"));
    }
    for alias in &aliases {
        if db.query_row("SELECT EXISTS(SELECT 1 FROM cloudfront_tenant_domains WHERE partition=?1 AND domain=?2)",
            params![ctx.partition(),alias], |row| row.get::<_,bool>(0))? {
            return Err(error("CNAMEAlreadyExists","An alias belongs to a distribution tenant",StatusCode::CONFLICT));
        }
    }
    let mut binding = config["AnycastIpListId"].as_str().filter(|s| !s.is_empty());
    for other in all(db, ctx)? {
        if Some(text(&other, "Id")) == id {
            // Older databases can have a binding predating the Anycast catalog.
            if other["DistributionConfig"]["AnycastIpListId"] == config["AnycastIpListId"] {
                binding = None;
            }
            continue;
        }
        if items(&other["DistributionConfig"]["Aliases"])
            .iter()
            .any(|a| aliases.contains(&a.as_str().unwrap_or_default().to_ascii_lowercase()))
        {
            return Err(error(
                "CNAMEAlreadyExists",
                "An alias is already associated with another distribution",
                StatusCode::CONFLICT,
            ));
        }
    }
    if let Some(list) = binding {
        anycast::check(db, ctx, list)?;
    }
    defaults(
        config,
        json!({"Aliases":{"Quantity":0},"DefaultRootObject":"","OriginGroups":{"Quantity":0},"CacheBehaviors":{"Quantity":0},"CustomErrorResponses":{"Quantity":0},"PriceClass":"PriceClass_All","ViewerCertificate":{"CloudFrontDefaultCertificate":true,"MinimumProtocolVersion":"TLSv1"},"Restrictions":{"GeoRestriction":{"RestrictionType":"none","Quantity":0}},"WebACLId":"","HttpVersion":"http2","IsIPV6Enabled":true,"Staging":false,"Logging":{"Enabled":false,"IncludeCookies":false,"Bucket":"","Prefix":""}}),
    );
    deployment::association(db,ctx,id,config)?;
    standard_logs::normalize(&mut config["Logging"])?;
    certificates::normalize(&mut config["ViewerCertificate"], id.is_some())?;
    Ok(())
}
pub(super) fn tag_list(stored: &Value) -> Value {
    json!({"Items":stored.as_object().unwrap().iter().map(|(k,v)|json!({"Key":k,"Value":v})).collect::<Vec<_>>()})
}

pub(super) fn tags(v: &Value) -> Result<Value, Error> {
    let mut result = serde_json::Map::new();
    for tag in items(v) {
        let key = required(tag, "Key")?;
        if key.chars().count() > 128
            || key.to_ascii_lowercase().starts_with("aws:")
            || text(tag, "Value").chars().count() > 256
        {
            return Err(Error::new("InvalidTagging", "Invalid tag"));
        }
        if result
            .insert(key.into(), json!(text(tag, "Value")))
            .is_some()
        {
            return Err(Error::new("InvalidTagging", "Duplicate tag key"));
        }
    }
    if result.len() > 50 {
        return Err(Error::new("InvalidTagging", "At most 50 tags are allowed"));
    }
    Ok(Value::Object(result))
}
pub(super) fn page_size(query: &Value) -> Result<usize, Error> {
    query
        .get("MaxItems")
        .map(number)
        .unwrap_or(Some(100))
        .filter(|n| *n > 0 && *n <= 1000)
        .map(|n| n as usize)
        .ok_or_else(|| invalid("MaxItems must be between 1 and 1000"))
}

// Group and tenant queries include the marker and one lookahead row.
pub(super) fn summary_page(
    rows: &mut rusqlite::Rows<'_>,
    marker: &str,
    max: usize,
    field: &str,
) -> Result<Value, Error> {
    if !marker.is_empty()
        && rows
            .next()?
            .map(|r| r.get::<_, String>(0))
            .transpose()?
            .as_deref()
            != Some(marker)
    {
        return Err(invalid("Invalid marker"));
    }
    let mut summaries = Vec::new();
    while summaries.len() < max
        && let Some(row) = rows.next()?
    {
        let mut doc: Value = serde_json::from_str(&row.get::<_, String>(1)?)?;
        doc.as_object_mut().unwrap().remove("Ipv6Enabled");
        doc.as_object_mut().unwrap().remove("Parameters");
        doc["ETag"] = json!(row.get::<_, String>(2)?);
        summaries.push(doc);
    }
    let mut result = json!({});
    if rows.next()?.is_some() {
        result["NextMarker"] = summaries[max - 1]["Id"].clone();
    }
    result[field] = Value::Array(summaries);
    Ok(result)
}

pub(super) fn page(rows: Vec<Value>, query: &Value) -> Result<Value, Error> {
    let max = page_size(query)?;
    let marker = text(query, "Marker");
    let start = if marker.is_empty() {
        0
    } else {
        rows.iter()
            .position(|r| r.as_str().unwrap_or_else(|| text(r, "Id")) == marker)
            .ok_or_else(|| invalid("Invalid marker"))?
            + 1
    };
    let end = (start + max).min(rows.len());
    let mut out =
        json!({"Marker":marker,"MaxItems":max,"IsTruncated":end<rows.len(),"Quantity":end-start});
    if end > start {
        out["Items"] = json!(rows[start..end]);
    }
    if end < rows.len() {
        out["NextMarker"] = rows[end - 1]
            .as_str()
            .map(|id| json!(id))
            .unwrap_or_else(|| rows[end - 1]["Id"].clone());
    }
    Ok(out)
}
pub(super) fn summary(doc: Value) -> Value {
    let mut row = doc["DistributionConfig"].clone();
    row.as_object_mut().unwrap().remove("CallerReference");
    if row.get("ConnectionMode").is_none() { row["ConnectionMode"] = json!("direct"); }
    for k in ["Id", "ARN", "Status", "LastModifiedTime", "DomainName"] {
        row[k] = doc[k].clone();
    }
    row
}
pub(super) struct Write {
    pub id: String,
    pub config: Value,
    version: Option<String>,
    tags: Value,
    primary: Option<(String,String)>,
    promotion: Option<(String,String,String)>,
}
impl Write {
    #[allow(clippy::too_many_arguments)]
    pub fn prepare(
        db: &Connection,
        ctx: &Context,
        method: &Method,
        path: &str,
        query: &Value,
        headers: &HeaderMap,
        root: &str,
        input: &Value,
    ) -> Result<Option<Self>, Error> {
        let Some(path) = path.strip_prefix("/2020-05-31/") else {
            return Ok(None);
        };
        let segments: Vec<_> = path.split('/').collect();
        let mut primary=None;
        let mut promotion=None;
        let (id, mut config, version, initial_tags) = match (method.as_str(), segments.as_slice()) {
            ("POST", ["distribution"]) => {
                let tagged = query.get("WithTags").is_some();
                if root
                    != if tagged {
                        "DistributionConfigWithTags"
                    } else {
                        "DistributionConfig"
                    }
                {
                    return Err(invalid("Expected distribution configuration"));
                }
                let config = if tagged {
                    input["DistributionConfig"].clone()
                } else {
                    input.clone()
                };
                (identifier("E"), config, None, tags(&input["Tags"])?)
            }
            ("POST", ["distribution", source, "copy"]) => {
                let (doc,version)=load(db,ctx,source)?;check_match(headers,&version)?;
                if headers.get("staging").and_then(|h|h.to_str().ok())!=Some("true") {return Err(invalid("CopyDistribution requires Staging=true"));}
                if boolean(&doc["DistributionConfig"]["Staging"])? {return Err(invalid("Cannot copy a staging distribution"));}
                if all(db,ctx)?.iter().any(|d|text(d,"_PrimaryDistributionId")==*source){return Err(error("StagingDistributionInUse","Primary already has a staging distribution",StatusCode::CONFLICT));}
                let mut config=doc["DistributionConfig"].clone();config["CallerReference"]=json!(required(input,"CallerReference")?);
                config["Aliases"]=json!({"Quantity":0});config["ContinuousDeploymentPolicyId"]=json!("");config["Staging"]=json!(true);
                config["Enabled"]=json!(input.get("Enabled").map(boolean).transpose()?.unwrap_or(true));
                primary=Some(((*source).into(),version));
                (identifier("E"),config,None,json!({}))
            }
            ("PUT", ["distribution", id, "promote-staging-config"]) => {
                let (doc,version)=load(db,ctx,id)?;
                let staging=required(query,"StagingDistributionId")?;let (stage,stage_version)=load(db,ctx,staging)?;
                if text(&stage,"_PrimaryDistributionId")!=*id || !boolean(&stage["DistributionConfig"]["Staging"])? {return Err(invalid("Staging distribution does not belong to this primary"));}
                let expected=format!("{version}, {stage_version}");check_match(headers,&expected)?;
                let policy=text(&doc["DistributionConfig"],"ContinuousDeploymentPolicyId").to_owned();
                if policy.is_empty(){return Err(invalid("Primary has no continuous deployment policy"));}
                let mut config=stage["DistributionConfig"].clone();
                for key in ["CallerReference","Aliases","ContinuousDeploymentPolicyId"]{config[key]=doc["DistributionConfig"][key].clone();}
                config["Staging"]=json!(false);promotion=Some((staging.into(),stage_version,policy));
                ((*id).into(),config,Some(version),Value::Null)
            }
            ("PUT", ["distribution", id, "config"]) => {
                let (doc, version) = load(db, ctx, id)?;
                check_match(headers, &version)?;
                if root != "DistributionConfig" {
                    return Err(invalid("Expected DistributionConfig"));
                }
                if input.get("Staging").map(boolean).transpose()?.unwrap_or(false)!=boolean(&doc["DistributionConfig"]["Staging"])? {return Err(invalid("Staging cannot be changed"));}
                if input["CallerReference"] != doc["DistributionConfig"]["CallerReference"] {
                    return Err(invalid("CallerReference cannot be changed"));
                }
                ((*id).to_owned(), input.clone(), Some(version), Value::Null)
            }
            _ => return Ok(None),
        };
        normalize(db, ctx, version.as_ref().map(|_| id.as_str()), &mut config)?;
        let write = Self {
            id,
            config,
            version,
            tags: initial_tags,
            primary,
            promotion,
        };
        write.check(db, ctx)?;
        Ok(Some(write))
    }
    fn check(&self, db: &Connection, ctx: &Context) -> Result<(), Error> {
        if let Some((id,version))=&self.primary {
            if load(db,ctx,id)?.1!=*version {return Err(Error::new("InvalidIfMatchVersion","Primary distribution changed"));}
            if all(db,ctx)?.iter().any(|d|text(d,"_PrimaryDistributionId")==id){return Err(error("StagingDistributionInUse","Primary already has a staging distribution",StatusCode::CONFLICT));}
        }
        if let Some((id,version,_))=&self.promotion {if load(db,ctx,id)?.1!=*version{return Err(Error::new("InvalidIfMatchVersion","Staging distribution changed"));}}
        if let Some(version) = &self.version {
            if load(db, ctx, &self.id)?.1 != *version {
                return Err(Error::new("InvalidIfMatchVersion", "The distribution changed during certificate validation"));
            }
        } else if db.query_row("SELECT EXISTS(SELECT 1 FROM cloudfront_distributions WHERE partition=?1 AND account=?2 AND reference=?3)",params![ctx.partition(),ctx.account,required(&self.config,"CallerReference")?],|r|r.get::<_,bool>(0))? {
            return Err(error("DistributionAlreadyExists","CallerReference has already been used",StatusCode::CONFLICT));
        }
        Ok(())
    }
    pub fn save(
        mut self,
        db: &Connection,
        ctx: &Context,
        token: Option<&str>,
        logging: Option<&Value>,
    ) -> Result<Output, Error> {
        self.check(db, ctx)?;
        normalize(
            db,
            ctx,
            self.version.as_ref().map(|_| self.id.as_str()),
            &mut self.config,
        )?;
        certificates::bind(db, ctx, &self.id, token)?;
        standard_logs::bind(db, ctx, &self.id, logging)?;
        let version = etag();
        if self.version.is_some() {
            let (mut doc, _) = load(db, ctx, &self.id)?;
            doc["DistributionConfig"] = self.config;
            doc["LastModifiedTime"] = json!(now());
            keys::active(db, ctx, &mut doc)?;
            save(db, ctx, &doc, &version)?;
            if let Some((_,_,policy))=&self.promotion {deployment::disable(db,ctx,policy)?;}
            return Ok(Output::new("Distribution", doc).version(version));
        }
        let id = &self.id;
        let domain = if ctx.partition() == "aws-cn" {
            "cloudfront.cn"
        } else {
            "cloudfront.net"
        };
        let mut doc = json!({"Id":id,"ARN":format!("arn:{}:cloudfront::{}:distribution/{id}",ctx.partition(),ctx.account),"Status":"Deployed","LastModifiedTime":now(),"InProgressInvalidationBatches":0,"DomainName":format!("{}.{domain}",id.to_ascii_lowercase()),"ActiveTrustedSigners":{"Enabled":false,"Quantity":0},"ActiveTrustedKeyGroups":{"Enabled":false,"Quantity":0},"DistributionConfig":self.config});
        if let Some((primary,_))=&self.primary {doc["_PrimaryDistributionId"]=json!(primary);}
        keys::active(db, ctx, &mut doc)?;
        db.execute("INSERT INTO cloudfront_distributions(partition,account,id,reference,document,etag,tags) VALUES(?1,?2,?3,?4,?5,?6,?7)",params![ctx.partition(),ctx.account,id,required(&doc["DistributionConfig"],"CallerReference")?,doc.to_string(),version,self.tags.to_string()])?;
        origins::bind(db, ctx, &doc)?;
        Ok(Output::new("Distribution", doc)
            .version(version)
            .created(format!("/2020-05-31/distribution/{id}")))
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn dispatch(
    db: &Connection,
    ctx: &Context,
    method: &Method,
    path: &str,
    query: &Value,
    headers: &HeaderMap,
    root: &str,
    input: Value,
) -> Result<Output, Error> {
    let path = path
        .strip_prefix("/2020-05-31/")
        .ok_or_else(|| Error::unsupported(path))?;
    let segments: Vec<_> = path.split('/').collect();
    if let [resource @ ("distribution-tenant" | "distribution"), id, "invalidation", ..] = segments.as_slice() {
        if *resource == "distribution" {
            load(db, ctx, id)?;
        } else if !db.query_row(
            "SELECT EXISTS(SELECT 1 FROM cloudfront_tenants WHERE partition=?1 AND account=?2 AND id=?3)",
            params![ctx.partition(), ctx.account, id], |row| row.get::<_, bool>(0),
        )? {
            return Err(error("EntityNotFound", "Unknown distribution tenant", StatusCode::NOT_FOUND));
        }
        if method == Method::POST && root != "InvalidationBatch" {
            return Err(invalid("Expected InvalidationBatch"));
        }
        return invalidations(db, ctx, method, &segments, query, &input);
    }
    if matches!(segments[0], "distribution-tenant" | "distribution-tenants" | "distribution-tenants-by-customization") {
        return tenants::dispatch(db, ctx, method, &segments, query, headers, &input);
    }
    if matches!(segments[0], "connection-group" | "connection-groups") {
        return connection_groups::dispatch(db, ctx, method, &segments, query, headers, &input);
    }
    if segments[0] == "vpc-origin" {
        return vpc_origins::dispatch(db, ctx, method, &segments, query, headers, &input);
    }
    if segments[0] == "anycast-ip-list" {
        return anycast::dispatch(db, ctx, method, &segments, query, headers, &input);
    }
    if segments[0]=="continuous-deployment-policy" {return deployment::dispatch(db,ctx,method,&segments,query,headers,input);}
    if matches!(
        segments[0],
        "cache-policy" | "origin-request-policy" | "response-headers-policy"
    ) {
        return policies::dispatch(db, ctx, method, &segments, query, headers, root, input);
    }
    if matches!(
        segments[0],
        "origin-access-control" | "origin-access-identity"
    ) {
        return access::dispatch(db, ctx, method, &segments, query, headers, root, input);
    }
    if matches!(segments[0], "public-key" | "key-group") {
        return keys::dispatch(db, ctx, method, &segments, query, headers, root, input);
    }
    if matches!(segments[0],"realtime-log-config"|"get-realtime-log-config"|"delete-realtime-log-config"|"distributionsByRealtimeLogConfig") {
        return super::realtime_logs::dispatch(db,ctx,method,segments[0],query,input);
    }
    if let ["distributions", id, "monitoring-subscription"] = segments.as_slice() {
        return monitoring::dispatch(db, ctx, method, id, input);
    }
    match (method.as_str(), segments.as_slice()) {
        ("GET", [kind, id])
            if matches!(
                *kind,
                "distributionsByCachePolicyId"
                    | "distributionsByOriginRequestPolicyId"
                    | "distributionsByResponseHeadersPolicyId"
                    | "distributionsByAnycastIpListId"
            ) =>
        {
            let (field, policy) = match *kind {
                "distributionsByCachePolicyId" => ("CachePolicyId", Some("cache-policy")),
                "distributionsByOriginRequestPolicyId" => {
                    ("OriginRequestPolicyId", Some("origin-request-policy"))
                }
                "distributionsByResponseHeadersPolicyId" => {
                    ("ResponseHeadersPolicyId", Some("response-headers-policy"))
                }
                _ => ("AnycastIpListId", None),
            };
            if id.is_empty() {
                return Err(invalid("Resource ID is required"));
            }
            if let Some(policy) = policy {
                policies::load(db, ctx, policy, id)?;
            }
            let direct = if policy.is_some() {
                format!("$.DistributionConfig.DefaultCacheBehavior.{field}")
            } else {
                format!("$.DistributionConfig.{field}")
            };
            let mut statement = db.prepare("SELECT CASE WHEN ?5 THEN id ELSE document END FROM cloudfront_distributions WHERE partition=?1 AND account=?2 AND (json_extract(document,?3)=?4 OR (?5 AND EXISTS(SELECT 1 FROM json_each(document,'$.DistributionConfig.CacheBehaviors.Items') behavior WHERE json_extract(behavior.value,?6)=?4))) ORDER BY id")?;
            let rows = statement
                .query_map(
                    params![
                        ctx.partition(),
                        ctx.account,
                        direct,
                        id,
                        policy.is_some(),
                        format!("$.{field}")
                    ],
                    |r| r.get::<_, String>(0),
                )?
                .map(|row| {
                    let row = row?;
                    Ok(if policy.is_some() {
                        json!(row)
                    } else {
                        summary(serde_json::from_str(&row)?)
                    })
                })
                .collect::<Result<Vec<_>, Error>>()?;
            if policy.is_none() && rows.is_empty() {
                anycast::check(db, ctx, id)?;
            }
            let result = page(rows, query)?;
            Ok(Output::new(
                if policy.is_some() {
                    "DistributionIdList"
                } else {
                    "DistributionList"
                },
                result,
            ))
        }
        ("GET", [kind @ ("distributionsByVpcOriginId" | "distributionsByOwnedResource"), resource]) => {
            let owned = *kind == "distributionsByOwnedResource";
            let arn;
            let id = if owned {
                arn = percent_encoding::percent_decode_str(resource).decode_utf8()
                    .map_err(|_| invalid("Invalid resource ARN encoding"))?;
                let prefix = format!("arn:{}:cloudfront::{}:vpcorigin/", ctx.partition(), ctx.account);
                arn.strip_prefix(&prefix).filter(|id| !id.is_empty() && !id.contains('/'))
                    .ok_or_else(|| invalid("Expected an owned VPC origin ARN"))?
            } else {
                *resource
            };
            vpc_origins::check(db, ctx, id)?;
            let ids = vpc_origins::distributions(db, ctx, id, text(query, "Marker"), page_size(query)? + 2)?;
            let mut result = page(ids, query)?;
            if owned {
                if let Some(rows) = result["Items"].as_array_mut() {
                    for id in rows {
                        *id = json!({"DistributionId": id, "OwnerAccountId": ctx.account});
                    }
                }
                Ok(Output::new("DistributionList", result))
            } else {
                Ok(Output::new("DistributionIdList", result))
            }
        }
        ("GET", ["distribution"] | ["distributionsByConnectionMode", _]) => {
            let mode = segments.get(1).copied();
            if !matches!(mode, None | Some("direct" | "tenant-only")) {
                return Err(invalid("Invalid connection mode"));
            }
            let rows = all(db, ctx)?
                .into_iter()
                .map(summary)
                .filter(|row| mode.is_none_or(|mode| row["ConnectionMode"] == mode))
                .collect();
            Ok(Output::new("DistributionList", page(rows, query)?))
        }
        ("GET", ["distribution", id]) => {
            let (doc, version) = load(db, ctx, id)?;
            Ok(Output::new("Distribution", doc).version(version))
        }
        ("GET", ["distribution", id, "config"]) => {
            let (doc, version) = load(db, ctx, id)?;
            Ok(
                Output::new("DistributionConfig", doc["DistributionConfig"].clone())
                    .version(version),
            )
        }
        ("DELETE", ["distribution", id]) => {
            let (doc, version) = load(db, ctx, id)?;
            deployment::deletion(db,ctx,&doc)?;
            check_match(headers, &version)?;
            if boolean(&doc["DistributionConfig"]["Enabled"])? {
                return Err(error(
                    "DistributionNotDisabled",
                    "Disable the distribution before deleting it",
                    StatusCode::CONFLICT,
                ));
            }
            tenants::check_distribution_unused(db, ctx, id)?;
            certificates::release(db, ctx, id)?;
            db.execute("DELETE FROM cloudfront_monitoring_subscriptions WHERE partition=?1 AND account=?2 AND distribution=?3", params![ctx.partition(), ctx.account, id])?;
            db.execute("DELETE FROM cloudfront_log_targets WHERE partition=?1 AND account=?2 AND distribution=?3",params![ctx.partition(),ctx.account,id])?;
            db.execute("DELETE FROM cloudfront_s3_origins WHERE partition=?1 AND account=?2 AND distribution=?3",params![ctx.partition(),ctx.account,id])?;
            db.execute("DELETE FROM cloudfront_invalidations WHERE partition=?1 AND account=?2 AND distribution=?3",params![ctx.partition(),ctx.account,id])?;
            db.execute(
                "DELETE FROM cloudfront_distributions WHERE partition=?1 AND account=?2 AND id=?3",
                params![ctx.partition(), ctx.account, id],
            )?;
            Ok(Output::empty(StatusCode::NO_CONTENT))
        }
        (_, ["tagging"]) => {
            let arn = required(query, "Resource")?;
            let prefix = format!("arn:{}:cloudfront::{}:", ctx.partition(), ctx.account);
            let missing = || error("NoSuchResource", "Resource does not exist", StatusCode::NOT_FOUND);
            let (kind,id) = arn.strip_prefix(&prefix).and_then(|s| s.split_once('/')).ok_or_else(missing)?;
            let table = match kind {
                "distribution" => "cloudfront_distributions",
                "anycast-ip-list" => "cloudfront_anycast",
                "vpcorigin" => "cloudfront_vpc_origins",
                "connection-group" => "cloudfront_connection_groups",
                "distribution-tenant" => "cloudfront_tenants",
                _ => return Err(missing()),
            };
            let raw = db.query_row(&format!("SELECT tags FROM {table} WHERE partition=?1 AND account=?2 AND id=?3"),
                params![ctx.partition(),ctx.account,id],|r| r.get::<_,String>(0)).optional()?.ok_or_else(missing)?;
            let mut stored: Value = serde_json::from_str(&raw)?;
            if method == Method::GET {
                return Ok(Output::new(
                    "Tags",
                    tag_list(&stored),
                ));
            }
            if method != Method::POST {
                return Err(Error::unsupported(path));
            }
            if query.get("Operation").and_then(Value::as_str) == Some("Tag") && root == "Tags" {
                stored
                    .as_object_mut()
                    .unwrap()
                    .extend(tags(&input)?.as_object().unwrap().clone());
                if stored.as_object().unwrap().len() > 50 {
                    return Err(Error::new("InvalidTagging", "At most 50 tags are allowed"));
                }
            } else if query.get("Operation").and_then(Value::as_str) == Some("Untag")
                && root == "TagKeys"
            {
                for key in items(&input) {
                    stored
                        .as_object_mut()
                        .unwrap()
                        .remove(key.as_str().ok_or_else(|| invalid("Invalid tag key"))?);
                }
            } else {
                return Err(invalid("Invalid tagging operation"));
            }
            db.execute(&format!("UPDATE {table} SET tags=?1 WHERE partition=?2 AND account=?3 AND id=?4"),params![stored.to_string(),ctx.partition(),ctx.account,id])?;
            Ok(Output::empty(StatusCode::NO_CONTENT))
        }
        _ => Err(Error::unsupported(path)),
    }
}
fn invalidations(
    db: &Connection,
    ctx: &Context,
    method: &Method,
    segments: &[&str],
    query: &Value,
    input: &Value,
) -> Result<Output, Error> {
    let resource = segments[0];
    let id = segments[1];
    let tail = &segments[3..];
    let mut stmt=db.prepare("SELECT document FROM cloudfront_invalidations WHERE partition=?1 AND account=?2 AND distribution=?3 ORDER BY id")?;
    let rows = stmt
        .query_map(params![ctx.partition(), ctx.account, id], |r| {
            r.get::<_, String>(0)
        })?
        .map(|r| Ok(serde_json::from_str(&r?)?))
        .collect::<Result<Vec<Value>, Error>>()?;
    match (method.as_str(), tail) {
        ("POST", []) => {
            let reference = required(input, "CallerReference")?;
            quantity(input)?;
            let paths = items(&input["Paths"]);
            if paths.is_empty()
                || paths
                    .iter()
                    .any(|p| !p.as_str().is_some_and(|s| s.starts_with('/')))
            {
                return Err(invalid("Invalidation paths must begin with /"));
            }
            if let Some(existing) = rows
                .into_iter()
                .find(|v| text(&v["InvalidationBatch"], "CallerReference") == reference)
            {
                if existing["InvalidationBatch"] != *input {
                    return Err(Error::new(
                        "InvalidationBatchAlreadyExists",
                        "CallerReference identifies a different invalidation batch",
                    ));
                }
                let location = format!(
                    "/2020-05-31/{resource}/{id}/invalidation/{}",
                    text(&existing, "Id")
                );
                return Ok(Output::new("Invalidation", existing).created(location));
            }
            let inv = identifier("I");
            let doc =
                json!({"Id":inv,"Status":"Completed","CreateTime":now(),"InvalidationBatch":input});
            db.execute("INSERT INTO cloudfront_invalidations(partition,account,distribution,id,document) VALUES(?1,?2,?3,?4,?5)",params![ctx.partition(),ctx.account,id,inv,doc.to_string()])?;
            Ok(Output::new("Invalidation", doc)
                .created(format!("/2020-05-31/{resource}/{id}/invalidation/{inv}")))
        }
        ("GET", []) => Ok(Output::new(
            "InvalidationList",
            page(
                rows.into_iter()
                    .map(|mut v| {
                        v.as_object_mut().unwrap().remove("InvalidationBatch");
                        v
                    })
                    .collect(),
                query,
            )?,
        )),
        ("GET", [inv]) => Ok(Output::new(
            "Invalidation",
            rows.into_iter()
                .find(|v| text(v, "Id") == *inv)
                .ok_or_else(|| {
                    error(
                        "NoSuchInvalidation",
                        "Invalidation does not exist",
                        StatusCode::NOT_FOUND,
                    )
                })?,
        )),
        _ => Err(Error::unsupported("invalidation")),
    }
}

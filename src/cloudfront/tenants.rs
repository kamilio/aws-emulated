use super::*;

fn missing() -> Error {
    error(
        "EntityNotFound",
        "Distribution tenant or associated resource not found",
        StatusCode::NOT_FOUND,
    )
}

pub(super) fn check_distribution_unused(
    db: &Connection,
    ctx: &Context,
    id: &str,
) -> Result<(), Error> {
    if db.query_row("SELECT EXISTS(SELECT 1 FROM cloudfront_tenants WHERE partition=?1 AND account=?2 AND json_extract(document,'$.DistributionId')=?3)",params![ctx.partition(),ctx.account,id],|r|r.get::<_,bool>(0))?{
        return Err(error("ResourceInUse","Distribution has tenants",StatusCode::CONFLICT));
    }
    Ok(())
}

fn domain(value: &str) -> Result<String, Error> {
    let name = value.trim_end_matches('.').to_ascii_lowercase();
    if name.starts_with("*.") {
        return Err(Error::unsupported("Wildcard tenant domains"));
    }
    if name.len() > 253
        || !name.contains('.')
        || name.split('.').any(|label| {
            label.is_empty()
                || label.len() > 63
                || label.starts_with('-')
                || label.ends_with('-')
                || !label
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || c == b'-')
        })
    {
        return Err(invalid("Invalid tenant domain"));
    }
    Ok(name)
}

fn customization_arn<'a>(
    ctx: &Context,
    arn: &'a str,
    service: &str,
    resource: &str,
) -> Result<&'a str, Error> {
    let parts: Vec<_> = arn.splitn(6, ':').collect();
    if parts.len() != 6
        || parts[0] != "arn"
        || parts[1] != ctx.partition()
        || parts[2] != service
        || parts[3].is_empty()
        || parts[4].len() != 12
        || !parts[4].bytes().all(|c| c.is_ascii_digit())
        || !parts[5]
            .strip_prefix(resource)
            .is_some_and(|id| !id.is_empty())
    {
        return Err(invalid("Invalid tenant customization ARN"));
    }
    Ok(arn)
}

fn configure(db: &Connection, ctx: &Context, input: &Value, doc: &mut Value) -> Result<(), Error> {
    for field in ["ManagedCertificateRequest", "Parameters"] {
        if input.get(field).is_some() {
            return Err(Error::unsupported(&format!("Tenant {field}")));
        }
    }
    if let Some(customizations) = input.get("Customizations") {
        if !customizations.is_object() {
            return Err(invalid("Customizations must be an object"));
        }
        if let Some(web_acl) = customizations.get("WebAcl") {
            match required(web_acl, "Action")? {
                "override" => {
                    customization_arn(ctx, required(web_acl, "Arn")?, "wafv2", "global/webacl/")?;
                }
                "disable" => {
                    if web_acl.get("Arn").is_some() {
                        return Err(invalid("Disabled WebAcl must not specify an Arn"));
                    }
                }
                _ => return Err(invalid("Invalid WebAcl Action")),
            }
        }
        if let Some(certificate) = customizations.get("Certificate") {
            customization_arn(ctx, required(certificate, "Arn")?, "acm", "certificate/")?;
        }
        if let Some(geo) = customizations.get("GeoRestrictions") {
            let restriction = required(geo, "RestrictionType")?;
            if !matches!(restriction, "none" | "blacklist" | "whitelist") {
                return Err(invalid("Invalid geographic RestrictionType"));
            }
            let locations = geo
                .get("Locations")
                .map(|locations| {
                    locations
                        .as_array()
                        .ok_or_else(|| invalid("Locations must be an array"))
                })
                .transpose()?;
            let count = locations.map_or(0, Vec::len);
            if (restriction == "none" && count != 0) || (restriction != "none" && count == 0) {
                return Err(invalid("Locations must match geographic RestrictionType"));
            }
            if let Some(locations) = locations {
                for location in locations {
                    if !location
                        .as_str()
                        .is_some_and(|s| s.len() == 2 && s.bytes().all(|c| c.is_ascii_uppercase()))
                    {
                        return Err(invalid(
                            "Locations must be two-letter uppercase country codes",
                        ));
                    }
                }
            }
        }
        doc["Customizations"] = customizations.clone();
    }
    for field in ["DistributionId", "ConnectionGroupId"] {
        if let Some(value) = input.get(field) {
            doc[field] = value.clone();
        }
    }
    let distribution = required(doc, "DistributionId")?;
    let (parent, _) = control::load(db, ctx, distribution).map_err(|e| {
        if e.code == "NoSuchDistribution" {
            missing()
        } else {
            e
        }
    })?;
    if parent["DistributionConfig"]["ConnectionMode"] != "tenant-only" {
        return Err(error(
            "InvalidAssociation",
            "Distribution must be tenant-only",
            StatusCode::CONFLICT,
        ));
    }
    if doc.get("ConnectionGroupId").is_none() || doc["ConnectionGroupId"]=="" {
        doc["ConnectionGroupId"]=json!(connection_groups::default_id(db,ctx)?);
    }else if !db.query_row("SELECT EXISTS(SELECT 1 FROM cloudfront_connection_groups WHERE partition=?1 AND account=?2 AND id=?3)",params![ctx.partition(),ctx.account,required(doc,"ConnectionGroupId")?],|r|r.get::<_,bool>(0))? {
        return Err(missing());
    }
    if let Some(enabled) = input.get("Enabled") {
        doc["Enabled"] = json!(boolean(enabled)?);
    }
    if input.get("Domains").is_some() || doc.get("Domains").is_none() {
        let items = input["Domains"]
            .as_array()
            .filter(|a| (1..=5).contains(&a.len()))
            .ok_or_else(|| invalid("Specify one to five domains"))?;
        let mut names = std::collections::BTreeSet::new();
        let mut domains = Vec::new();
        for item in items {
            let name = domain(required(item, "Domain")?)?;
            if !names.insert(name.clone()) {
                return Err(invalid("Duplicate domain"));
            }
            domains.push(json!({"Domain":name,"Status":"active"}));
        }
        doc["Domains"] = Value::Array(domains);
    }
    doc["LastModifiedTime"] = json!(now());
    Ok(())
}

// Domain claims commit in the same transaction as the tenant and its version.
fn bind(db: &Connection, ctx: &Context, doc: &Value) -> Result<(), Error> {
    let id = required(doc, "Id")?;
    db.execute(
        "DELETE FROM cloudfront_tenant_domains WHERE partition=?1 AND account=?2 AND tenant=?3",
        params![ctx.partition(), ctx.account, id],
    )?;
    for entry in doc["Domains"].as_array().unwrap() {
        let name = required(entry, "Domain")?;
        let occupied:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM cloudfront_distributions d,json_each(d.document,'$.DistributionConfig.Aliases.Items') a WHERE d.partition=?1 AND lower(a.value)=?2)",params![ctx.partition(),name],|r|r.get(0))?;
        if occupied || db.execute("INSERT INTO cloudfront_tenant_domains(partition,account,tenant,domain) VALUES(?1,?2,?3,?4) ON CONFLICT(partition,domain) DO NOTHING",params![ctx.partition(),ctx.account,id,name])?==0{
            return Err(error("CNAMEAlreadyExists","Domain is already associated",StatusCode::CONFLICT));
        }
    }
    Ok(())
}

fn output(mut doc: Value, version: String, tags: &Value) -> Output {
    doc["Tags"] = control::tag_list(tags);
    Output::new("DistributionTenant", doc).version(version)
}

fn list(db: &Connection, ctx: &Context, input: &Value) -> Result<Output, Error> {
    let filter = &input["AssociationFilter"];
    let dist = filter["DistributionId"].as_str();
    let group = filter["ConnectionGroupId"].as_str();
    let marker = text(input, "Marker");
    let max = control::page_size(input)?;
    let mut stmt = db.prepare(
        "SELECT id,document,etag FROM cloudfront_tenants WHERE partition=?1 AND account=?2
        AND (?3 IS NULL OR json_extract(document,'$.DistributionId')=?3)
        AND (?4 IS NULL OR json_extract(document,'$.ConnectionGroupId')=?4)
        AND id>=?5 ORDER BY id LIMIT ?6",
    )?;
    let mut rows = stmt.query(params![
        ctx.partition(),
        ctx.account,
        dist,
        group,
        marker,
        max as i64 + 2
    ])?;
    let result = control::summary_page(&mut rows, marker, max, "DistributionTenantList")?;
    Ok(Output::new("ListDistributionTenantsResult", result))
}

fn list_by_customization(db: &Connection, ctx: &Context, input: &Value) -> Result<Output, Error> {
    let (path, arn) = match (input.get("WebACLArn"), input.get("CertificateArn")) {
        (Some(_), None) => (
            "$.Customizations.WebAcl.Arn",
            customization_arn(
                ctx,
                required(input, "WebACLArn")?,
                "wafv2",
                "global/webacl/",
            )?,
        ),
        (None, Some(_)) => (
            "$.Customizations.Certificate.Arn",
            customization_arn(
                ctx,
                required(input, "CertificateArn")?,
                "acm",
                "certificate/",
            )?,
        ),
        _ => {
            return Err(invalid(
                "Specify exactly one of WebACLArn or CertificateArn",
            ));
        }
    };
    let marker = text(input, "Marker");
    let max = control::page_size(input)?;
    let mut stmt = db.prepare(
        "SELECT id,document,etag FROM cloudfront_tenants WHERE partition=?1 AND account=?2
        AND json_extract(document,?3)=?4 AND id>=?5 ORDER BY id LIMIT ?6",
    )?;
    let mut rows = stmt.query(params![
        ctx.partition(),
        ctx.account,
        path,
        arn,
        marker,
        max as i64 + 2
    ])?;
    let result = control::summary_page(&mut rows, marker, max, "DistributionTenantList")?;
    Ok(Output::new(
        "ListDistributionTenantsByCustomizationResult",
        result,
    ))
}

pub(super) fn dispatch(
    db: &Connection,
    ctx: &Context,
    method: &Method,
    path: &[&str],
    query: &Value,
    headers: &HeaderMap,
    input: &Value,
) -> Result<Output, Error> {
    let (lookup, key) = match (method.as_str(), path) {
        ("POST", ["distribution-tenants"]) => return list(db, ctx, input),
        ("POST", ["distribution-tenants-by-customization"]) => {
            return list_by_customization(db, ctx, input);
        }
        ("POST", ["distribution-tenant"]) => {
            let name = required(input, "Name")?;
            if !(3..=128).contains(&name.len())
                || !name.as_bytes()[0].is_ascii_alphanumeric()
                || !name.as_bytes()[name.len() - 1].is_ascii_alphanumeric()
                || !name
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || b"-.".contains(&c))
            {
                return Err(invalid("Invalid tenant name"));
            }
            let id = identifier("DT");
            let arn = format!(
                "arn:{}:cloudfront::{}:distribution-tenant/{id}",
                ctx.partition(),
                ctx.account
            );
            let mut doc = json!({"Id":id,"Name":name,"Arn":arn,"Enabled":true,"Status":"Deployed","CreatedTime":now()});
            configure(db, ctx, input, &mut doc)?;
            let tags = control::tags(&input["Tags"])?;
            let version = etag();
            if db.execute("INSERT INTO cloudfront_tenants(partition,account,id,name,document,etag,tags) VALUES(?1,?2,?3,?4,?5,?6,?7) ON CONFLICT(partition,account,name) DO NOTHING",params![ctx.partition(),ctx.account,id,name,doc.to_string(),version,tags.to_string()])?==0{
                return Err(error("EntityAlreadyExists","Tenant name already exists",StatusCode::CONFLICT));
            }
            bind(db, ctx, &doc)?;
            let mut out = output(doc, version, &tags);
            out.status = StatusCode::CREATED;
            return Ok(out);
        }
        ("GET", ["distribution-tenant"]) => (
            "id=(SELECT tenant FROM cloudfront_tenant_domains WHERE partition=?1 AND account=?2 AND domain=?3)",
            domain(required(query, "domain")?)?,
        ),
        ("GET", ["distribution-tenant", key]) => {
            let key = percent_encoding::percent_decode_str(key)
                .decode_utf8()
                .map_err(|_| missing())?;
            match key.strip_prefix(&format!(
                "arn:{}:cloudfront::{}:distribution-tenant/",
                ctx.partition(),
                ctx.account
            )) {
                Some(id) => ("id=?3", id.to_owned()),
                None => ("(id=?3 OR name=?3)", key.into_owned()),
            }
        }
        ("PUT" | "DELETE", ["distribution-tenant", id]) => ("id=?3", id.to_string()),
        _ => return Err(Error::unsupported("Distribution tenant operation")),
    };
    let (raw,version,tags)=db.query_row(&format!("SELECT document,etag,tags FROM cloudfront_tenants WHERE partition=?1 AND account=?2 AND {lookup} ORDER BY id=?3 DESC LIMIT 1"),params![ctx.partition(),ctx.account,key],|r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,String>(2)?))).optional()?.ok_or_else(missing)?;
    let mut doc: Value = serde_json::from_str(&raw)?;
    let tags: Value = serde_json::from_str(&tags)?;
    if method == Method::GET {
        return Ok(output(doc, version, &tags));
    }
    control::check_match(headers, &version)?;
    if method == Method::DELETE {
        if doc["Enabled"] == true {
            return Err(error(
                "ResourceNotDisabled",
                "Disable the tenant first",
                StatusCode::CONFLICT,
            ));
        }
        db.execute("DELETE FROM cloudfront_invalidations WHERE partition=?1 AND account=?2 AND distribution=?3",params![ctx.partition(),ctx.account,key])?;
        db.execute(
            "DELETE FROM cloudfront_tenants WHERE partition=?1 AND account=?2 AND id=?3",
            params![ctx.partition(), ctx.account, key],
        )?;
        return Ok(Output::empty(StatusCode::NO_CONTENT));
    }
    configure(db, ctx, input, &mut doc)?;
    if input.get("Domains").is_some() {
        bind(db, ctx, &doc)?;
    }
    let version = etag();
    db.execute("UPDATE cloudfront_tenants SET document=?1,etag=?2 WHERE partition=?3 AND account=?4 AND id=?5",params![doc.to_string(),version,ctx.partition(),ctx.account,key])?;
    Ok(output(doc, version, &tags))
}

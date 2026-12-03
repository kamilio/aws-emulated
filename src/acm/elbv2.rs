//! Durable certificate references for independently running load balancers.
use super::*;

fn material(db: &Connection, ctx: &Context, request: &Value) -> Result<Value, Error> {
    let certs = request["certificates"]
        .as_array()
        .filter(|v| !v.is_empty() && v.len() <= 26)
        .ok_or_else(|| invalid("One to 26 certificates are required"))?;
    let mut materials = serde_json::Map::new();
    for cert in certs {
        let arn = cert
            .as_str()
            .ok_or_else(|| invalid("Invalid certificate ARN"))?;
        let (doc, value, _) = load(db, ctx, arn)?;
        if doc["NotAfter"].as_i64().is_none_or(|t| t <= now()) {
            return Err(invalid("Certificate is expired"));
        }
        certified_key(&value)?;
        materials.insert(arn.to_owned(), value);
    }
    let root: Option<String> = db
        .query_row(
            "SELECT json_extract(material,'$.Certificate') FROM acm_authority WHERE id=1",
            [],
            |r| r.get(0),
        )
        .optional()?;
    Ok(
        json!({"owner":request["owner"],"token":request["token"],"materials":materials,"authority":root}),
    )
}

pub fn service(store: &Store, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    if action == "GetCertificateAuthority" {
        let root: Option<String> = store
            .lock()?
            .query_row(
                "SELECT json_extract(material,'$.Certificate') FROM acm_authority WHERE id=1",
                [],
                |r| r.get(0),
            )
            .optional()?;
        return Ok(json!({"CertificateAuthority":root}));
    }
    let owner = required(input, "owner")?;
    let token = required(input, "token")?;
    let prefix = format!(
        "arn:{}:elasticloadbalancing:{}:{}:",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    let distribution = owner
        .strip_prefix(&format!(
            "arn:{}:cloudfront::{}:distribution/",
            ctx.partition(),
            ctx.account
        ))
        .is_some_and(|id| !id.is_empty() && id.bytes().all(|v| v.is_ascii_alphanumeric()));
    let suffix = owner
        .strip_prefix(&format!("{prefix}listener/"))
        .filter(|v| v.starts_with("app/") || v.starts_with("net/"));
    if suffix.is_none() && !distribution || distribution && ctx.region != "us-east-1" {
        return Err(invalid(
            "Certificate owner must be a listener in this region or a CloudFront distribution in us-east-1",
        ));
    }
    if token.len() != 32 || !token.bytes().all(|c| c.is_ascii_hexdigit()) {
        return Err(invalid("Invalid certificate reference token"));
    }
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let previous: Option<(String,String,bool)> = tx.query_row("SELECT owner,request,released FROM acm_elbv2_references WHERE account=?1 AND region=?2 AND token=?3",params![ctx.account,ctx.region,token],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
    if previous
        .as_ref()
        .is_some_and(|(saved, _, _)| saved != owner)
    {
        return Err(invalid(
            "Certificate reference token belongs to another listener",
        ));
    }
    if action == "ReleaseListenerCertificates" {
        tx.execute("INSERT INTO acm_elbv2_references(account,region,token,owner,request,released) VALUES(?1,?2,?3,?4,'null',1) ON CONFLICT(account,region,token) DO UPDATE SET released=1",params![ctx.account,ctx.region,token,owner])?;
        tx.commit()?;
        return Ok(json!({}));
    }
    if !matches!(
        action,
        "AcquireListenerCertificates" | "GetListenerCertificates"
    ) {
        return Err(Error::unsupported(action));
    }
    if let Some((_, saved, released)) = previous {
        if released {
            return Err(invalid("Certificate references have already been released"));
        }
        let request: Value = serde_json::from_str(&saved)?;
        if action == "AcquireListenerCertificates" && request != *input {
            return Err(Error::new(
                "IdempotentParameterMismatch",
                "Certificate references were requested with different parameters",
            ));
        }
        return material(&tx, ctx, &request);
    }
    if action == "GetListenerCertificates" {
        return Err(invalid("Certificate reference is unavailable"));
    }
    if let Some(suffix) = suffix {
        if suffix
            .rsplit_once('/')
            .map(|(v, _)| format!("{prefix}loadbalancer/{v}"))
            .as_deref()
            != Some(required(input, "loadBalancerArn")?)
        {
            return Err(invalid("Listener does not belong to this load balancer"));
        }
    } else if input["certificates"]
        .as_array()
        .is_none_or(|certs| certs.len() != 1)
    {
        return Err(invalid(
            "A CloudFront distribution requires one certificate",
        ));
    }
    let response = material(&tx, ctx, input)?;
    tx.execute("INSERT INTO acm_elbv2_references(account,region,token,owner,request,released) VALUES(?1,?2,?3,?4,?5,0)",params![ctx.account,ctx.region,token,owner,input.to_string()])?;
    tx.commit()?;
    Ok(response)
}

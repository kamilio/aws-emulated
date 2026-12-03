use super::*;

pub(crate) fn migrate(db: &Connection) -> Result<(), Error> {
    db.execute_batch("CREATE TABLE IF NOT EXISTS cloudfront_s3_origins(partition TEXT NOT NULL,account TEXT NOT NULL,distribution TEXT NOT NULL,origin TEXT NOT NULL,domain TEXT NOT NULL,owner TEXT NOT NULL,PRIMARY KEY(partition,account,distribution,origin));")?;
    let mut stmt = db.prepare("SELECT partition,account,document FROM cloudfront_distributions")?;
    let docs = stmt
        .query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    for (partition, account, doc) in docs {
        let ctx = Context {
            account,
            region: match partition.as_str() {
                "aws-cn" => "cn-north-1",
                "aws-us-gov" => "us-gov-west-1",
                _ => "us-east-1",
            }
            .into(),
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        bind(db, &ctx, &serde_json::from_str(&doc)?)?;
    }
    Ok(())
}
pub(super) fn bind(db: &Connection, ctx: &Context, doc: &Value) -> Result<(), Error> {
    let local = cfg!(feature = "s3")
        || db.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='s3_buckets')",
            [],
            |r| r.get::<_, bool>(0),
        )?;
    let id = text(doc, "Id");
    let mut kept = Vec::new();
    for origin in items(&doc["DistributionConfig"]["Origins"]) {
        if origin.get("S3OriginConfig").is_none() {
            continue;
        }
        let origin_id = required(origin, "Id")?;
        let domain = required(origin, "DomainName")?;
        kept.push(origin_id);
        db.execute("INSERT INTO cloudfront_s3_origins(partition,account,distribution,origin,domain,owner) VALUES(?1,?2,?3,?4,?5,?6) ON CONFLICT(partition,account,distribution,origin) DO UPDATE SET domain=excluded.domain,owner=CASE WHEN cloudfront_s3_origins.domain=excluded.domain THEN cloudfront_s3_origins.owner ELSE excluded.owner END",params![ctx.partition(),ctx.account,id,origin_id,domain,if local{"local"}else{"remote"}])?;
    }
    let mut stmt=db.prepare("SELECT origin FROM cloudfront_s3_origins WHERE partition=?1 AND account=?2 AND distribution=?3")?;
    let rows = stmt
        .query_map(params![ctx.partition(), ctx.account, id], |r| {
            r.get::<_, String>(0)
        })?
        .collect::<Result<Vec<_>, _>>()?;
    for row in rows {
        if !kept.contains(&row.as_str()) {
            db.execute("DELETE FROM cloudfront_s3_origins WHERE partition=?1 AND account=?2 AND distribution=?3 AND origin=?4",params![ctx.partition(),ctx.account,id,row])?;
        }
    }
    Ok(())
}
fn bucket(domain: &str) -> Result<&str, Error> {
    let split = domain
        .split_once(".s3.")
        .or_else(|| domain.split_once(".s3-"));
    if let Some((bucket, suffix)) = split
        && !bucket.is_empty()
        && !suffix.starts_with("website")
        && (suffix == "amazonaws.com"
            || suffix.ends_with(".amazonaws.com")
            || suffix == "amazonaws.com.cn"
            || suffix.ends_with(".amazonaws.com.cn")
            || suffix == "localhost"
            || suffix.ends_with(".localhost")
            || suffix.ends_with(".localhost.floci.io")
            || suffix == "localhost.floci.io")
    {
        return Ok(bucket);
    }
    Err(error(
        "InvalidOrigin",
        "Cannot identify an S3 REST bucket from this origin domain",
        StatusCode::BAD_GATEWAY,
    ))
}
#[allow(clippy::too_many_arguments)]
pub(super) async fn read(
    store: &Store,
    services: Option<&crate::discovery::Discovery>,
    ctx: &Context,
    doc: &Value,
    origin: &Value,
    method: &Method,
    path: &str,
    headers: &HeaderMap,
    viewer: &HeaderMap,
) -> Result<Response, Error> {
    let bucket = bucket(required(origin, "DomainName")?)?;
    let (owner, access) = {
        let db = store.lock()?;
        let binding:Option<(String,String)>=db.query_row("SELECT owner,domain FROM cloudfront_s3_origins WHERE partition=?1 AND account=?2 AND distribution=?3 AND origin=?4",params![ctx.partition(),ctx.account,text(doc,"Id"),text(origin,"Id")],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
        let (owner, _) = binding
            .filter(|(_, domain)| domain == text(origin, "DomainName"))
            .ok_or_else(|| {
                error(
                    "OperationAborted",
                    "The distribution origin changed; retry the request",
                    StatusCode::CONFLICT,
                )
            })?;
        let mut access = json!({"Type":"anonymous"});
        let oac = text(origin, "OriginAccessControlId");
        let oai = access::identity(origin)?;
        if !oac.is_empty() {
            let policy = access::load(&db, ctx, "origin-access-control", oac)?.0;
            let config = &policy["OriginAccessControlConfig"];
            if text(config, "SigningProtocol") != "sigv4"
                || text(config, "OriginAccessControlOriginType") != "s3"
                || text(config, "SigningBehavior") == "always-amz-auth"
            {
                return Err(Error::unsupported("S3 origin signing protocol"));
            }
            let viewer_auth = viewer
                .get("authorization")
                .and_then(|h| h.to_str().ok())
                .unwrap_or_default();
            match text(config, "SigningBehavior") {
                "always" => access = json!({"Type":"oac"}),
                "no-override" if viewer_auth.is_empty() => access = json!({"Type":"oac"}),
                "no-override" => {
                    access = json!({"Type":"viewer","Authorization":viewer_auth,"Token":viewer.get("x-amz-security-token").and_then(|v|v.to_str().ok()).unwrap_or_default()})
                }
                _ => {}
            }
        } else if !oai.is_empty() {
            let identity = access::load(&db, ctx, "origin-access-identity", oai)?.0;
            access = json!({"Type":"oai","Id":oai,"CanonicalUserId":identity["S3CanonicalUserId"]});
        }
        (owner, access)
    };
    let request = json!({"DistributionArn":doc["ARN"],"Bucket":bucket,"Path":path,"Method":method.as_str(),"Access":access,"Headers":headers.iter().filter_map(|(name,value)|value.to_str().ok().map(|value|json!([name.as_str(),value]))).collect::<Vec<_>>()});
    if owner == "local" {
        #[cfg(feature = "s3")]
        {
            return Ok(crate::s3::cloudfront::read(store, services, ctx, &request).await);
        }
        #[cfg(not(feature = "s3"))]
        {
            return Err(Error::new(
                "ServiceDisabled",
                "This origin retains a local S3 owner; restore the S3 module",
            ));
        }
    }
    let services = services.ok_or_else(|| {
        Error::new(
            "ServiceDisabled",
            "This S3 origin requires service discovery",
        )
    })?;
    let endpoint = services.endpoint("s3")?;
    let host = endpoint
        .host_str()
        .ok_or_else(|| Error::internal("Missing S3 endpoint host"))?;
    let port = endpoint
        .port_or_known_default()
        .ok_or_else(|| Error::internal("Missing S3 endpoint port"))?;
    let mut request=axum::http::Request::builder().method("POST").uri("/_aws/s3/cloudfront").header("host",format!("{host}:{port}")).header("content-type","application/json").header("authorization",format!("AWS4-HMAC-SHA256 Credential={}/19700101/{}/s3/aws4_request, SignedHeaders=host, Signature=local",ctx.account,ctx.region)).body(axum::body::Body::from(request.to_string())).map_err(|_|Error::internal("Invalid origin request"))?;
    request
        .headers_mut()
        .insert("connection", "close".parse().unwrap());
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        let stream = tokio::net::TcpStream::connect((host, port))
            .await
            .map_err(|e| e.to_string())?;
        serving::send(stream, request)
            .await
            .map(|r| r.map(axum::body::Body::new))
    })
    .await
    .map_err(|_| {
        error(
            "OriginTimeout",
            "Independent S3 did not respond",
            StatusCode::GATEWAY_TIMEOUT,
        )
    })?
    .map_err(|message| error("OriginConnectError", &message, StatusCode::BAD_GATEWAY))
}

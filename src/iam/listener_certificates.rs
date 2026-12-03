//! IAM retains certificate identity across independent listener references and renames.
use super::*;
use x509_parser::prelude::*;

fn response(
    db: &Connection,
    ctx: &Context,
    owner: &str,
    token: &str,
    identities: &Value,
    action: &str,
) -> Result<Value, Error> {
    let mut materials = serde_json::Map::new();
    let mut names = serde_json::Map::new();
    for (requested, id) in identities
        .as_object()
        .ok_or_else(|| Error::internal("Invalid certificate reference identities"))?
    {
        let raw: Option<String> = db.query_row("SELECT document FROM iam_resources WHERE partition=?1 AND account=?2 AND kind='ServerCertificate' AND json_extract(document,'$.ServerCertificateMetadata.ServerCertificateId')=?3",params![ctx.partition(),ctx.account,id.as_str()],|r|r.get(0)).optional()?;
        let doc: Value = serde_json::from_str(&raw.ok_or_else(|| {
            Error::new(
                "CertificateNotFound",
                "The referenced IAM certificate no longer exists",
            )
        })?)?;
        if action == "AcquireListenerCertificates" {
            let key = crate::certificates::certified_key(&doc["Material"])?;
            let (_, leaf) = X509Certificate::from_der(&key.cert[0])
                .map_err(|_| invalid("Invalid stored certificate"))?;
            if !leaf.validity().is_valid() {
                return Err(Error::new(
                    "UnsupportedCertificate",
                    "Certificate is expired or not yet valid",
                ));
            }
        }
        let current = required(&doc["ServerCertificateMetadata"], "Arn")?;
        names.insert(requested.clone(), json!(current));
        if action != "GetListenerCertificateNames" {
            materials.insert(current.to_owned(), doc["Material"].clone());
        }
    }
    Ok(json!({"owner":owner,"token":token,"materials":materials,"names":names}))
}

pub fn handle(store: &Store, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    if !matches!(
        action,
        "AcquireListenerCertificates"
            | "GetListenerCertificates"
            | "GetListenerCertificateNames"
            | "ReleaseListenerCertificates"
    ) {
        return Err(Error::unsupported(action));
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
    if token.len() != 32 || !token.bytes().all(|v| v.is_ascii_hexdigit()) {
        return Err(invalid("Invalid certificate reference token"));
    }
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let previous: Option<(String,String,String,bool)> = tx.query_row("SELECT owner,request,identities,released FROM iam_listener_certificates WHERE partition=?1 AND account=?2 AND region=?3 AND token=?4",params![ctx.partition(),ctx.account,ctx.region,token],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).optional()?;
    if previous
        .as_ref()
        .is_some_and(|(saved, _, _, _)| saved != owner)
    {
        return Err(invalid(
            "Certificate reference token belongs to another listener",
        ));
    }
    if action == "ReleaseListenerCertificates" {
        tx.execute("INSERT INTO iam_listener_certificates(partition,account,region,token,owner,request,identities,released) VALUES(?1,?2,?3,?4,?5,'null','{}',1) ON CONFLICT(partition,account,region,token) DO UPDATE SET released=1",params![ctx.partition(),ctx.account,ctx.region,token,owner])?;
        tx.commit()?;
        return Ok(json!({}));
    }
    if let Some((_, request, identities, released)) = previous {
        if released {
            return Err(invalid("Certificate references have already been released"));
        }
        if action == "AcquireListenerCertificates"
            && serde_json::from_str::<Value>(&request)? != *input
        {
            return Err(Error::new(
                "IdempotentParameterMismatch",
                "Certificate references were requested with different parameters",
            ));
        }
        return response(
            &tx,
            ctx,
            owner,
            token,
            &serde_json::from_str::<Value>(&identities)?,
            action,
        );
    }
    if action != "AcquireListenerCertificates" {
        return Err(invalid("Certificate reference is unavailable"));
    }
    if let Some(suffix) = suffix
        && suffix
            .rsplit_once('/')
            .map(|(v, _)| format!("{prefix}loadbalancer/{v}"))
            .as_deref()
            != Some(required(input, "loadBalancerArn")?)
    {
        return Err(invalid("Listener does not belong to this load balancer"));
    }
    let certs = input[if distribution {
        "certificateIds"
    } else {
        "certificates"
    }]
    .as_array()
    .filter(|v| {
        if distribution {
            v.len() == 1
        } else {
            !v.is_empty() && v.len() <= 26
        }
    })
    .ok_or_else(|| invalid("One to 26 certificates are required"))?;
    let prefix = format!(
        "arn:{}:iam::{}:server-certificate/",
        ctx.partition(),
        ctx.account
    );
    let mut identities = serde_json::Map::new();
    for selected in certs {
        let selected = selected
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| invalid("Invalid certificate identity"))?;
        let doc = if distribution {
            let row: Option<String> = tx.query_row("SELECT document FROM iam_resources WHERE partition=?1 AND account=?2 AND kind='ServerCertificate' AND json_extract(document,'$.ServerCertificateMetadata.ServerCertificateId')=?3",params![ctx.partition(),ctx.account,selected],|r|r.get(0)).optional()?;
            serde_json::from_str(&row.ok_or_else(|| {
                Error::new(
                    "CertificateNotFound",
                    "The IAM certificate ID does not exist",
                )
            })?)?
        } else {
            if !selected.starts_with(&prefix) {
                return Err(invalid(
                    "Certificate must identify IAM in this account and partition",
                ));
            }
            let doc = load(
                &tx,
                ctx,
                "ServerCertificate",
                selected.rsplit('/').next().unwrap_or_default(),
            )?;
            if doc["ServerCertificateMetadata"]["Arn"] != selected {
                return Err(Error::new(
                    "CertificateNotFound",
                    "The exact IAM certificate ARN does not exist",
                ));
            }
            doc
        };
        identities.insert(
            selected.to_owned(),
            doc["ServerCertificateMetadata"]["ServerCertificateId"].clone(),
        );
    }
    let identities = Value::Object(identities);
    let result = response(&tx, ctx, owner, token, &identities, action)?;
    tx.execute("INSERT INTO iam_listener_certificates(partition,account,region,token,owner,request,identities,released) VALUES(?1,?2,?3,?4,?5,?6,?7,0)",params![ctx.partition(),ctx.account,ctx.region,token,owner,input.to_string(),identities.to_string()])?;
    tx.commit()?;
    Ok(result)
}

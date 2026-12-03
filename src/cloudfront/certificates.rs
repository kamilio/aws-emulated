//! Distribution certificate ownership. Only references, never remote private keys, are persisted.
use super::*;
use crate::discovery::Discovery;

fn invalid_certificate(message: impl Into<String>) -> Error {
    Error::new("InvalidViewerCertificate", message)
}
pub(super) fn normalize(cert: &mut Value, update: bool) -> Result<(), Error> {
    let member = |key| text(cert, key).trim();
    let default = match cert.get("CloudFrontDefaultCertificate") {
        Some(Value::Bool(value)) => *value,
        Some(Value::String(value)) => match value.trim().to_ascii_lowercase().as_str() {
            "true" | "1" => true,
            "false" | "0" | "" => false,
            _ => return Err(invalid("Invalid CloudFrontDefaultCertificate")),
        },
        None | Some(Value::Null) => false,
        _ => return Err(invalid("Invalid CloudFrontDefaultCertificate")),
    };
    let protocol = member("MinimumProtocolVersion");
    if !matches!(
        protocol,
        "" | "SSLv3"
            | "TLSv1"
            | "TLSv1_2016"
            | "TLSv1.1_2016"
            | "TLSv1.2_2018"
            | "TLSv1.2_2019"
            | "TLSv1.2_2021"
            | "TLSv1.2_2025"
            | "TLSv1.3_2025"
    ) {
        return Err(Error::new(
            "InvalidMinimumProtocolVersion",
            "The minimum protocol version specified is not valid",
        ));
    }
    let support = member("SSLSupportMethod");
    if !matches!(support, "" | "sni-only" | "vip" | "static-ip") {
        return Err(invalid("Invalid SSLSupportMethod"));
    }
    if !default && protocol == "SSLv3" && support == "sni-only" {
        return Err(Error::new(
            if update {
                "InvalidMinimumProtocolVersion"
            } else {
                "InvalidProtocolSettings"
            },
            "SNI requires TLSv1 or higher",
        ));
    }
    let acm = member("ACMCertificateArn");
    let iam = member("IAMCertificateId");
    if !acm.is_empty() && !iam.is_empty() {
        return Err(invalid_certificate(
            "Specify ACMCertificateArn or IAMCertificateId, not both",
        ));
    }
    if !acm.is_empty() || !iam.is_empty() {
        if default {
            return Err(invalid_certificate(
                "A default certificate cannot be combined with a named certificate",
            ));
        }
        if protocol.is_empty() || support.is_empty() {
            return Err(invalid_certificate(
                "A named certificate requires MinimumProtocolVersion and SSLSupportMethod",
            ));
        }
    }
    if default {
        cert["MinimumProtocolVersion"] = json!("TLSv1");
    }
    Ok(())
}
pub(crate) fn migrate(db: &Connection) -> Result<(), Error> {
    db.execute_batch("CREATE TABLE IF NOT EXISTS cloudfront_certificates(token TEXT PRIMARY KEY,partition TEXT NOT NULL,account TEXT NOT NULL,distribution TEXT NOT NULL,service TEXT NOT NULL,identity TEXT NOT NULL,owner TEXT NOT NULL,state TEXT NOT NULL,expires INTEGER NOT NULL);
        CREATE INDEX IF NOT EXISTS cloudfront_certificate_distribution ON cloudfront_certificates(partition,account,distribution);")?;
    // Older distributions stored certificate metadata without an ownership receipt.
    // Queue acquisition without rewriting their config, ETag or resource identity.
    let rows = db
        .prepare("SELECT partition,account,id,document FROM cloudfront_distributions")?
        .query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    for (partition, account, id, document) in rows {
        if partition != "aws" {
            continue;
        }
        let doc: Value = serde_json::from_str(&document)?;
        let Some((service, identity)) = selected(&doc["DistributionConfig"]["ViewerCertificate"])
        else {
            continue;
        };
        let table = if service == "acm" {
            "acm_certificates"
        } else {
            "iam_resources"
        };
        let local = db.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name=?1)",
            [table],
            |r| r.get::<_, bool>(0),
        )?;
        db.execute("INSERT INTO cloudfront_certificates SELECT ?1,?2,?3,?4,?5,?6,?7,'legacy',0 WHERE NOT EXISTS(SELECT 1 FROM cloudfront_certificates WHERE partition=?2 AND account=?3 AND distribution=?4 AND state!='release')",params![uuid::Uuid::new_v4().simple().to_string(),partition,account,id,service,identity,if local { "local" } else { "remote" }])?;
    }
    Ok(())
}
fn selected(cert: &Value) -> Option<(&'static str, &str)> {
    if !text(cert, "ACMCertificateArn").trim().is_empty() {
        Some(("acm", text(cert, "ACMCertificateArn")))
    } else if !text(cert, "IAMCertificateId").trim().is_empty() {
        Some(("iam", text(cert, "IAMCertificateId")))
    } else {
        None
    }
}
struct Reference {
    token: String,
    account: String,
    distribution: String,
    service: String,
    identity: String,
    owner: String,
}
impl Reference {
    fn context(&self) -> Context {
        Context {
            account: self.account.clone(),
            region: "us-east-1".into(),
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        }
    }
    fn request(&self) -> Value {
        let mut request = json!({"owner":format!("arn:aws:cloudfront::{}:distribution/{}",self.account,self.distribution),"token":self.token});
        request[if self.service == "acm" {
            "certificates"
        } else {
            "certificateIds"
        }] = json!([self.identity]);
        request
    }
    fn local(&self, store: &Store, action: &str) -> Result<Value, Error> {
        match self.service.as_str() {
            #[cfg(feature = "acm")]
            "acm" => {
                crate::acm::service_load_balancer(store, &self.context(), action, &self.request())
            }
            #[cfg(feature = "iam")]
            "iam" => crate::iam::listener_certificates::handle(
                store,
                &self.context(),
                action,
                &self.request(),
            ),
            _ => {
                let _ = (store, action);
                Err(Error::new(
                    "ServiceDisabled",
                    "Restore the certificate's local owner module",
                ))
            }
        }
    }
    async fn call(
        &self,
        store: &Store,
        discovery: Option<&Discovery>,
        action: &str,
    ) -> Result<Value, Error> {
        if self.owner == "local" {
            return self.local(store, action);
        }
        let discovery = discovery.ok_or_else(|| {
            Error::new(
                "ServiceDisabled",
                "This certificate requires service discovery",
            )
        })?;
        discovery
            .json(
                &self.context(),
                &self.service,
                &format!(
                    "AwsEmulated{}.{}",
                    if self.service == "acm" { "Acm" } else { "Iam" },
                    action
                ),
                &self.request(),
            )
            .await
    }
}
pub(super) struct Acquisition<'a> {
    store: &'a Store,
    reference: Reference,
}
impl Drop for Acquisition<'_> {
    fn drop(&mut self) {
        // Cancellation and failed commits become cleanup work. A crash is covered by expiry.
        if let Ok(db) = self.store.lock() {
            let _ = db.execute("UPDATE cloudfront_certificates SET state='release' WHERE token=?1 AND state='preparing'", [&self.reference.token]);
        }
    }
}
impl Acquisition<'_> {
    pub fn token(&self) -> &str {
        &self.reference.token
    }
    fn result(result: Result<Value, Error>) -> Result<(), Error> {
        result.map(|_| ()).map_err(|e| {
            if e.status.is_server_error() || e.code == "ServiceDisabled" {
                e
            } else {
                invalid_certificate(e.message)
            }
        })
    }
    pub fn acquire_local(&self) -> Result<(), Error> {
        if self.reference.owner != "local" {
            return Err(Error::new(
                "ServiceDisabled",
                "Use handle_discovered for a remote certificate owner",
            ));
        }
        Self::result(
            self.reference
                .local(self.store, "AcquireListenerCertificates"),
        )
    }
    pub async fn acquire(&self, discovery: Option<&Discovery>) -> Result<(), Error> {
        Self::result(
            self.reference
                .call(self.store, discovery, "AcquireListenerCertificates")
                .await,
        )
    }
}
pub(super) fn prepare<'a>(
    store: &'a Store,
    ctx: &Context,
    write: &control::Write,
) -> Result<Option<Acquisition<'a>>, Error> {
    let cert = &write.config["ViewerCertificate"];
    let Some((service, identity)) = selected(cert) else {
        return Ok(None);
    };
    if ctx.partition() != "aws" {
        return Err(invalid_certificate(
            "CloudFront named certificates require the AWS partition and us-east-1",
        ));
    }
    if service == "acm"
        && !identity
            .strip_prefix(&format!(
                "arn:aws:acm:us-east-1:{}:certificate/",
                ctx.account
            ))
            .is_some_and(|id| !id.is_empty() && !id.contains('/'))
    {
        return Err(invalid_certificate(
            "The ACM certificate must belong to this account in us-east-1",
        ));
    }
    let db = store.lock()?;
    let previous: Option<String> = db.query_row("SELECT owner FROM cloudfront_certificates WHERE partition=?1 AND account=?2 AND distribution=?3 AND service=?4 AND identity=?5 AND state IN ('bound','legacy')",params![ctx.partition(),ctx.account,write.id,service,identity],|r|r.get(0)).optional()?;
    let owner = match previous {
        Some(owner) => owner,
        None => {
            let table = if service == "acm" {
                "acm_certificates"
            } else {
                "iam_resources"
            };
            let local = db.query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name=?1)",
                [table],
                |r| r.get::<_, bool>(0),
            )?;
            if local { "local" } else { "remote" }.into()
        }
    };
    let reference = Reference {
        token: uuid::Uuid::new_v4().simple().to_string(),
        account: ctx.account.clone(),
        distribution: write.id.clone(),
        service: service.into(),
        identity: identity.into(),
        owner,
    };
    db.execute("INSERT INTO cloudfront_certificates VALUES(?1,?2,?3,?4,?5,?6,?7,'preparing',unixepoch()+30)",params![reference.token,ctx.partition(),reference.account,reference.distribution,reference.service,reference.identity,reference.owner])?;
    Ok(Some(Acquisition { store, reference }))
}
pub(super) fn release(db: &Connection, ctx: &Context, id: &str) -> Result<(), Error> {
    db.execute("UPDATE cloudfront_certificates SET state='release' WHERE partition=?1 AND account=?2 AND distribution=?3 AND state IN ('bound','legacy')",params![ctx.partition(),ctx.account,id])?;
    Ok(())
}
pub(super) fn bind(
    db: &Connection,
    ctx: &Context,
    id: &str,
    token: Option<&str>,
) -> Result<(), Error> {
    release(db, ctx, id)?;
    if let Some(token) = token {
        let changed = db.execute("UPDATE cloudfront_certificates SET state='bound' WHERE token=?1 AND partition=?2 AND account=?3 AND distribution=?4 AND state='preparing' AND expires>unixepoch()",params![token,ctx.partition(),ctx.account,id])?;
        if changed != 1 {
            return Err(error(
                "OperationAborted",
                "Certificate admission expired; retry the request",
                StatusCode::CONFLICT,
            ));
        }
    }
    Ok(())
}
fn pending(store: &Store) -> Result<Vec<Reference>, Error> {
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    tx.execute("UPDATE cloudfront_certificates SET state='release' WHERE state='preparing' AND expires<=unixepoch()",[])?;
    let rows = tx.prepare("SELECT token,account,distribution,service,identity,owner FROM cloudfront_certificates WHERE state='release'")?.query_map([],|r|Ok(Reference{token:r.get(0)?,account:r.get(1)?,distribution:r.get(2)?,service:r.get(3)?,identity:r.get(4)?,owner:r.get(5)?}))?.collect::<Result<Vec<_>,_>>()?;
    tx.commit()?;
    Ok(rows)
}
fn forget(store: &Store, token: &str) -> Result<(), Error> {
    store.lock()?.execute(
        "DELETE FROM cloudfront_certificates WHERE token=?1 AND state='release'",
        [token],
    )?;
    Ok(())
}
fn legacy(store: &Store) -> Result<Vec<Reference>, Error> {
    let db = store.lock()?;
    Ok(db.prepare("SELECT token,account,distribution,service,identity,owner FROM cloudfront_certificates WHERE state='legacy'")?.query_map([],|r|Ok(Reference{token:r.get(0)?,account:r.get(1)?,distribution:r.get(2)?,service:r.get(3)?,identity:r.get(4)?,owner:r.get(5)?}))?.collect::<Result<Vec<_>,_>>()?)
}
fn adopted(store: &Store, token: &str) -> Result<(), Error> {
    store.lock()?.execute(
        "UPDATE cloudfront_certificates SET state='bound' WHERE token=?1 AND state='legacy'",
        [token],
    )?;
    Ok(())
}
pub(super) fn reconcile_local(store: &Store) -> Result<(), Error> {
    for reference in legacy(store)? {
        if reference.owner == "local"
            && reference
                .local(store, "AcquireListenerCertificates")
                .is_ok()
        {
            adopted(store, &reference.token)?;
        }
    }
    for reference in pending(store)? {
        if reference.owner == "local"
            && reference
                .local(store, "ReleaseListenerCertificates")
                .is_ok()
        {
            forget(store, &reference.token)?;
        }
    }
    Ok(())
}
/// Release replaced/deleted certificates and interrupted acquisitions. Retry periodically after outages.
pub async fn reconcile(store: &Store, discovery: Option<&Discovery>) -> Result<(), Error> {
    let mut failed = None;
    for reference in legacy(store)? {
        match reference
            .call(store, discovery, "AcquireListenerCertificates")
            .await
        {
            Ok(_) => adopted(store, &reference.token)?,
            Err(error) => failed = Some(error),
        }
    }
    for reference in pending(store)? {
        match reference
            .call(store, discovery, "ReleaseListenerCertificates")
            .await
        {
            Ok(_) => forget(store, &reference.token)?,
            Err(error) => failed = Some(error),
        }
    }
    if let Some(error) = failed {
        return Err(error);
    }
    Ok(())
}

//! Admissions pin stores before a function write; replaced claims are released durably.
use super::*;
struct Reference {
    token: String,
    ctx: Context,
    name: String,
    identity: String,
    arn: String,
}
impl Reference {
    fn input(&self) -> Value {
        json!({"Token":self.token,"Identity":self.identity,"Function":format!("arn:{}:cloudfront::{}:function/{}",self.ctx.partition(),self.ctx.account,self.name),"KeyValueStoreARN":self.arn})
    }
    fn check(&self, response: Value) -> Result<(), Error> {
        if response != self.input() {
            return Err(Error::internal(
                "Key value store owner returned a mismatched function receipt",
            ));
        }
        Ok(())
    }
    fn local(&self, store: &Store, action: &str) -> Result<(), Error> {
        self.check(keyvaluestore::call_local(
            store,
            &self.ctx,
            action,
            &self.input(),
        )?)
    }
    async fn call(
        &self,
        store: &Store,
        discovery: Option<&Discovery>,
        action: &str,
    ) -> Result<(), Error> {
        self.check(keyvaluestore::call(store, &self.ctx, discovery, action, &self.input()).await?)
    }
}
pub(super) struct Admission<'a> {
    store: &'a Store,
    reference: Reference,
}
impl Drop for Admission<'_> {
    fn drop(&mut self) {
        if let Ok(db) = self.store.lock() {
            let _=db.execute("UPDATE cloudfront_function_stores SET state='release' WHERE token=?1 AND state='preparing'",[&self.reference.token]);
        }
    }
}
impl Admission<'_> {
    pub fn token(&self) -> &str {
        &self.reference.token
    }
    pub fn acquire_local(&self) -> Result<(), Error> {
        self.reference.local(self.store, "AcquireFunction")
    }
    pub async fn acquire(&self, discovery: Option<&Discovery>) -> Result<(), Error> {
        self.reference
            .call(self.store, discovery, "AcquireFunction")
            .await
    }
}
pub(super) fn prepare<'a>(
    store: &'a Store,
    ctx: &Context,
    write: &Write,
) -> Result<Option<Admission<'a>>, Error> {
    let Some(arn) = selected(&write.document) else {
        return Ok(None);
    };
    let reference = Reference {
        token: etag(),
        ctx: ctx.clone(),
        name: write.name.clone(),
        identity: write.identity.clone(),
        arn: arn.into(),
    };
    store.lock()?.execute("INSERT INTO cloudfront_function_stores VALUES(?1,?2,?3,?4,?5,?6,?7,?8,'preparing',unixepoch()+30)",params![reference.token,ctx.partition(),ctx.account,ctx.region,write.name,write.stage,reference.identity,reference.arn])?;
    Ok(Some(Admission { store, reference }))
}
pub(super) fn release(
    db: &Connection,
    ctx: &Context,
    name: &str,
    stage: Option<&str>,
) -> Result<(), Error> {
    db.execute("UPDATE cloudfront_function_stores SET state='release' WHERE partition=?1 AND account=?2 AND name=?3 AND (?4 IS NULL OR stage=?4) AND state='bound'",params![ctx.partition(),ctx.account,name,stage])?;
    Ok(())
}
pub(super) fn bind(
    db: &Connection,
    ctx: &Context,
    write: &Write,
    token: Option<&str>,
) -> Result<(), Error> {
    release(db, ctx, &write.name, Some(write.stage))?;
    if let Some(token) = token {
        let count=db.execute("UPDATE cloudfront_function_stores SET state='bound' WHERE token=?1 AND partition=?2 AND account=?3 AND name=?4 AND stage=?5 AND identity=?6 AND state='preparing' AND expires>unixepoch()",params![token,ctx.partition(),ctx.account,write.name,write.stage,write.identity])?;
        if count != 1 {
            return Err(error(
                "OperationAborted",
                "Function store admission expired; retry the request",
                StatusCode::CONFLICT,
            ));
        }
    }
    Ok(())
}
fn pending(store: &Store) -> Result<Vec<Reference>, Error> {
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    tx.execute("UPDATE cloudfront_function_stores SET state='release' WHERE state='preparing' AND expires<=unixepoch()",[])?;
    let rows=tx.prepare("SELECT token,account,region,name,identity,arn FROM cloudfront_function_stores WHERE state='release'")?.query_map([],|r|Ok(Reference{token:r.get(0)?,ctx:Context{account:r.get(1)?,region:r.get(2)?,endpoint:String::new(),identity:None,access_key:String::new()},name:r.get(3)?,identity:r.get(4)?,arn:r.get(5)?}))?.collect::<Result<Vec<_>,_>>()?;
    tx.commit()?;
    Ok(rows)
}
fn forget(store: &Store, token: &str) -> Result<(), Error> {
    store.lock()?.execute(
        "DELETE FROM cloudfront_function_stores WHERE token=?1 AND state='release'",
        [token],
    )?;
    Ok(())
}
pub(super) fn reconcile_local(store: &Store) -> Result<(), Error> {
    let mut failed = None;
    for r in pending(store)? {
        match r.local(store, "ReleaseFunction") {
            Ok(()) => forget(store, &r.token)?,
            Err(e) => failed = Some(e),
        }
    }
    if let Some(e) = failed {
        return Err(e);
    };
    Ok(())
}
/// Retry releases after failed writes, function deletion, catalog outages and interrupted admission.
pub async fn reconcile(store: &Store, discovery: Option<&Discovery>) -> Result<(), Error> {
    let mut failed = None;
    for r in pending(store)? {
        match r.call(store, discovery, "ReleaseFunction").await {
            Ok(()) => forget(store, &r.token)?,
            Err(e) => failed = Some(e),
        }
    }
    if let Some(e) = failed {
        return Err(e);
    };
    Ok(())
}

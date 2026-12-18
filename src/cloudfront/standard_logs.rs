//! Configured S3 standard logs, with source-owned durable delivery.
use super::*;
use base64::{Engine, engine::general_purpose::STANDARD};
use std::io::Write as _;

const TARGET: &str = "AwsEmulatedS3.CloudFrontLogs";
pub(super) fn context(partition: &str, account: String) -> Context {
    Context {
        account,
        region: match partition {
            "aws-cn" => "cn-north-1",
            "aws-us-gov" => "us-gov-west-1",
            _ => "us-east-1",
        }
        .into(),
        endpoint: String::new(),
        identity: None,
        access_key: String::new(),
    }
}
fn bucket(logging: &Value) -> Result<(&str, Option<&str>), Error> {
    let host = required(logging, "Bucket")?;
    let (bucket, suffix) = host
        .split_once(".s3.")
        .or_else(|| host.split_once(".s3-"))
        .ok_or_else(|| invalid("Logging.Bucket must name an S3 REST bucket endpoint"))?;
    if bucket.len() < 3
        || bucket.len() > 63
        || bucket.starts_with(['.', '-'])
        || bucket.ends_with(['.', '-'])
        || bucket.contains("..")
        || !bucket
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'.')
    {
        return Err(invalid("Invalid logging bucket name"));
    }
    let region = if matches!(suffix, "amazonaws.com" | "amazonaws.com.cn") {
        None
    } else {
        Some(
            suffix
                .strip_suffix(".amazonaws.com.cn")
                .or_else(|| suffix.strip_suffix(".amazonaws.com"))
                .filter(|v| {
                    !v.is_empty()
                        && v.bytes()
                            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
                })
                .ok_or_else(|| invalid("Invalid logging bucket endpoint"))?,
        )
    };
    Ok((bucket, region))
}
pub(super) fn normalize(logging: &mut Value) -> Result<(), Error> {
    if !logging.is_object() {
        return Err(invalid("Logging must be a configuration object"));
    }
    control::defaults(
        logging,
        json!({"Enabled":false,"IncludeCookies":false,"Bucket":"","Prefix":""}),
    );
    logging["Enabled"] = json!(boolean(&logging["Enabled"])?);
    logging["IncludeCookies"] = json!(boolean(&logging["IncludeCookies"])?);
    if !logging["Bucket"].is_string() || !logging["Prefix"].is_string() {
        return Err(invalid("Logging Bucket and Prefix must be strings"));
    }
    if boolean(&logging["Enabled"])? {
        bucket(logging)?;
        // Leave enough room for the distribution, timestamp, UUID and separators.
        if text(logging, "Prefix").len() > 900 || text(logging, "Prefix").contains('\0') {
            return Err(invalid("Logging prefix is too long or contains NUL"));
        }
    }
    Ok(())
}
fn owner(db: &Connection, ctx: &Context, bucket: &str) -> Result<String, Error> {
    if let Some(owner) = db.query_row("SELECT owner FROM cloudfront_log_buckets WHERE partition=?1 AND account=?2 AND bucket=?3",params![ctx.partition(),ctx.account,bucket],|r|r.get(0)).optional()? { return Ok(owner); }
    let local = cfg!(feature = "s3")
        || db.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='s3_buckets')",
            [],
            |r| r.get::<_, bool>(0),
        )?;
    Ok(if local { "local" } else { "remote" }.into())
}
fn target(
    db: &Connection,
    ctx: &Context,
    id: &str,
    logging: &Value,
) -> Result<Option<Value>, Error> {
    if !boolean(&logging["Enabled"]).unwrap_or(false) {
        return Ok(None);
    }
    let (bucket, region) = bucket(logging)?;
    let mut value = json!({"Bucket":bucket,"DistributionArn":format!("arn:{}:cloudfront::{}:distribution/{id}",ctx.partition(),ctx.account),"Owner":owner(db,ctx,bucket)?});
    if let Some(region) = region {
        value["Region"] = json!(region);
    }
    Ok(Some(value))
}
fn local(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    #[cfg(feature = "s3")]
    {
        crate::s3::cloudfront_logs::execute(db, ctx, input, None)
    }
    #[cfg(not(feature = "s3"))]
    {
        let _ = (db, ctx, input);
        Err(Error::new(
            "ServiceDisabled",
            "Restore the local S3 module for this log destination",
        ))
    }
}
fn validate_result(input: &mut Value, result: Value) -> Result<(), Error> {
    required(&result, "Region")?;
    required(&result, "BucketIdentity")?;
    input["Region"] = result["Region"].clone();
    input["BucketIdentity"] = result["BucketIdentity"].clone();
    Ok(())
}
pub(super) fn prepare_local(
    store: &Store,
    ctx: &Context,
    write: &control::Write,
) -> Result<Option<Value>, Error> {
    let db = store.lock()?;
    let Some(mut input) = target(&db, ctx, &write.id, &write.config["Logging"])? else {
        return Ok(None);
    };
    if input["Owner"] != "local" {
        return Err(Error::new(
            "ServiceDisabled",
            "This logging bucket requires the discovery-aware CloudFront handler",
        ));
    }
    input["Operation"] = json!("Validate");
    let result = local(&db, ctx, &input)?;
    validate_result(&mut input, result)?;
    Ok(Some(input))
}
pub(super) async fn prepare(
    store: &Store,
    services: Option<&crate::discovery::Discovery>,
    ctx: &Context,
    write: &control::Write,
) -> Result<Option<Value>, Error> {
    let Some(mut input) = target(&*store.lock()?, ctx, &write.id, &write.config["Logging"])? else {
        return Ok(None);
    };
    input["Operation"] = json!("Validate");
    let result = if input["Owner"] == "local" {
        local(&*store.lock()?, ctx, &input)?
    } else {
        services
            .ok_or_else(|| {
                Error::new(
                    "ServiceDisabled",
                    "Logging requires independent S3 discovery",
                )
            })?
            .json(ctx, "s3", TARGET, &input)
            .await?
    };
    validate_result(&mut input, result)?;
    Ok(Some(input))
}
fn enqueue(
    db: &Connection,
    ctx: &Context,
    input: &Value,
    fields: Option<&Value>,
    ready: bool,
) -> Result<i64, Error> {
    db.execute("INSERT INTO cloudfront_log_deliveries(partition,account,input,fields,ready) VALUES(?1,?2,?3,?4,?5)",params![ctx.partition(),ctx.account,input.to_string(),fields.map(Value::to_string),ready])?;
    Ok(db.last_insert_rowid())
}
pub(super) fn bind(
    db: &Connection,
    ctx: &Context,
    id: &str,
    input: Option<&Value>,
) -> Result<(), Error> {
    let Some(input) = input else {
        db.execute("DELETE FROM cloudfront_log_targets WHERE partition=?1 AND account=?2 AND distribution=?3",params![ctx.partition(),ctx.account,id])?;
        return Ok(());
    };
    if owner(db, ctx, required(input, "Bucket")?)? != text(input, "Owner") {
        return Err(invalid(
            "The logging bucket owner changed; retry the update",
        ));
    }
    db.execute("INSERT OR IGNORE INTO cloudfront_log_buckets(partition,account,bucket,owner) VALUES(?1,?2,?3,?4)",params![ctx.partition(),ctx.account,text(input,"Bucket"),text(input,"Owner")])?;
    let mut grant = input.clone();
    grant["Operation"] = json!("Grant");
    if input["Owner"] == "local" {
        local(db, ctx, &grant)?;
    } else {
        enqueue(db, ctx, &grant, None, true)?;
    }
    db.execute("INSERT INTO cloudfront_log_targets(partition,account,distribution,target) VALUES(?1,?2,?3,?4) ON CONFLICT(partition,account,distribution) DO UPDATE SET target=excluded.target",params![ctx.partition(),ctx.account,id,input.to_string()])?;
    Ok(())
}
pub(crate) fn migrate(db: &Connection) -> Result<(), Error> {
    let tx = db.unchecked_transaction()?;
    let db = &*tx;
    db.execute_batch("CREATE TABLE IF NOT EXISTS cloudfront_log_buckets(partition TEXT NOT NULL,account TEXT NOT NULL,bucket TEXT NOT NULL,owner TEXT NOT NULL,legacy TEXT,PRIMARY KEY(partition,account,bucket));
        CREATE TABLE IF NOT EXISTS cloudfront_log_targets(partition TEXT NOT NULL,account TEXT NOT NULL,distribution TEXT NOT NULL,target TEXT NOT NULL,PRIMARY KEY(partition,account,distribution));
        CREATE TABLE IF NOT EXISTS cloudfront_log_deliveries(id INTEGER PRIMARY KEY AUTOINCREMENT,partition TEXT NOT NULL,account TEXT NOT NULL,input TEXT NOT NULL,fields TEXT,ready INTEGER NOT NULL,attempts INTEGER NOT NULL DEFAULT 0,due INTEGER NOT NULL DEFAULT 0);
        CREATE INDEX IF NOT EXISTS cloudfront_log_ready ON cloudfront_log_deliveries(ready,due,id);")?;
    // A killed process cannot know whether its final response bytes reached the socket.
    db.execute("UPDATE cloudfront_log_deliveries SET ready=1,fields=json_set(fields,'$[3]','-','$[18]','-','$[13]','Error','$[28]','ProcessInterrupted') WHERE ready=0",[])?;
    let rows = db.prepare("SELECT partition,account,id,document FROM cloudfront_distributions d WHERE NOT EXISTS(SELECT 1 FROM cloudfront_log_targets t WHERE t.partition=d.partition AND t.account=d.account AND t.distribution=d.id)")?.query_map([],|r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,String>(2)?,r.get::<_,String>(3)?)))?.collect::<Result<Vec<_>,_>>()?;
    for (partition, account, id, doc) in rows {
        let ctx = context(&partition, account);
        let doc: Value = serde_json::from_str(&doc)?;
        // Previously stored configs were not validated. Keep invalid ones readable.
        if let Ok(Some(input)) = target(db, &ctx, &id, &doc["DistributionConfig"]["Logging"]) {
            db.execute("INSERT OR IGNORE INTO cloudfront_log_buckets(partition,account,bucket,owner) VALUES(?1,?2,?3,?4)",params![ctx.partition(),ctx.account,text(&input,"Bucket"),text(&input,"Owner")])?;
            db.execute("INSERT INTO cloudfront_log_targets(partition,account,distribution,target) VALUES(?1,?2,?3,?4)",params![ctx.partition(),ctx.account,id,input.to_string()])?;
            let mut grant = input;
            grant["Operation"] = json!("Grant");
            enqueue(db, &ctx, &grant, None, true)?;
        }
    }
    tx.commit()?;
    Ok(())
}
pub(super) fn snapshot(
    db: &Connection,
    doc: &mut Value,
    partition: &str,
    account: &str,
) -> Result<(), Error> {
    #[cfg(feature = "logs")]
    super::v2_logs::snapshot(db, doc, partition, account)?;
    let input: Option<String> = db.query_row("SELECT target FROM cloudfront_log_targets WHERE partition=?1 AND account=?2 AND distribution=?3",params![partition,account,text(doc,"Id")],|r|r.get(0)).optional()?;
    if let Some(input) = input {
        doc["_LoggingTarget"] = serde_json::from_str(&input)?;
    }
    Ok(())
}
use crate::CLOUDFRONT_LOG_FIELDS as FIELDS;
pub(super) fn encoded(value: &str) -> String {
    if value.is_empty() {
        return "-".into();
    }
    let mut end = value.len().min(4096);
    while !value.is_char_boundary(end) {
        end -= 1;
    }
    const ESCAPE: &percent_encoding::AsciiSet =
        &percent_encoding::CONTROLS.add(b' ').add(b'%').add(b'\x7f');
    percent_encoding::utf8_percent_encode(&value[..end], ESCAPE).to_string()
}
fn header(headers: &HeaderMap, name: &str) -> String {
    encoded(
        headers
            .get(name)
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default(),
    )
}
pub(super) struct Record {
    ctx: Context,
    input: Value,
    standard: bool,
    v2: Vec<Value>,
    realtime: Option<Value>,
    fields: Vec<String>,
    started: std::time::Instant,
    empty: bool,
}
impl Record {
    pub(super) fn new(
        selected: &(Value, String, String),
        method: &Method,
        uri: &Uri,
        headers: &HeaderMap,
        peer: Option<std::net::SocketAddr>,
        https: bool,
        version: axum::http::Version,
    ) -> Option<Self> {
        let (doc, partition, account) = selected;
        let logging = &doc["DistributionConfig"]["Logging"];
        let standard=boolean(&logging["Enabled"]).unwrap_or(false) && doc["_LoggingTarget"].is_object();
        let at = chrono::Utc::now();
        let realtime=super::realtime_logs::capture(doc,uri,headers,peer);
        if !standard && realtime.is_none() && doc.get("_V2Logs").is_none() {return None;}
        let mut input = doc["_LoggingTarget"].clone();
        input["Operation"] = json!("Put");
        let prefix = text(logging, "Prefix").trim_matches('/');
        input["Key"] = json!(format!(
            "{}{}.{}.{}.gz",
            if prefix.is_empty() {
                String::new()
            } else {
                format!("{prefix}/")
            },
            text(doc, "Id"),
            at.format("%Y-%m-%d-%H"),
            etag()
        ));
        let mut fields = vec!["-".to_owned(); 33];
        fields[0] = at.format("%Y-%m-%d").to_string();
        fields[1] = at.format("%H:%M:%S").to_string();
        fields[2] = "LOCAL".into();
        fields[4] = peer
            .map(|p| p.ip().to_string())
            .unwrap_or_else(|| "-".into());
        fields[5] = method.to_string();
        fields[6] = encoded(text(doc, "DomainName"));
        let path = uri
            .path()
            .strip_prefix("/_cloudfront/")
            .map(|p| p.find('/').map(|i| &p[i..]).unwrap_or("/"))
            .unwrap_or(uri.path());
        fields[7] = encoded(path);
        #[cfg(feature = "logs")]
        let v2 = super::v2_logs::capture(doc, path, at.timestamp_millis());
        #[cfg(not(feature = "logs"))]
        let v2 = Vec::new();
        fields[9] = header(headers, "referer");
        fields[10] = header(headers, "user-agent");
        fields[11] = encoded(uri.query().unwrap_or_default());
        if boolean(&logging["IncludeCookies"]).unwrap_or(false) {
            fields[12] = encoded(
                &headers
                    .get_all("cookie")
                    .iter()
                    .filter_map(|v| v.to_str().ok())
                    .collect::<Vec<_>>()
                    .join("; "),
            );
        }
        fields[15] = header(headers, "host");
        fields[16] = if https { "https" } else { "http" }.into();
        fields[19] = header(headers, "x-forwarded-for");
        fields[23] = match version {
            axum::http::Version::HTTP_10 => "HTTP/1.0",
            axum::http::Version::HTTP_11 => "HTTP/1.1",
            axum::http::Version::HTTP_2 => "HTTP/2.0",
            _ => "-",
        }
        .into();
        fields[26] = peer
            .map(|p| p.port().to_string())
            .unwrap_or_else(|| "-".into());
        Some(Self {
            ctx: context(partition, account.clone()),
            input,
            standard,
            v2,
            realtime,
            fields,
            started: std::time::Instant::now(),
            empty: method == Method::HEAD,
        })
    }
    fn capture(
        mut self,
        store: &Store,
        response: &Response,
        ready: bool,
    ) -> Result<(Vec<i64>, Vec<i64>, Vec<String>, std::time::Instant), Error> {
        self.fields[8] = response.status().as_u16().to_string();
        self.fields[13] = if response.status().as_u16() >= 400 {
            "Error"
        } else if response.headers().get("x-cache").is_some_and(|h|h=="Hit from cloudfront") {
            "Hit"
        } else {
            "Miss"
        }
        .into();
        self.fields[22] = self.fields[13].clone();
        self.fields[28] = self.fields[13].clone();
        self.fields[14] = header(response.headers(), "x-amz-cf-id");
        self.fields[27] = format!("{:.6}", self.started.elapsed().as_secs_f64());
        self.fields[29] = header(response.headers(), "content-type");
        self.fields[30] = header(response.headers(), "content-length");
        if let Some(range) = response
            .headers()
            .get("content-range")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("bytes "))
            .and_then(|v| v.split_once('/'))
            .and_then(|(v, _)| v.split_once('-'))
        {
            self.fields[31] = encoded(range.0);
            self.fields[32] = encoded(range.1);
        }
        let mut db=store.lock()?;let mut tx=db.transaction()?;
        let mut ids = Vec::new();
        if self.standard || !self.v2.is_empty() {
            let fields = json!(self.fields);
            for target in self.standard.then_some(&self.input).into_iter().chain(&self.v2) {
                ids.push(enqueue(&tx, &self.ctx, target, Some(&fields), ready)?);
            }
        }
        let realtime=if self.realtime.is_some() {
            let savepoint=tx.savepoint()?;
            match super::realtime_logs::enqueue(&savepoint,&self.ctx,self.realtime.as_ref(),&self.fields,ready) {
                Ok(ids)=>{savepoint.commit()?;ids},
                Err(error)=>{tracing::warn!(%error,"Realtime capture failed; standard logging continues");vec![]},
            }
        } else {vec![]};
        tx.commit()?;
        Ok((ids, realtime, self.fields, self.started))
    }

    pub(super) fn finish(self, store: &std::sync::Arc<Store>, response: Response) -> Response {
        use hyper::body::Body as _;
        let empty = self.empty
            || response.status() == StatusCode::SWITCHING_PROTOCOLS
            || response.status() == StatusCode::NO_CONTENT
            || response.status() == StatusCode::NOT_MODIFIED
            || response.body().is_end_stream();
        match self.capture(store, &response, false) {
            Ok((ids, realtime, fields, started)) => {
                let (parts, body) = response.into_parts();
                let mut body = LoggedBody {
                    body,
                    store: store.clone(),
                    ids,
                    realtime,
                    completed: false,
                    fields,
                    started,
                    bytes: 0,
                };
                if empty {
                    body.complete(None);
                }
                Response::from_parts(parts, axum::body::Body::new(body))
            }
            Err(error) => {
                tracing::warn!(%error,"CloudFront standard log capture failed");
                response
            }
        }
    }
    pub(super) fn finish_borrowed(self, store: &Store, response: Response) -> Response {
        // The byte-oriented embedding API borrows Store and cannot own a completion guard.
        if let Err(error) = self.capture(store, &response, true) {
            tracing::warn!(%error,"CloudFront standard log capture failed");
        }
        response
    }
}
struct LoggedBody {
    body: axum::body::Body,
    store: std::sync::Arc<Store>,
    ids: Vec<i64>,
    realtime: Vec<i64>,
    completed: bool,
    fields: Vec<String>,
    started: std::time::Instant,
    bytes: u64,
}
impl LoggedBody {
    fn complete(&mut self, error: Option<&str>) {
        if self.completed {return;}self.completed=true;
        self.fields[3] = self.bytes.to_string();
        self.fields[18] = format!("{:.6}", self.started.elapsed().as_secs_f64());
        if let Some(error) = error {
            self.fields[13] = "Error".into();
            self.fields[28] = error.into();
        }
        let result = store_complete(&self.store, &self.ids, &self.realtime, &self.fields);
        if let Err(error) = result {
            tracing::warn!(%error,"CloudFront standard log completion failed; provisional record retained");
        }
    }
}
fn store_complete(store: &Store, ids: &[i64], realtime: &[i64], fields: &[String]) -> Result<(), Error> {
    let mut db=store.lock()?;let tx=db.transaction()?;
    if !ids.is_empty() {
        let row = json!(fields).to_string();
        for id in ids {
            tx.execute("UPDATE cloudfront_log_deliveries SET fields=?2,ready=1 WHERE id=?1 AND ready=0",params![id,row])?;
        }
    }
    tx.commit()?;
    // A failed realtime completion cannot roll back the standard-log record.
    super::realtime_logs::complete(&db,realtime,fields)?;
    Ok(())
}

impl hyper::body::Body for LoggedBody {
    type Data = Bytes;
    type Error = axum::Error;
    fn poll_frame(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<hyper::body::Frame<Bytes>, Self::Error>>> {
        use std::task::Poll;
        let result = std::pin::Pin::new(&mut self.body).poll_frame(cx);
        match &result {
            Poll::Ready(Some(Ok(frame))) => {
                if let Some(bytes) = frame.data_ref() {
                    self.bytes += bytes.len() as u64;
                }
                if self.body.is_end_stream() || self.body.size_hint().exact() == Some(0) {
                    self.complete(None);
                }
            }
            Poll::Ready(Some(Err(_))) => self.complete(Some("OriginReadError")),
            Poll::Ready(None) => self.complete(None),
            _ => {}
        }
        result
    }
    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }
    fn size_hint(&self) -> hyper::body::SizeHint {
        self.body.size_hint()
    }
}
impl Drop for LoggedBody {
    fn drop(&mut self) {
        self.complete(Some("ClientCommError"));
    }
}
fn data(fields: &str) -> Result<String, Error> {
    let fields: Vec<String> = serde_json::from_str(fields)?;
    if fields.len() != 33 {
        return Err(Error::internal("Invalid stored standard log fields"));
    }
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    write!(
        encoder,
        "#Version: 1.0\n#Fields: {FIELDS}\n{}\n",
        fields.join("\t")
    )
    .map_err(|e| Error::internal(e.to_string()))?;
    Ok(STANDARD.encode(
        encoder
            .finish()
            .map_err(|e| Error::internal(e.to_string()))?,
    ))
}
pub(super) struct Pending {
    pub id: i64,
    pub target: Value,
    pub fields: Option<String>,
}

struct Batch {
    partition: String,
    account: String,
    attempts: u32,
    records: Vec<Pending>,
}

// Group only records already due in this bounded drain. A changed schema,
// destination or UTC hour must start a new Parquet file.
fn batches(store: &Store) -> Result<Vec<Batch>, Error> {
    let rows=store.lock()?.prepare("SELECT id,partition,account,input,fields,attempts FROM cloudfront_log_deliveries WHERE ready=1 AND due<=?1 ORDER BY id LIMIT 100")?.query_map([chrono::Utc::now().timestamp()],|r|Ok((r.get::<_,i64>(0)?,r.get::<_,String>(1)?,r.get::<_,String>(2)?,r.get::<_,String>(3)?,r.get::<_,Option<String>>(4)?,r.get::<_,u32>(5)?)))?.collect::<Result<Vec<_>,_>>()?;
    let mut groups = Vec::new();
    let mut parquet = std::collections::HashMap::new();
    for (id, partition, account, raw, fields, attempts) in rows {
        let target: Value = serde_json::from_str(&raw)?;
        let index = if target["Operation"] == "V2" && target["Format"] == "parquet" {
            let mut key = target.clone();
            let hour = target["Timestamp"].as_i64().unwrap_or_default() / 3_600_000;
            let config = key.as_object_mut().expect("delivery");
            config.remove("Pattern");
            config.remove("Key");
            config.insert("Timestamp".into(), json!(hour));
            *parquet
                .entry((partition.clone(), account.clone(), key))
                .or_insert(groups.len())
        } else {
            groups.len()
        };
        if index == groups.len() {
            groups.push(Batch {
                partition,
                account,
                attempts,
                records: Vec::new(),
            });
        }
        groups[index].records.push(Pending { id, target, fields });
    }
    Ok(groups)
}

/// Deliver configured S3 logs. Run periodically for embedded CloudFront services.
pub async fn deliver(
    store: &Store,
    services: Option<&crate::discovery::Discovery>,
) -> Result<(), Error> {
    if let Err(error)=super::realtime_logs::deliver(store) {
        tracing::warn!(%error,"CloudFront realtime log drain failed; standard logging continues");
    }
    let mut failed = std::collections::BTreeSet::new();
    for Batch { partition, account, attempts, records: batch } in batches(store)? {
        let id = batch[0].id;
        let target = &batch[0].target;
        let destination = (
            partition.clone(),
            account.clone(),
            text(target, "Owner").to_owned(),
            text(target, "Bucket").to_owned(),
            target["BucketIdentity"].as_str().map(str::to_owned),
            text(target, "Operation").to_owned(),
        );
        if failed.contains(&destination) {
            continue;
        }
        let ctx = context(&partition, account);
        let result=async {
            if destination.5 == "V2" {
                #[cfg(feature = "logs")]
                return super::v2_logs::deliver(store, &ctx, &batch);
                #[cfg(not(feature = "logs"))]
                return Err(Error::new("ServiceDisabled","V2 log delivery requires Logs"));
            }
            let Some(mut raw) = store.lock()?.query_row("SELECT input FROM cloudfront_log_deliveries WHERE id=?1",[id],|r|r.get::<_,String>(0)).optional()? else {return Ok(())};
            let mut input:Value=serde_json::from_str(&raw)?;
            if input["Data"].is_null() && let Some(fields)=&batch[0].fields {
                input["Data"]=json!(data(fields)?);
                let encoded=input.to_string();
                if store.lock()?.execute("UPDATE cloudfront_log_deliveries SET input=?2,fields=NULL WHERE id=?1 AND input=?3",params![id,encoded,raw])?==0 {return Ok(());}
                raw=encoded;
            }
            // Legacy saved configurations acquire an identity before their first write.
            if input["BucketIdentity"].is_null() {
                let saved: Option<String> = store.lock()?.query_row("SELECT legacy FROM cloudfront_log_buckets WHERE partition=?1 AND account=?2 AND bucket=?3",params![partition,ctx.account,text(&input,"Bucket")],|r|r.get(0))?;
                let mut validate=input.clone();validate["Operation"]=json!("Validate");
                let result=if let Some(saved) = &saved { serde_json::from_str(saved)? }
                    else if input["Owner"]=="local" {local(&*store.lock()?,&ctx,&validate)?}
                    else {services.ok_or_else(||Error::new("ServiceDisabled","S3 discovery is unavailable"))?.json(&ctx,"s3",TARGET,&validate).await?};
                validate_result(&mut input,result)?;
                let mut db=store.lock()?;let tx=db.transaction()?;
                let current: Option<String> = tx.query_row("SELECT input FROM cloudfront_log_deliveries WHERE id=?1", [id], |r| r.get(0)).optional()?;
                if current.as_deref() != Some(raw.as_str()) { return Ok(()); }
                let current: Option<String> = tx.query_row("SELECT legacy FROM cloudfront_log_buckets WHERE partition=?1 AND account=?2 AND bucket=?3",params![partition,ctx.account,text(&input,"Bucket")],|r|r.get(0))?;
                if current != saved { return Ok(()); }
                tx.execute("UPDATE cloudfront_log_buckets SET legacy=?4 WHERE partition=?1 AND account=?2 AND bucket=?3 AND legacy IS NULL",params![partition,ctx.account,text(&input,"Bucket"),json!({"Region":input["Region"],"BucketIdentity":input["BucketIdentity"]}).to_string()])?;
                // Pin this admitted legacy bucket for later requests as well.
                tx.execute("UPDATE cloudfront_log_targets SET target=json_set(target,'$.BucketIdentity',?3,'$.Region',?4) WHERE partition=?1 AND account=?2 AND json_extract(target,'$.DistributionArn')=?5 AND json_extract(target,'$.Bucket')=?6 AND json_extract(target,'$.BucketIdentity') IS NULL",params![partition,ctx.account,text(&input,"BucketIdentity"),text(&input,"Region"),text(&input,"DistributionArn"),text(&input,"Bucket")])?;
                let mut grant=input.clone();grant["Operation"]=json!("Grant");grant.as_object_mut().unwrap().remove("Data");
                if input["Operation"] == "Put" {
                    if input["Owner"]=="local"{local(&tx,&ctx,&grant)?;} else {enqueue(&tx,&ctx,&grant,None,true)?;}
                }
                tx.execute("UPDATE cloudfront_log_deliveries SET input=json_set(input,'$.BucketIdentity',?3,'$.Region',?4) WHERE partition=?1 AND account=?2 AND json_extract(input,'$.DistributionArn')=?5 AND json_extract(input,'$.Bucket')=?6 AND json_extract(input,'$.BucketIdentity') IS NULL",params![partition,ctx.account,text(&input,"BucketIdentity"),text(&input,"Region"),text(&input,"DistributionArn"),text(&input,"Bucket")])?;
                tx.commit()?;
            }
            #[cfg(feature="s3")]
            let prepared=if input["Owner"]=="local"{crate::s3::cloudfront_logs::prepare(store,services,&ctx,&input).await?}else{None};
            if input["Owner"]!="local" {
                services.ok_or_else(||Error::new("ServiceDisabled","S3 discovery is unavailable"))?.json(&ctx,"s3",TARGET,&input).await?;
            }
            let mut db=store.lock()?;let tx=db.transaction()?;
            if !tx.query_row("SELECT EXISTS(SELECT 1 FROM cloudfront_log_deliveries WHERE id=?1)",[id],|r|r.get::<_,bool>(0))?{return Ok::<_,Error>(());}
            if input["Owner"]=="local"{
                #[cfg(feature="s3")]
                crate::s3::cloudfront_logs::execute(&tx,&ctx,&input,prepared.as_ref())?;
                #[cfg(not(feature="s3"))]
                local(&tx,&ctx,&input)?;
            }
            tx.execute("DELETE FROM cloudfront_log_deliveries WHERE id=?1",[id])?;tx.commit()?;Ok(())
        }.await;
        if let Err(error) = result {
            let due = chrono::Utc::now().timestamp() + (1i64 << (attempts + 1).min(6));
            let mut db = store.lock()?;
            let tx = db.transaction()?;
            // Back off the whole failing destination so its backlog cannot hide
            // healthy buckets behind the bounded candidate page. New grants and
            // replacement bucket identities have independent retry schedules.
            tx.execute("UPDATE cloudfront_log_deliveries SET due=?1 WHERE ready=1 AND partition=?2 AND account=?3 AND json_extract(input,'$.Owner')=?4 AND json_extract(input,'$.Bucket')=?5 AND json_extract(input,'$.BucketIdentity') IS ?6 AND json_extract(input,'$.Operation')=?7",params![due,destination.0,destination.1,destination.2,destination.3,destination.4,destination.5])?;
            tx.execute(
                "UPDATE cloudfront_log_deliveries SET attempts=attempts+1 WHERE id=?1",
                [id],
            )?;
            tx.commit()?;
            failed.insert(destination);
            tracing::warn!(%error,id,"CloudFront standard log delivery will retry");
        }
    }
    Ok(())
}

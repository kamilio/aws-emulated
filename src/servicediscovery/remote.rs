use super::*;

pub(super) const PENDING: &str = "A DNS operation is still pending for this namespace";

pub(crate) fn migrate(db: &Connection) -> Result<(), Error> {
    let linked: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM pragma_foreign_key_list('discovery_namespaces') WHERE \"table\"='route53_zones')",[],|r|r.get(0))?;
    if linked {
        db.pragma_update(None, "foreign_keys", false)?;
        let result = db.execute_batch("BEGIN IMMEDIATE;
            CREATE TABLE discovery_namespaces_new(id TEXT PRIMARY KEY,account TEXT NOT NULL,region TEXT NOT NULL,name TEXT NOT NULL,document TEXT NOT NULL,tags TEXT NOT NULL,zone TEXT UNIQUE,UNIQUE(account,region,name));
            INSERT INTO discovery_namespaces_new SELECT * FROM discovery_namespaces;
            DROP TABLE discovery_namespaces;
            ALTER TABLE discovery_namespaces_new RENAME TO discovery_namespaces;
            COMMIT;");
        if result.is_err() {
            let _ = db.execute_batch("ROLLBACK");
        }
        db.pragma_update(None, "foreign_keys", true)?;
        result?;
    }
    db.execute_batch("CREATE TABLE IF NOT EXISTS discovery_remote_namespaces(namespace TEXT PRIMARY KEY REFERENCES discovery_namespaces(id) ON DELETE CASCADE,vpc TEXT,revision INTEGER NOT NULL);
        CREATE TABLE IF NOT EXISTS discovery_dns_jobs(namespace TEXT PRIMARY KEY,account TEXT NOT NULL,region TEXT NOT NULL,action TEXT NOT NULL,request TEXT NOT NULL,undo TEXT NOT NULL,operation TEXT,retry_at REAL NOT NULL DEFAULT 0,attempts INTEGER NOT NULL DEFAULT 0);
        CREATE TABLE IF NOT EXISTS discovery_remote_cleanup(namespace TEXT NOT NULL,service TEXT NOT NULL,instance TEXT NOT NULL,task TEXT NOT NULL,PRIMARY KEY(service,instance,task));")?;
    Ok(())
}

pub(crate) fn is_remote(db: &Connection, namespace: &str) -> Result<bool, Error> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM discovery_remote_namespaces WHERE namespace=?1)",
        [namespace],
        |r| r.get(0),
    )?)
}

pub(super) fn before(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Option<Value>, Error> {
    if matches!(
        action,
        "CreatePrivateDnsNamespace" | "CreatePublicDnsNamespace"
    ) {
        if !cfg!(any(feature = "route53", feature = "discovery")) {
            return Err(Error::new(
                "ServiceDisabled",
                "Enable Route 53 or service discovery transport for DNS namespaces",
            ));
        }
        return Ok((!cfg!(feature = "route53")).then(|| json!({})));
    }
    let (ns, svc) = match action {
        "DeleteNamespace" | "UpdatePrivateDnsNamespace" | "UpdatePublicDnsNamespace" => {
            (namespace(db, ctx, required(input, "Id")?)?, None)
        }
        "CreateService" => (
            namespace(
                db,
                ctx,
                input["NamespaceId"]
                    .as_str()
                    .or_else(|| input["DnsConfig"]["NamespaceId"].as_str())
                    .ok_or_else(|| invalid("NamespaceId is required"))?,
            )?,
            None,
        ),
        "DeleteService"
        | "UpdateService"
        | "RegisterInstance"
        | "DeregisterInstance"
        | "UpdateInstanceCustomHealthStatus"
        | "UpdateServiceAttributes"
        | "DeleteServiceAttributes" => {
            let svc = service(
                db,
                ctx,
                input["ServiceId"]
                    .as_str()
                    .or_else(|| input["Id"].as_str())
                    .ok_or_else(|| invalid("ServiceId is required"))?,
            )?;
            (
                namespace(db, ctx, required(&svc, "NamespaceId")?)?,
                Some(svc),
            )
        }
        "TagResource" | "UntagResource" => {
            let resource = required(input, "ResourceARN")?;
            if resource.starts_with(&arn(ctx, "namespace", "")) {
                (namespace(db, ctx, resource)?, None)
            } else {
                let svc = service(db, ctx, resource)?;
                (
                    namespace(db, ctx, required(&svc, "NamespaceId")?)?,
                    Some(svc),
                )
            }
        }
        _ => return Ok(None),
    };
    let nid = required(&ns, "Id")?;
    if !is_remote(db, nid)? {
        return Ok(None);
    }
    if db.query_row(
        "SELECT EXISTS(SELECT 1 FROM discovery_dns_jobs WHERE namespace=?1)",
        [nid],
        |r| r.get::<_, bool>(0),
    )? {
        return Err(Error::new("ResourceInUse", PENDING));
    }
    if !matches!(
        action,
        "DeleteNamespace"
            | "UpdatePrivateDnsNamespace"
            | "UpdatePublicDnsNamespace"
            | "UpdateService"
            | "RegisterInstance"
            | "DeregisterInstance"
            | "UpdateInstanceCustomHealthStatus"
    ) {
        return Ok(None);
    }
    if !cfg!(feature = "discovery") {
        return Err(Error::new(
            "ServiceDisabled",
            "Enable service discovery transport to update this namespace",
        ));
    }
    let saved: String = db.query_row(
        "SELECT document FROM discovery_namespaces WHERE id=?1",
        [nid],
        |r| r.get(0),
    )?;
    let mut undo = json!({"Namespace":serde_json::from_str::<Value>(&saved)?});
    if let Some(svc) = svc {
        let sid = required(&svc, "Id")?;
        let saved: (String, i64) = db.query_row(
            "SELECT document,revision FROM discovery_services WHERE id=?1",
            [sid],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        undo["Service"] = serde_json::from_str(&saved.0)?;
        undo["Revision"] = json!(saved.1);
        if let Some(iid) = input["InstanceId"].as_str() {
            let row: Option<(String, String)> = db
                .query_row(
                    "SELECT document,health FROM discovery_instances WHERE service=?1 AND id=?2",
                    params![sid, iid],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()?;
            let owner: Option<String> = db
                .query_row(
                    "SELECT task FROM discovery_ecs_instances WHERE service=?1 AND id=?2",
                    params![sid, iid],
                    |r| r.get(0),
                )
                .optional()?;
            undo["InstanceId"] = json!(iid);
            undo["Instance"] = json!(row);
            undo["EcsOwner"] = json!(owner);
        }
    }
    Ok(Some(undo))
}

pub(super) fn after(
    db: &Connection,
    ctx: &Context,
    action: &str,
    output: &Value,
    before: Option<Value>,
) -> Result<(), Error> {
    let Some(undo) = before else {
        return Ok(());
    };
    let op = output["OperationId"].as_str();
    let ns = if let Some(nid) = undo["Namespace"]["Id"].as_str() {
        namespace(db, ctx, nid)?
    } else {
        let doc: String = db.query_row(
            "SELECT document FROM discovery_operations WHERE id=?1",
            [op.ok_or_else(|| Error::internal("Missing namespace operation"))?],
            |r| r.get(0),
        )?;
        namespace(
            db,
            ctx,
            required(
                &serde_json::from_str::<Value>(&doc)?["Targets"],
                "NAMESPACE",
            )?,
        )?
    };
    let nid = required(&ns, "Id")?;
    let (vpc,revision):(Option<String>,i64)=db.query_row("UPDATE discovery_remote_namespaces SET revision=revision+1 WHERE namespace=?1 RETURNING vpc,revision",[nid],|r|Ok((r.get(0)?,r.get(1)?)))?;
    let mut groups = vec![];
    let mut stmt =
        db.prepare("SELECT document FROM discovery_services WHERE namespace=?1 ORDER BY id")?;
    for row in stmt.query_map([nid], |r| r.get::<_, String>(0))? {
        let svc: Value = serde_json::from_str(&row?)?;
        let records=dns::groups(db,&svc,&ns)?.into_iter().map(|((name,kind),(policy,records))|json!({"Name":name,"Type":kind,"Policy":policy,"Records":records})).collect::<Vec<_>>();
        if !records.is_empty() {
            groups.push(json!({"ServiceId":svc["Id"],"Groups":records}));
        }
    }
    let request = json!({"NamespaceArn":ns["Arn"],"Revision":revision,"Action":if action.starts_with("Create") {"CREATE"} else if action=="DeleteNamespace" {"DELETE"} else {"UPDATE"},"Name":ns["Name"],"Vpc":vpc,"TTL":ns["Properties"]["DnsProperties"]["SOA"]["TTL"],"Services":groups});
    db.execute("INSERT INTO discovery_dns_jobs(namespace,account,region,action,request,undo,operation) VALUES(?1,?2,?3,?4,?5,?6,?7)",params![nid,ctx.account,ctx.region,action,request.to_string(),undo.to_string(),op])?;
    if let Some(op) = op {
        db.execute("UPDATE discovery_operations SET document=json_set(document,'$.Status','PENDING') WHERE id=?1",[op])?;
    }
    Ok(())
}

#[cfg(feature = "discovery")]
fn rollback(db: &Connection, nid: &str, undo: &Value) -> Result<(), Error> {
    if undo.get("Namespace").is_none() {
        db.execute("DELETE FROM discovery_namespaces WHERE id=?1", [nid])?;
        return Ok(());
    }
    // Tags live separately and are never replaced by a failed DNS operation.
    db.execute(
        "UPDATE discovery_namespaces SET document=?2 WHERE id=?1",
        params![nid, undo["Namespace"].to_string()],
    )?;
    if let Some(svc) = undo.get("Service") {
        let sid = required(svc, "Id")?;
        db.execute(
            "UPDATE discovery_services SET document=?2,revision=?3 WHERE id=?1",
            params![sid, svc.to_string(), undo["Revision"].as_i64()],
        )?;
        if let Some(iid) = undo["InstanceId"].as_str() {
            db.execute(
                "DELETE FROM discovery_instances WHERE service=?1 AND id=?2",
                params![sid, iid],
            )?;
            if let Some(row) = undo["Instance"].as_array() {
                db.execute("INSERT INTO discovery_instances(service,id,document,health) VALUES(?1,?2,?3,?4)",params![sid,iid,row[0].as_str(),row[1].as_str()])?;
                if let Some(owner) = undo["EcsOwner"].as_str() {
                    db.execute(
                        "INSERT INTO discovery_ecs_instances(service,id,task) VALUES(?1,?2,?3)",
                        params![sid, iid, owner],
                    )?;
                }
            }
        }
    }
    Ok(())
}

/// Deliver one persisted namespace operation. Multiple callers may race safely;
/// Route 53 commits each revision and its response together.
#[cfg(feature = "discovery")]
pub async fn deliver(
    store: &Store,
    services: Option<&crate::discovery::Discovery>,
) -> Result<(), Error> {
    let Some(services) = services else {
        return Ok(());
    };
    {
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        let cleanup:Option<(String,String,String,String)>=tx.query_row("SELECT namespace,service,instance,task FROM discovery_remote_cleanup WHERE namespace NOT IN (SELECT namespace FROM discovery_dns_jobs) LIMIT 1",[],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).optional()?;
        if let Some((nid, sid, iid, owner)) = cleanup {
            let current: Option<String> = tx
                .query_row(
                    "SELECT task FROM discovery_ecs_instances WHERE service=?1 AND id=?2",
                    params![sid, iid],
                    |r| r.get(0),
                )
                .optional()?;
            if current.as_deref() == Some(&owner) {
                let (account, region): (String, String) = tx.query_row(
                    "SELECT account,region FROM discovery_namespaces WHERE id=?1",
                    [&nid],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )?;
                let ctx = Context {
                    account,
                    region,
                    endpoint: String::new(),
                    access_key: String::new(),
                    identity: None,
                };
                super::dispatch(
                    &tx,
                    &ctx,
                    "DeregisterInstance",
                    &json!({"ServiceId":sid,"InstanceId":iid}),
                )?;
            }
            tx.execute(
                "DELETE FROM discovery_remote_cleanup WHERE service=?1 AND instance=?2 AND task=?3",
                params![sid, iid, owner],
            )?;
        }
        tx.commit()?;
    }
    let job: Option<(
        String,
        String,
        String,
        String,
        String,
        String,
        Option<String>,
        i64,
    )> = {
        let db = store.lock()?;
        db.query_row("SELECT namespace,account,region,action,request,undo,operation,attempts FROM discovery_dns_jobs WHERE retry_at<=?1 ORDER BY retry_at,namespace LIMIT 1",[now()],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?,r.get(6)?,r.get(7)?))).optional()?
    };
    let Some((nid, account, region, action, request, undo, op, attempts)) = job else {
        return Ok(());
    };
    let ctx = Context {
        account,
        region,
        endpoint: String::new(),
        access_key: String::new(),
        identity: None,
    };
    let input: Value = serde_json::from_str(&request)?;
    let result = services
        .json(&ctx, "route53", "AwsEmulatedRoute53.ApplyCloudMap", &input)
        .await;
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let current: Option<String> = tx
        .query_row(
            "SELECT request FROM discovery_dns_jobs WHERE namespace=?1",
            [&nid],
            |r| r.get(0),
        )
        .optional()?;
    if current.as_deref() != Some(&request) {
        return Ok(());
    }
    let response = match result {
        Ok(value) => value,
        Err(error) => {
            // Transport failures never decide whether a remote mutation committed.
            // Only a persisted Route 53 receipt can finish or roll back a job.
            tx.execute(
                "UPDATE discovery_dns_jobs SET attempts=attempts+1,retry_at=?2 WHERE namespace=?1",
                params![nid, now() + 0.2 * (1u64 << attempts.min(7)) as f64],
            )?;
            tx.commit()?;
            return Err(error);
        }
    };
    if response["Revision"] != input["Revision"] {
        return Err(Error::internal("Unexpected Route 53 operation revision"));
    }
    if response.get("Error").is_some() {
        rollback(&tx, &nid, &serde_json::from_str(&undo)?)?;
    } else if action == "DeleteNamespace" {
        tx.execute("DELETE FROM discovery_namespaces WHERE id=?1", [&nid])?;
    } else {
        let zone = required(&response, "HostedZoneId")?;
        tx.execute("UPDATE discovery_namespaces SET document=json_set(document,'$.Properties.DnsProperties.HostedZoneId',?2) WHERE id=?1",params![nid,zone])?;
    }
    if let Some(op) = op {
        let raw: String = tx.query_row(
            "SELECT document FROM discovery_operations WHERE id=?1",
            [&op],
            |r| r.get(0),
        )?;
        let mut doc: Value = serde_json::from_str(&raw)?;
        doc["Status"] = json!(if response.get("Error").is_some() {
            "FAIL"
        } else {
            "SUCCESS"
        });
        doc["UpdateDate"] = json!(now());
        if let Some(error) = response.get("Error") {
            doc["ErrorCode"] = error["Code"].clone();
            doc["ErrorMessage"] = error["Message"].clone();
        }
        tx.execute(
            "UPDATE discovery_operations SET document=?2 WHERE id=?1",
            params![op, doc.to_string()],
        )?;
    }
    tx.execute("DELETE FROM discovery_dns_jobs WHERE namespace=?1", [nid])?;
    tx.commit()?;
    Ok(())
}

#[cfg(all(test, not(feature = "route53"), not(feature = "discovery")))]
#[test]
fn bare_library_keeps_http_available_without_accepting_undeliverable_dns() {
    let directory = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("cloudmap-bare-{}", uuid::Uuid::new_v4()));
    let store = Store::open(&directory.join("state.sqlite")).unwrap();
    let ctx = Context::from_request(&Default::default(), &"/".parse().unwrap(), "");
    let http = super::handle(&store, &ctx, "CreateHttpNamespace", &json!({"Name":"http"})).unwrap();
    let result = super::handle(
        &store,
        &ctx,
        "GetOperation",
        &json!({"OperationId":http["OperationId"]}),
    )
    .unwrap();
    assert_eq!(result["Operation"]["Status"], "SUCCESS");
    for action in ["CreatePublicDnsNamespace", "CreatePrivateDnsNamespace"] {
        let error = super::handle(
            &store,
            &ctx,
            action,
            &json!({"Name":"dns.test","Vpc":"vpc-00000000000000000"}),
        )
        .unwrap_err();
        assert_eq!(error.code, "ServiceDisabled");
    }
    let namespaces = super::handle(&store, &ctx, "ListNamespaces", &json!({})).unwrap();
    assert_eq!(namespaces["Namespaces"].as_array().unwrap().len(), 1);
    assert_eq!(namespaces["Namespaces"][0]["Name"], "http");
    assert_eq!(
        store
            .lock()
            .unwrap()
            .query_row("SELECT count(*) FROM discovery_dns_jobs", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        0
    );
    drop(store);
    std::fs::remove_dir_all(directory).unwrap();
}

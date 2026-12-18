#![cfg(feature = "s3")]
use aws_mock::{Context, Store, s3};
use axum::{
    body::{Bytes, to_bytes},
    http::{HeaderMap, Method},
};

#[tokio::test]
async fn embedded_transitions_batch_and_restart_without_changing_version_data() {
    let root = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("s3-transitions-{}", uuid::Uuid::new_v4()));
    let path = root.join("state.sqlite");
    let ctx = Context {
        account: "111122223333".into(),
        region: "us-east-1".into(),
        endpoint: "http://localhost".into(),
        identity: None,
        access_key: String::new(),
    };
    let store = Store::open(&path).unwrap();
    for (uri, body) in [
        ("/transition-bucket", ""),
        ("/transition-bucket/source", "preserved data"),
        (
            "/transition-bucket?lifecycle",
            "<LifecycleConfiguration><Rule><Status>Enabled</Status><Filter><ObjectSizeGreaterThan>0</ObjectSizeGreaterThan></Filter><Transition><Days>1</Days><StorageClass>GLACIER</StorageClass></Transition></Rule></LifecycleConfiguration>",
        ),
    ] {
        assert_eq!(
            s3::handle(
                &store,
                &ctx,
                &Method::PUT,
                &uri.parse().unwrap(),
                &HeaderMap::new(),
                Bytes::from(body)
            )
            .status(),
            200
        );
    }
    {
        let db = store.lock().unwrap();
        db.execute("WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<1000) INSERT INTO s3_objects(bucket,key,version,deleted,body,size,modified,etag,headers,tags,acl) SELECT bucket,'copy-'||n.i,version,deleted,body,size,modified,etag,headers,tags,acl FROM s3_objects,n WHERE key='source'",[]).unwrap();
        db.execute("UPDATE s3_objects SET modified=1", []).unwrap();
    }
    assert_eq!(s3::expire(&store).unwrap(), 1000);
    drop(store);
    let store = Store::open(&path).unwrap();
    assert_eq!(s3::expire(&store).unwrap(), 1);
    assert_eq!(s3::expire(&store).unwrap(), 0);
    {
        let db = store.lock().unwrap();
        assert_eq!(db.query_row("SELECT count(*) FROM s3_objects WHERE modified=1 AND body=?1 AND json_extract(headers,'$.\"x-amz-storage-class\"')='GLACIER'",[b"preserved data".as_slice()],|r|r.get::<_,i64>(0)).unwrap(),1001);
    }
    assert_eq!(
        s3::handle(
            &store,
            &ctx,
            &Method::GET,
            &"/transition-bucket/source".parse().unwrap(),
            &HeaderMap::new(),
            Bytes::new()
        )
        .status(),
        403
    );
    assert_eq!(
        s3::handle(
            &store,
            &ctx,
            &Method::POST,
            &"/transition-bucket/source?restore".parse().unwrap(),
            &HeaderMap::new(),
            Bytes::from_static(b"<RestoreRequest><Days>1</Days></RestoreRequest>")
        )
        .status(),
        202
    );
    let response = s3::handle(
        &store,
        &ctx,
        &Method::GET,
        &"/transition-bucket/source".parse().unwrap(),
        &HeaderMap::new(),
        Bytes::new(),
    );
    assert_eq!(response.status(), 200);
    assert_eq!(
        to_bytes(response.into_body(), 1024).await.unwrap(),
        "preserved data"
    );
    drop(store);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn intelligent_tiering_shares_the_global_batch_limit_and_resumes_after_restart() {
    let root = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("s3-tier-batch-{}", uuid::Uuid::new_v4()));
    let path = root.join("state.sqlite");
    let store = Store::open(&path).unwrap();
    {
        let db = store.lock().unwrap();
        for bucket in ["alpha", "bravo", "charlie", "delta"] {
            db.execute(
                "INSERT INTO s3_buckets(name,account,region,created,configuration)
                VALUES(?1,'111122223333','us-east-1',1,'{}')",
                [bucket],
            )
            .unwrap();
            // Only metadata participates in tier selection. Avoid writing 128 MiB of fixtures.
            db.execute(r#"WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<256)
                INSERT INTO s3_objects(bucket,key,version,deleted,body,size,modified,etag,headers,tags)
                SELECT ?1,'object-'||i,'null',0,X'',131072,1,'test',
                '{"x-amz-storage-class":"INTELLIGENT_TIERING"}','<Tagging><TagSet/></Tagging>' FROM n"#,
                [bucket]).unwrap();
        }
    }
    assert_eq!(s3::expire(&store).unwrap(), 1000);
    drop(store);
    let store = Store::open(&path).unwrap();
    {
        let db = store.lock().unwrap();
        assert_eq!(
            db.query_row(
                "SELECT count(*) FROM s3_objects WHERE access_tier='ARCHIVE_INSTANT_ACCESS'",
                [],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
            1000
        );
        db.execute(
            "UPDATE s3_buckets SET configuration=json_set(configuration,'$.tieringScannedAt',0)",
            [],
        )
        .unwrap();
    }
    assert_eq!(s3::expire(&store).unwrap(), 24);
    assert_eq!(s3::expire(&store).unwrap(), 0);
    drop(store);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn expiration_reaches_other_buckets_despite_backlog_after_restart() {
    let root = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("s3-expiration-fairness-{}", uuid::Uuid::new_v4()));
    let path = root.join("state.sqlite");
    let store = Store::open(&path).unwrap();
    {
        let db = store.lock().unwrap();
        for (bucket, count) in [("alpha", 2500), ("zulu", 1)] {
            db.execute(
                "INSERT INTO s3_buckets(name,account,region,created,configuration)
                VALUES(?1,'111122223333','us-east-1',1,json_object('lifecycle',?2))",
                [bucket, "<LifecycleConfiguration><Rule><ID>expire</ID><Filter><Prefix></Prefix></Filter><Status>Enabled</Status><Expiration><Days>1</Days></Expiration></Rule></LifecycleConfiguration>"],
            ).unwrap();
            db.execute(
                "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<?2)
                INSERT INTO s3_objects(bucket,key,version,deleted,body,size,modified,etag,headers,tags)
                SELECT ?1,'object-'||i,'null',0,X'',0,1,'test','{}','<Tagging><TagSet/></Tagging>' FROM n",
                rusqlite::params![bucket, count],
            ).unwrap();
        }
    }
    assert_eq!(s3::expire(&store).unwrap(), 1000);
    // Backfill another full batch ahead of all remaining original keys.
    store.lock().unwrap().execute(
        "INSERT INTO s3_objects(bucket,key,version,deleted,body,size,modified,etag,headers,tags)
         SELECT bucket,'backfill-'||key,version,deleted,body,size,modified,etag,headers,tags
         FROM s3_objects WHERE bucket='alpha' LIMIT 1000", []).unwrap();
    drop(store);
    let store = Store::open(&path).unwrap();
    assert_eq!(s3::expire(&store).unwrap(), 1000);
    {
        let db = store.lock().unwrap();
        assert_eq!(
            db.query_row(
                "SELECT count(*) FROM s3_objects WHERE bucket='zulu'",
                [],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
            0
        );
        assert_eq!(
            db.query_row(
                "SELECT count(*) FROM s3_objects WHERE key LIKE 'object-%'",
                [],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
            501
        );
    }
    assert_eq!(s3::expire(&store).unwrap(), 1000);
    assert_eq!(s3::expire(&store).unwrap(), 501);
    assert_eq!(s3::expire(&store).unwrap(), 0);
    drop(store);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn expiration_and_abandoned_uploads_share_a_full_batch() {
    let root = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("s3-upload-fairness-{}", uuid::Uuid::new_v4()));
    let store = Store::open(&root.join("state.sqlite")).unwrap();
    {
        let db = store.lock().unwrap();
        db.execute("INSERT INTO s3_buckets(name,account,region,created,configuration)
            VALUES('mixed','111122223333','us-east-1',1,json_object('lifecycle',?1))",
            ["<LifecycleConfiguration><Rule><Filter/><Status>Enabled</Status><Expiration><Days>1</Days></Expiration></Rule>
            <Rule><Filter><Prefix>abort/</Prefix></Filter><Status>Enabled</Status><AbortIncompleteMultipartUpload><DaysAfterInitiation>1</DaysAfterInitiation></AbortIncompleteMultipartUpload></Rule></LifecycleConfiguration>"]).unwrap();
        db.execute_batch("WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<1500)
            INSERT INTO s3_objects(bucket,key,version,deleted,body,modified,etag,headers,tags)
            SELECT 'mixed','key-'||i,'null',0,X'',1,'test','{}','<Tagging><TagSet/></Tagging>' FROM n;
            INSERT INTO s3_uploads(id,bucket,key,created,headers,tags,algorithm,checksum_type)
            SELECT key,bucket,'abort/'||key,2,'{}','','','' FROM s3_objects;
            INSERT INTO s3_uploads(id,bucket,key,created,headers,tags,algorithm,checksum_type)
            SELECT 'keep-'||key,bucket,'keep/'||key,1,'{}','','','' FROM s3_objects;").unwrap();
    }
    // A failed checkpoint must not commit the deletions or skip their keys on retry.
    store
        .lock()
        .unwrap()
        .execute_batch(
            "CREATE TRIGGER reject_checkpoint BEFORE INSERT ON s3_lifecycle_cursor
         BEGIN SELECT RAISE(ABORT,'checkpoint unavailable'); END;",
        )
        .unwrap();
    assert!(s3::expire(&store).is_err());
    {
        let db = store.lock().unwrap();
        let unchanged: bool = db
            .query_row(
                "SELECT (SELECT count(*) FROM s3_objects)=1500
                AND (SELECT count(*) FROM s3_uploads)=3000
                AND json_extract(configuration,'$.lifecycleAfterKey') IS NULL
             FROM s3_buckets WHERE name='mixed'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert!(unchanged);
        db.execute_batch("DROP TRIGGER reject_checkpoint").unwrap();
    }
    for round in 1..=3 {
        assert_eq!(s3::expire(&store).unwrap(), 1000);
        let db = store.lock().unwrap();
        let (objects, uploads, retained): (i64,i64,i64) = db.query_row(
            "SELECT (SELECT count(*) FROM s3_objects),count(*) FILTER (WHERE key LIKE 'abort/%'),
                    count(*) FILTER (WHERE key LIKE 'keep/%') FROM s3_uploads",
            [], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?))).unwrap();
        assert_eq!(retained, 1500);
        assert_eq!(objects + uploads, 3000 - 1000 * round);
        assert!(objects < 1500 && uploads < 1500);
    }
    assert_eq!(s3::expire(&store).unwrap(), 0);
    drop(store);
    std::fs::remove_dir_all(root).unwrap();
}

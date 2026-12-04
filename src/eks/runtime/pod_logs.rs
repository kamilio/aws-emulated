//! Stream CRI files from owned nodes; stage bytes before assembling application lines.
use super::*;
use std::io::{BufRead, BufReader};
use tokio_util::io::SyncIoBridge;

impl Clusters {
    pub(super) async fn capture_pod_logs(
        &self,
        node: &str,
        finalize: bool,
        machines: Option<&vm::Machines>,
    ) -> Result<(), Error> {
        let last: f64 = self.store.lock()?.query_row(
            "SELECT pod_collected_at FROM eks_log_sources WHERE container=?1",
            [node],
            |r| r.get(0),
        )?;
        if !finalize && now() - last < 5.0 {
            return Ok(());
        }
        // A newly created node may not have started kubelet yet. Distinguish
        // an absent directory from a daemon outage before attempting capture.
        let status = if let Some(machines) = machines {
            let bytes = machines
                .read(
                    node,
                    "if test -d /var/log/pods; then echo yes; else echo no; fi",
                )
                .await?;
            if bytes == b"yes\n" {
                axum::http::StatusCode::OK
            } else {
                axum::http::StatusCode::NOT_FOUND
            }
        } else {
            let (status, _) = tokio::time::timeout(
                Duration::from_secs(10),
                crate::docker::request(
                    &self.docker,
                    axum::http::Method::HEAD,
                    &format!("/containers/{node}/archive?path=/var/log/pods"),
                    Vec::new(),
                ),
            )
            .await
            .map_err(|_| Error::internal("Reading EKS pod-log metadata timed out"))??;
            status
        };
        if status == axum::http::StatusCode::NOT_FOUND {
            publish(&self.store, node, true)?;
            self.store
                .lock()?
                .execute("DELETE FROM eks_pod_log_files WHERE node=?1", [node])?;
            self.store.lock()?.execute(
                "UPDATE eks_log_sources SET pod_collected_at=?2 WHERE container=?1",
                params![node, now()],
            )?;
            return Ok(());
        }
        if !status.is_success() {
            return Err(Error::internal("Cannot inspect EKS node pod logs"));
        }
        // Docker cp works on stopped containers, including final shutdown output.
        let mut command = if let Some(machines) = machines {
            machines.ssh(node, "tar -C /var/log -cf - pods")?
        } else {
            let mut command = Command::new(&self.docker);
            command.args(["cp", &format!("{node}:/var/log/pods"), "-"]);
            command
        };
        let mut child = command
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .map_err(|e| Error::internal(format!("Reading EKS pod logs: {e}")))?;
        let input = SyncIoBridge::new(child.stdout.take().expect("piped stdout"));
        let store = self.store.clone();
        let source = node.to_owned();
        let scan = uuid::Uuid::new_v4().to_string();
        let seen = scan.clone();
        let mut reader =
            tokio::task::spawn_blocking(move || capture(&store, &source, &seen, input));
        let result = tokio::time::timeout(Duration::from_secs(30), async {
            let read = (&mut reader)
                .await
                .map_err(|e| Error::internal(e.to_string()))?;
            let status = child
                .wait()
                .await
                .map_err(|e| Error::internal(e.to_string()))?;
            if !status.success() {
                return Err(Error::internal("Cannot read EKS node pod-log directory"));
            }
            read
        })
        .await;
        match result {
            Ok(result) => result?,
            Err(_) => {
                let _ = child.kill().await;
                if !reader.is_finished() {
                    let _ = reader.await;
                }
                return Err(Error::internal("Reading EKS pod logs timed out"));
            }
        }
        let mut db = self.store.lock()?;
        let tx = db.transaction()?;
        tx.execute(
            "DELETE FROM eks_pod_log_files WHERE node=?1 AND seen<>?2",
            params![node, scan],
        )?;
        tx.commit()?;
        drop(db);
        publish(&self.store, node, finalize)?;
        self.store.lock()?.execute(
            "UPDATE eks_log_sources SET pod_collected_at=?2 WHERE container=?1",
            params![node, now()],
        )?;
        Ok(())
    }
}

fn source(path: &Path) -> Option<String> {
    let parts = path
        .components()
        .filter_map(|part| match part {
            std::path::Component::Normal(value) => value.to_str(),
            std::path::Component::CurDir => None,
            _ => Some(""),
        })
        .collect::<Vec<_>>();
    let ["pods", pod, container, filename] = parts.as_slice() else {
        return None;
    };
    let names = pod.split('_').collect::<Vec<_>>();
    let [namespace, pod, uid] = names.as_slice() else {
        return None;
    };
    let valid = |s: &str| {
        !s.is_empty()
            && s.len() <= 253
            && s.bytes()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'.'))
    };
    if !valid(namespace) || !valid(pod) || !valid(container) || uuid::Uuid::parse_str(uid).is_err()
    {
        return None;
    }
    let (restart, suffix) = filename.split_once(".log")?;
    if restart.is_empty()
        || !restart.bytes().all(|c| c.is_ascii_digit())
        || (!suffix.is_empty() && !suffix.starts_with('.'))
    {
        return None;
    }
    let name = format!("{namespace}/{pod}/{uid}/{container}/{restart}");
    (name.len() < 500).then_some(name)
}

fn line(reader: &mut impl BufRead) -> Result<Option<Vec<u8>>, Error> {
    let mut bytes = Vec::new();
    (&mut *reader)
        .take(1_048_577)
        .read_until(b'\n', &mut bytes)
        .map_err(|e| Error::internal(format!("Reading CRI record: {e}")))?;
    if bytes.len() > 1_048_576 {
        return Err(Error::internal("Oversized CRI record"));
    }
    // A concurrent writer can leave an unfinished tail in the archive snapshot.
    // Its bytes are read again next time; the checkpoint never crosses it.
    Ok(bytes.ends_with(b"\n").then_some(bytes))
}

fn parse(bytes: &[u8]) -> Result<(String, &str, bool, &[u8]), Error> {
    let mut fields = bytes[..bytes.len() - 1].splitn(4, |byte| *byte == b' ');
    let time = fields
        .next()
        .and_then(|v| std::str::from_utf8(v).ok())
        .and_then(|v| chrono::DateTime::parse_from_rfc3339(v).ok())
        .ok_or_else(|| Error::internal("Invalid CRI timestamp"))?
        .with_timezone(&chrono::Utc)
        .to_rfc3339_opts(chrono::SecondsFormat::Nanos, true);
    let stream = match fields.next() {
        Some(b"stdout") => "stdout",
        Some(b"stderr") => "stderr",
        _ => return Err(Error::internal("Invalid CRI stream")),
    };
    let complete = match fields.next() {
        Some(b"F") => true,
        Some(b"P") => false,
        _ => return Err(Error::internal("Invalid CRI log tag")),
    };
    let message = fields
        .next()
        .ok_or_else(|| Error::internal("Missing CRI message"))?;
    Ok((time, stream, complete, message))
}

fn capture(store: &Store, node: &str, scan: &str, input: impl Read) -> Result<(), Error> {
    let mut archive = tar::Archive::new(input);
    for entry in archive
        .entries()
        .map_err(|e| Error::internal(e.to_string()))?
    {
        let entry = entry.map_err(|e| Error::internal(e.to_string()))?;
        if !entry.header().entry_type().is_file() {
            continue;
        }
        let path = entry
            .path()
            .map_err(|e| Error::internal(e.to_string()))?
            .into_owned();
        let Some(container) = source(&path) else {
            continue;
        };
        if path.extension().is_some_and(|v| v == "gz") {
            capture_file(
                store,
                node,
                scan,
                &container,
                BufReader::new(flate2::read::MultiGzDecoder::new(entry)),
            )?;
        } else {
            capture_file(store, node, scan, &container, BufReader::new(entry))?;
        }
    }
    Ok(())
}

fn capture_file(
    store: &Store,
    node: &str,
    scan: &str,
    container: &str,
    mut reader: impl BufRead,
) -> Result<(), Error> {
    let Some(first) = line(&mut reader)? else {
        return Ok(());
    };
    let generation = parse(&first)?.0;
    // CRI timestamps are assigned by the runtime, not by the application. The
    // first complete record fingerprints a file across rename/gzip rotation.
    let mut hash = Sha256::new();
    hash.update(container);
    hash.update(&first);
    let file = format!("{:x}", hash.finalize());
    let checkpoint: i64 = store
        .lock()?
        .query_row(
            "SELECT offset FROM eks_pod_log_files WHERE node=?1 AND file=?2",
            params![node, file],
            |r| r.get(0),
        )
        .optional()?
        .unwrap_or(0);
    let mut offset = first.len() as i64;
    let mut records = Vec::new();
    let mut size = 0;
    let mut current = Some(first);
    loop {
        if let Some(bytes) = current.take() {
            if offset > checkpoint {
                let (time, stream, complete, message) = parse(&bytes)?;
                size += message.len();
                records.push((time, stream.to_owned(), complete, message.to_vec(), offset));
            }
        }
        if size >= 256 * 1024 || records.len() >= 256 {
            stage(
                store,
                node,
                scan,
                container,
                &file,
                &generation,
                offset,
                &records,
            )?;
            records.clear();
            size = 0;
        }
        let Some(bytes) = line(&mut reader)? else {
            break;
        };
        offset += bytes.len() as i64;
        current = Some(bytes);
    }
    if offset < checkpoint {
        return Err(Error::internal(
            "CRI file was truncated below its saved checkpoint",
        ));
    }
    stage(
        store,
        node,
        scan,
        container,
        &file,
        &generation,
        offset,
        &records,
    )
}

fn stage(
    store: &Store,
    node: &str,
    scan: &str,
    container: &str,
    file: &str,
    generation: &str,
    offset: i64,
    records: &[(String, String, bool, Vec<u8>, i64)],
) -> Result<(), Error> {
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    for (time, stream, complete, message, end) in records {
        tx.execute("INSERT OR IGNORE INTO eks_pod_log_records(node,file,container,time,generation,offset,stream,complete,message) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9)",params![node,file,container,time,generation,end,stream,complete,message])?;
    }
    tx.execute("INSERT INTO eks_pod_log_files(node,file,container,offset,seen) VALUES(?1,?2,?3,?4,?5) ON CONFLICT(node,file) DO UPDATE SET offset=MAX(offset,excluded.offset),seen=excluded.seen",params![node,file,container,offset,scan])?;
    tx.commit()?;
    Ok(())
}

fn publish(store: &Store, node: &str, finalize: bool) -> Result<(), Error> {
    let context: Option<(String,String,String,String)> = store.lock()?.query_row(
        "SELECT c.account,c.region,c.name,json_extract(c.internal,'$.logOwner') FROM eks_clusters c JOIN eks_log_sources s ON s.cluster=json_extract(c.internal,'$.id') WHERE s.container=?1",[node],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?)),
    ).optional()?;
    let Some((account, region, name, owner)) = context else {
        return Ok(());
    };
    let ctx = Context {
        account,
        region,
        endpoint: String::new(),
        identity: None,
        access_key: String::new(),
    };
    let group = format!("/aws/containerinsights/{name}/application");
    loop {
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        let records = {
            let mut q = tx.prepare("SELECT id,container,time,stream,complete,message FROM eks_pod_log_records WHERE node=?1 ORDER BY container,generation,offset,id LIMIT 256")?;
            q.query_map([node], |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, bool>(4)?,
                    r.get::<_, Vec<u8>>(5)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?
        };
        if records.is_empty() {
            break;
        }
        for (id, container, time, stream, complete, record) in records {
            let time = chrono::DateTime::parse_from_rfc3339(&time)
                .map_err(|e| Error::internal(e.to_string()))?
                .timestamp_millis();
            let previous: Option<(i64,Vec<u8>)> = tx.query_row("SELECT time,message FROM eks_pod_log_pending WHERE node=?1 AND container=?2 AND stream=?3",params![node,container,stream],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
            let (time, mut bytes) = previous.unwrap_or((time, Vec::new()));
            bytes.extend(record);
            if complete {
                bytes.push(b'\n');
            }
            let mut events = Vec::new();
            crate::container_logs::drain_events(&mut events, time, &mut bytes, complete);
            for event in events {
                crate::native_logs::write(
                    &tx,
                    &ctx,
                    &group,
                    &format!("{container}/{stream}"),
                    &[event],
                    owner == "remote",
                )?;
            }
            if bytes.is_empty() {
                tx.execute(
                    "DELETE FROM eks_pod_log_pending WHERE node=?1 AND container=?2 AND stream=?3",
                    params![node, container, stream],
                )?;
            } else {
                tx.execute("INSERT INTO eks_pod_log_pending VALUES(?1,?2,?3,?4,?5) ON CONFLICT(node,container,stream) DO UPDATE SET time=excluded.time,message=excluded.message",params![node,container,stream,time,bytes])?;
            }
            tx.execute("DELETE FROM eks_pod_log_records WHERE id=?1", [id])?;
        }
        tx.commit()?;
    }
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let pending = {
        let mut q = tx.prepare("SELECT container,stream,time,message FROM eks_pod_log_pending p WHERE node=?1 AND (?2 OR NOT EXISTS(SELECT 1 FROM eks_pod_log_files f WHERE f.node=p.node AND f.container=p.container))")?;
        q.query_map(params![node, finalize], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, i64>(2)?,
                r.get::<_, Vec<u8>>(3)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    for (container, stream, time, mut bytes) in pending {
        let mut events = Vec::new();
        crate::container_logs::drain_events(&mut events, time, &mut bytes, true);
        for event in events {
            crate::native_logs::write(
                &tx,
                &ctx,
                &group,
                &format!("{container}/{stream}"),
                &[event],
                owner == "remote",
            )?;
        }
        tx.execute(
            "DELETE FROM eks_pod_log_pending WHERE node=?1 AND container=?2 AND stream=?3",
            params![node, container, stream],
        )?;
    }
    tx.commit()?;
    Ok(())
}

pub(super) fn forget(store: &Store, node: &str) -> Result<(), Error> {
    publish(store, node, true)?;
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    for table in [
        "eks_pod_log_records",
        "eks_pod_log_pending",
        "eks_pod_log_files",
    ] {
        tx.execute(&format!("DELETE FROM {table} WHERE node=?1"), [node])?;
    }
    tx.commit()?;
    Ok(())
}

#[cfg(all(test, feature = "discovery"))]
mod tests {
    use super::*;
    use std::io::Write;
    const POD: &str = "default_app_12345678-1234-1234-1234-123456789abc";

    fn setup() -> (PathBuf, Store) {
        let directory = std::env::current_dir()
            .unwrap()
            .join(".work")
            .join(format!("eks-pod-logs-{}", uuid::Uuid::new_v4()));
        let store = Store::open(&directory.join("state.sqlite")).unwrap();
        store
            .lock()
            .unwrap()
            .execute(
                "INSERT INTO eks_clusters VALUES('111122223333','eu-west-1','app','{}',?1)",
                [json!({"id":"cluster","logOwner":"remote"}).to_string()],
            )
            .unwrap();
        store.lock().unwrap().execute("INSERT INTO eks_log_sources(container,cluster,account,region,log_group,log_stream,cursors) VALUES('node','cluster','111122223333','eu-west-1','/aws/eks/app/cluster','server','{}')",[]).unwrap();
        (directory, store)
    }
    fn archive(files: Vec<(&str, Vec<u8>)>) -> Vec<u8> {
        let mut archive = tar::Builder::new(Vec::new());
        for (file, bytes) in files {
            let mut header = tar::Header::new_gnu();
            header.set_size(bytes.len() as u64);
            header.set_mode(0o600);
            header.set_cksum();
            archive
                .append_data(
                    &mut header,
                    format!("pods/{POD}/app/{file}"),
                    bytes.as_slice(),
                )
                .unwrap();
        }
        archive.into_inner().unwrap()
    }
    fn record(n: usize, stream: &str, tag: &str, message: &[u8]) -> Vec<u8> {
        let mut bytes = format!(
            "2026-12-04T07:00:{:02}.{:09}Z {stream} {tag} ",
            n / 1000,
            n % 1000
        )
        .into_bytes();
        bytes.extend(message);
        bytes.push(b'\n');
        bytes
    }
    fn messages(store: &Store) -> Vec<String> {
        let db = store.lock().unwrap();
        let mut q = db
            .prepare("SELECT events FROM native_log_deliveries ORDER BY id")
            .unwrap();
        q.query_map([], |r| r.get::<_, String>(0))
            .unwrap()
            .map(|r| serde_json::from_str::<Vec<Value>>(&r.unwrap()).unwrap())
            .flatten()
            .map(|e| e["message"].as_str().unwrap().to_owned())
            .collect()
    }
    fn count(store: &Store, table: &str) -> i64 {
        store
            .lock()
            .unwrap()
            .query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0))
            .unwrap()
    }

    #[test]
    fn rotated_compressed_fragments_keep_utf8_order_scope_and_duplicates() {
        let (directory, store) = setup();
        let old = record(1, "stdout", "P", b"first \xf0\x9f");
        let mut gzip = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        gzip.write_all(&old).unwrap();
        let mut current = record(2, "stdout", "F", b"\x98\x80 last");
        let repeated = record(3, "stderr", "F", b"same timestamp and content");
        current.extend(&repeated);
        current.extend(&repeated);
        // The newest file arrives first in Docker's tar listing; chronological
        // assembly still joins fragments across an older compressed rotation.
        let snapshot = archive(vec![
            ("0.log", current.clone()),
            ("0.log.20261204.gz", gzip.finish().unwrap()),
        ]);
        capture(&store, "node", "first", snapshot.as_slice()).unwrap();
        publish(&store, "node", false).unwrap();
        assert_eq!(
            messages(&store),
            vec![
                "first 😀 last\n",
                "same timestamp and content\n",
                "same timestamp and content\n"
            ]
        );
        capture(&store, "node", "second", snapshot.as_slice()).unwrap();
        publish(&store, "node", false).unwrap();
        assert_eq!(messages(&store).len(), 3);
        let rows: Vec<(String, String, String, String)> = {
            let db = store.lock().unwrap();
            let mut q = db
                .prepare("SELECT account,region,log_group,log_stream FROM native_log_deliveries")
                .unwrap();
            q.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))
                .unwrap()
                .collect::<Result<_, _>>()
                .unwrap()
        };
        assert!(rows.iter().all(|r| {
            r.0 == "111122223333"
                && r.1 == "eu-west-1"
                && r.2 == "/aws/containerinsights/app/application"
                && r.3
                    .starts_with("default/app/12345678-1234-1234-1234-123456789abc/app/0/")
        }));
        // Renaming the still-readable current file does not replay its records.
        let rotated = archive(vec![("0.log.20261205", current)]);
        capture(&store, "node", "third", rotated.as_slice()).unwrap();
        publish(&store, "node", false).unwrap();
        assert_eq!(messages(&store).len(), 3);
        drop(store);
        std::fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn checkpoint_and_enqueue_failures_preserve_captured_records_across_restart() {
        let (directory, store) = setup();
        let snapshot = archive(vec![("0.log", record(1, "stdout", "F", b"durable"))]);
        store.lock().unwrap().execute_batch("CREATE TRIGGER fail BEFORE INSERT ON eks_pod_log_files BEGIN SELECT RAISE(FAIL,'checkpoint'); END").unwrap();
        assert!(capture(&store, "node", "one", snapshot.as_slice()).is_err());
        assert_eq!(count(&store, "eks_pod_log_records"), 0);
        assert_eq!(count(&store, "eks_pod_log_files"), 0);
        store.lock().unwrap().execute_batch("DROP TRIGGER fail; CREATE TRIGGER fail BEFORE INSERT ON native_log_deliveries BEGIN SELECT RAISE(FAIL,'enqueue'); END").unwrap();
        capture(&store, "node", "two", snapshot.as_slice()).unwrap();
        assert!(publish(&store, "node", false).is_err());
        assert_eq!(count(&store, "eks_pod_log_records"), 1);
        assert!(messages(&store).is_empty());
        store
            .lock()
            .unwrap()
            .execute_batch("DROP TRIGGER fail")
            .unwrap();
        drop(store);
        let store = Store::open(&directory.join("state.sqlite")).unwrap();
        capture(&store, "node", "restart", snapshot.as_slice()).unwrap();
        publish(&store, "node", false).unwrap();
        assert_eq!(messages(&store), vec!["durable\n"]);
        assert_eq!(count(&store, "eks_pod_log_records"), 0);
        forget(&store, "node").unwrap();
        assert_eq!(count(&store, "eks_pod_log_files"), 0);
        assert_eq!(messages(&store), vec!["durable\n"]);
        drop(store);
        std::fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn unfinished_records_and_partial_lines_wait_and_large_unicode_is_bounded() {
        let (directory, store) = setup();
        let mut bytes = record(1, "stdout", "F", b"prefix");
        let unfinished = record(2, "stdout", "P", b"unterminated");
        bytes.extend(&unfinished[..unfinished.len() - 1]);
        capture(
            &store,
            "node",
            "one",
            archive(vec![("0.log", bytes.clone())]).as_slice(),
        )
        .unwrap();
        publish(&store, "node", false).unwrap();
        assert_eq!(messages(&store), vec!["prefix\n"]);
        bytes.push(b'\n');
        capture(
            &store,
            "node",
            "two",
            archive(vec![("0.log", bytes)]).as_slice(),
        )
        .unwrap();
        publish(&store, "node", false).unwrap();
        assert_eq!(messages(&store), vec!["prefix\n"]);
        publish(&store, "node", true).unwrap();
        assert_eq!(messages(&store), vec!["prefix\n", "unterminated"]);
        let text = "😀".repeat(150000);
        let fragments = text.as_bytes().chunks(16001).collect::<Vec<_>>();
        let mut big = Vec::new();
        for (i, fragment) in fragments.iter().enumerate() {
            big.extend(record(
                100 + i,
                "stdout",
                if i + 1 == fragments.len() { "F" } else { "P" },
                fragment,
            ));
        }
        capture(
            &store,
            "node",
            "big",
            archive(vec![("1.log", big)]).as_slice(),
        )
        .unwrap();
        publish(&store, "node", false).unwrap();
        let events = messages(&store);
        assert_eq!(events[2..].concat(), text + "\n");
        assert!(events.iter().all(|v| v.len() <= 256 * 1024));
        assert_eq!(count(&store, "eks_pod_log_pending"), 0);
        drop(store);
        std::fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn clock_adjustment_does_not_reverse_fragments_within_a_file() {
        let (directory, store) = setup();
        let mut bytes = record(9, "stdout", "P", b"first ");
        bytes.extend(record(8, "stdout", "F", b"last"));
        capture(
            &store,
            "node",
            "clock",
            archive(vec![("0.log", bytes)]).as_slice(),
        )
        .unwrap();
        publish(&store, "node", false).unwrap();
        assert_eq!(messages(&store), vec!["first last\n"]);
        drop(store);
        std::fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn interrupted_archive_replays_only_uncheckpointed_bytes() {
        let (directory, store) = setup();
        let mut bytes = Vec::new();
        for i in 0..700 {
            bytes.extend(record(
                i,
                "stdout",
                "F",
                format!("{i}:{}", "x".repeat(1000)).as_bytes(),
            ));
        }
        let snapshot = archive(vec![("0.log", bytes)]);
        assert!(capture(&store, "node", "broken", &snapshot[..400000]).is_err());
        assert!(count(&store, "eks_pod_log_records") > 0);
        assert!(messages(&store).is_empty());
        capture(&store, "node", "restored", snapshot.as_slice()).unwrap();
        publish(&store, "node", false).unwrap();
        let events = messages(&store);
        assert_eq!(events.len(), 700);
        for (i, message) in events.iter().enumerate() {
            assert!(message.starts_with(&format!("{i}:")));
        }
        drop(store);
        std::fs::remove_dir_all(directory).unwrap();
    }
}

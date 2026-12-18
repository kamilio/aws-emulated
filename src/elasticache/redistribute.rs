//! Repartition S3 backups with the installed engine's native RDB reader.
use super::{runtime::*, *};
use std::{
    fs,
    io::{BufWriter, Write},
    path::PathBuf,
    process::Stdio,
    time::Duration,
};

// The cache rows become visible only after every primary has a durable AOF.
pub(super) struct Staged(Vec<PathBuf>);
impl Staged {
    pub(super) fn commit(&mut self) {
        self.0.clear();
    }
}
impl Drop for Staged {
    fn drop(&mut self) {
        for directory in &self.0 {
            let _ = fs::remove_dir_all(directory);
        }
    }
}

fn slot(key: &[u8]) -> usize {
    let tag = key
        .splitn(2, |b| *b == b'{')
        .nth(1)
        .and_then(|tail| tail.iter().position(|b| *b == b'}').map(|end| &tail[..end]))
        .filter(|tag| !tag.is_empty())
        .unwrap_or(key);
    crc::Crc::<u16>::new(&crc::CRC_16_XMODEM).checksum(tag) as usize % 16384
}

pub(super) async fn stage(
    store: &Store,
    caches: &Caches,
    ctx: &Context,
    group: &Value,
    clusters: &[Value],
    arns: &BTreeMap<usize, Value>,
) -> Result<Staged, Error> {
    let mut staged = Staged(Vec::new());
    let mut outputs = Vec::new();
    let mut owners = vec![0; 16384];
    for (index, shard) in group["NodeGroups"]
        .as_array()
        .expect("node groups")
        .iter()
        .enumerate()
    {
        let primary = clusters
            .iter()
            .find(|node| {
                cluster::is_primary(group, node)
                    && node["Local"]
                        .get("Shard")
                        .is_none_or(|id| *id == shard["NodeGroupId"])
            })
            .ok_or_else(|| Error::internal("Missing restore primary"))?;
        if shard.get("Slots").is_some() {
            let (start, end) = cluster::slots(shard)?;
            owners[start..=end].fill(index);
        }
        let path = caches.directory(primary)?;
        staged.0.push(path.clone());
        let directory = path.join("appendonlydir");
        private_directory(&directory).map_err(runtime_error)?;
        outputs.push(BufWriter::new(
            fs::File::create(directory.join("appendonly.aof.1.base.aof")).map_err(runtime_error)?,
        ));
    }
    let doc = json!({"Local":{"Id":uuid::Uuid::new_v4().to_string()},"AtRestEncryptionEnabled":group["AtRestEncryptionEnabled"]});
    let directory = caches.directory(&doc)?;
    let _scratch = Staged(vec![directory.clone()]);
    private_directory(&directory).map_err(runtime_error)?;
    let executable = &caches.engine(group).await?.executable;
    let mut seen = std::collections::HashMap::new();
    let mut functions = BTreeMap::new();
    let mut function_names = std::collections::HashSet::new();
    for (index, entry) in arns {
        let arn = required(entry, "Value")?;
        let bytes = snapshots::read_s3(&*store.lock()?, ctx, arn, group["ClusterEnabled"] == true)?;
        fs::write(directory.join("dump.rdb"), bytes).map_err(runtime_error)?;
        let mut child = caches
            .child_command(executable)
            .args([
                "--port",
                "0",
                "--unixsocket",
                "admin.sock",
                "--unixsocketperm",
                "700",
                "--save",
                "",
                "--appendonly",
                "no",
            ])
            .current_dir(&directory)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .map_err(runtime_error)?;
        let mut source = tokio::time::timeout(Duration::from_secs(60), async {
            loop {
                if child.try_wait().map_err(runtime_error)?.is_some() {
                    return Err(invalid("Native engine rejected the RDB snapshot"));
                }
                if let Ok(mut native) = Native::open(caches, &doc).await
                    && native.command(&["PING"]).await.is_ok()
                {
                    return Ok(native);
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .map_err(|_| runtime_error("RDB startup timed out"))??;
        let info = source.command(&["INFO", "keyspace", "memory"]).await?;
        let libraries = if String::from_utf8_lossy(&info).lines().any(|line| {
            line.strip_prefix("number_of_libraries:")
                .is_some_and(|n| n != "0")
        }) {
            source.libraries().await?
        } else {
            BTreeMap::new()
        };
        for (name, (code, names)) in libraries {
            if let Some(previous) = functions.get(&name) {
                if previous != &code {
                    return Err(Error::unsupported(
                        "Snapshot files contain conflicting function libraries",
                    ));
                }
            } else {
                for function in names {
                    if !function_names.insert(function) {
                        return Err(Error::unsupported(
                            "Snapshot files contain conflicting function names",
                        ));
                    }
                }
                let wire = request_bytes(&[b"FUNCTION".as_slice(), b"LOAD", &code]);
                for output in &mut outputs {
                    output.write_all(&wire).map_err(runtime_error)?;
                }
                functions.insert(name, code);
            }
        }
        if String::from_utf8_lossy(&info)
            .lines()
            .any(|line| line.starts_with("db") && !line.starts_with("db0:"))
        {
            return Err(Error::unsupported(
                "S3 redistribution of multiple Redis databases",
            ));
        }
        let mut cursor = vec![b'0'];
        loop {
            let mut batch = source
                .array(&[b"EVAL".as_slice(), SCAN, b"0", &cursor], 65536)
                .await?
                .into_iter();
            cursor = batch
                .next()
                .ok_or_else(|| runtime_error("Missing SCAN cursor"))?;
            while let Some(key) = batch.next() {
                let expires = batch
                    .next()
                    .ok_or_else(|| runtime_error("Missing expiration"))?;
                let value = batch
                    .next()
                    .ok_or_else(|| runtime_error("Missing serialized value"))?;
                // SCAN may repeat a key within one file. Overlapping files are ambiguous.
                if let Some(previous) = seen.get(&key) {
                    if *previous != *index {
                        return Err(invalid("Snapshot files contain duplicate keys"));
                    }
                    continue;
                }
                let wire =
                    request_bytes(&[b"RESTORE".as_slice(), &key, &expires, &value, b"ABSTTL"]);
                outputs[owners[slot(&key)]]
                    .write_all(&wire)
                    .map_err(runtime_error)?;
                seen.insert(key, *index);
            }
            if cursor == b"0" {
                break;
            }
        }
        stop_child(&mut child).await;
    }
    for (mut output, path) in outputs.into_iter().zip(&staged.0) {
        output.flush().map_err(runtime_error)?;
        output.get_ref().sync_all().map_err(runtime_error)?;
        let directory = path.join("appendonlydir");
        let manifest = directory.join("appendonly.aof.manifest");
        fs::write(&manifest, b"file appendonly.aof.1.base.aof seq 1 type b\n")
            .map_err(runtime_error)?;
        for p in [&manifest, &directory, path] {
            fs::File::open(p)
                .and_then(|f| f.sync_all())
                .map_err(runtime_error)?;
        }
    }
    Ok(staged)
}

// Read each key and its absolute expiry together. Return flat binary bulk strings.
const SCAN: &[u8] = br#"
local page = redis.call('SCAN', ARGV[1], 'COUNT', 64)
local out = {page[1]}
for _,key in ipairs(page[2]) do
    local value = redis.call('DUMP', key)
    if value then
        table.insert(out, key)
        table.insert(out, tostring(math.max(0, redis.call('PEXPIRETIME', key))))
        table.insert(out, value)
    end
end
return out
"#;

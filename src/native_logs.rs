//! Capture native output locally or queue it for an independent Logs service.
use crate::Error;
use serde_json::{Value, json};
use std::io::{Read, Seek, SeekFrom};

/// Read one bounded native output batch. Return consumed bytes and CloudWatch events.
/// Unfinished lines wait for more output unless the writer has stopped.
pub fn read_output(
    file: &mut std::fs::File,
    offset: u64,
    flush: bool,
) -> Result<(usize, Vec<Value>), Error> {
    const LIMIT: usize = 256 * 1024;
    let runtime_error =
        |error: std::io::Error| Error::internal(format!("Reading native logs: {error}"));
    let end = file.metadata().map_err(runtime_error)?.len();
    file.seek(SeekFrom::Start(offset)).map_err(runtime_error)?;
    let mut bytes = Vec::new();
    file.take(LIMIT as u64)
        .read_to_end(&mut bytes)
        .map_err(runtime_error)?;
    let final_page = flush && offset + bytes.len() as u64 >= end;
    let mut consumed = 0;
    let mut events = Vec::new();
    let now = chrono::Utc::now().timestamp_millis();
    while consumed < bytes.len() && events.len() < 1000 {
        let remaining = &bytes[consumed..];
        let (end, delimiter) = if let Some(end) = remaining.iter().position(|byte| *byte == b'\n') {
            (end, 1)
        } else if final_page || remaining.len() == LIMIT {
            let mut end = remaining.len();
            if !final_page
                && let Some(start) = remaining.iter().rposition(|byte| byte & 0xc0 != 0x80)
            {
                let width = match remaining[start] {
                    0xc2..=0xdf => 2,
                    0xe0..=0xef => 3,
                    0xf0..=0xf4 => 4,
                    _ => 1,
                };
                if end - start < width {
                    end = start;
                }
            }
            (end, 0)
        } else {
            break;
        };
        if end + delimiter == 0 {
            break;
        }
        let message = String::from_utf8_lossy(&remaining[..end]);
        if !message.is_empty() {
            events.push(json!({"timestamp":now,"message":message}));
        }
        consumed += end + delimiter;
    }
    Ok((consumed, events))
}

/// Release committed native output on Linux, retaining its last 64 KiB.
/// The supplied checkpoint must already be committed with its captured events.
/// File length and append offsets stay unchanged. Reclamation is best effort:
/// read-only files and filesystems without hole punching still deliver normally.
#[cfg(any(feature = "ec2", feature = "rds", feature = "elasticache"))]
pub fn reclaim_output(path: &std::path::Path, source: &std::fs::Metadata, checkpoint: u64) {
    #[cfg(not(target_os = "linux"))]
    let _ = (path, source, checkpoint);
    #[cfg(target_os = "linux")]
    {
        use nix::fcntl::{FallocateFlags, fallocate};
        use std::os::unix::fs::MetadataExt;
        let end = checkpoint.saturating_sub(65536) & !4095;
        // Leave less than 1 MiB of reclaimable blocks between passes. Subtract
        // the full uncommitted tail so a large backlog does not trigger repeated
        // hole punching over a prefix that has already been released.
        if end < 1024 * 1024
            || source
                .blocks()
                .saturating_mul(512)
                .saturating_sub(source.len().saturating_sub(end))
                < 1024 * 1024
        {
            return;
        }
        let result = (|| -> std::io::Result<()> {
            let file = std::fs::OpenOptions::new().write(true).open(path)?;
            let current = file.metadata()?;
            // Rotation or observed truncation must never release new output
            // using the old writer's delivery checkpoint.
            if current.dev() != source.dev()
                || current.ino() != source.ino()
                || current.len() < checkpoint
            {
                return Ok(());
            }
            fallocate(
                &file,
                FallocateFlags::FALLOC_FL_PUNCH_HOLE | FallocateFlags::FALLOC_FL_KEEP_SIZE,
                0,
                i64::try_from(end).map_err(std::io::Error::other)?,
            )
            .map_err(std::io::Error::from)
        })();
        if let Err(error) = result {
            tracing::debug!(%error, "Native log storage reclamation unavailable");
        }
    }
}

#[cfg(all(
    test,
    target_os = "linux",
    any(feature = "ec2", feature = "rds", feature = "elasticache")
))]
mod tests {
    use super::*;
    use std::os::unix::fs::MetadataExt;
    use std::{fs, io::Write};

    #[test]
    fn reclaim_keeps_pending_bytes_tail_and_append_offsets() {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join(".work")
            .join(uuid::Uuid::new_v4().to_string());
        fs::create_dir_all(&root).unwrap();
        let path = root.join("output.log");
        let original = vec![b'a'; 3 * 1024 * 1024];
        fs::write(&path, &original).unwrap();
        let mut writer = fs::OpenOptions::new().append(true).open(&path).unwrap();
        let source = fs::metadata(&path).unwrap();
        reclaim_output(&path, &source, 2 * 1024 * 1024);
        let after = fs::metadata(&path).unwrap();
        assert_eq!(after.len(), original.len() as u64);
        assert!(after.blocks() * 512 <= 1024 * 1024 + 65536 + 8192);
        let data = fs::read(&path).unwrap();
        let boundary = 2 * 1024 * 1024 - 65536;
        assert!(data[..boundary].iter().all(|byte| *byte == 0));
        assert_eq!(&data[boundary..], &original[boundary..]);
        writer.write_all(b"next-record\n").unwrap();
        assert!(fs::read(&path).unwrap().ends_with(b"next-record\n"));
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn reclaim_ignores_replacement_and_truncation() {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join(".work")
            .join(uuid::Uuid::new_v4().to_string());
        fs::create_dir_all(&root).unwrap();
        let path = root.join("output.log");
        fs::write(&path, vec![b'a'; 2 * 1024 * 1024]).unwrap();
        let source = fs::metadata(&path).unwrap();
        fs::rename(&path, root.join("previous.log")).unwrap();
        let replacement = vec![b'b'; 2 * 1024 * 1024];
        fs::write(&path, &replacement).unwrap();
        reclaim_output(&path, &source, 2 * 1024 * 1024);
        assert_eq!(fs::read(&path).unwrap(), replacement);
        let source = fs::metadata(&path).unwrap();
        fs::OpenOptions::new()
            .write(true)
            .open(&path)
            .unwrap()
            .set_len(1024 * 1024)
            .unwrap();
        reclaim_output(&path, &source, 2 * 1024 * 1024);
        assert_eq!(fs::read(&path).unwrap(), replacement[..1024 * 1024]);
        fs::remove_dir_all(root).unwrap();
    }
}

/// Write output inside the same transaction as its source checkpoint.
/// `discovered` queues a batch for `discovery::deliver_logs`; otherwise use local Logs.
/// The matching `discovery` or `logs` Cargo feature must be enabled.
#[cfg(any(
    feature = "ecs",
    feature = "cloudfront",
    feature = "eks",
    feature = "lambda",
    feature = "ec2",
    feature = "rds",
    all(feature = "kinesis", feature = "s3"),
    feature = "elasticache"
))]
pub fn write(
    db: &rusqlite::Connection,
    ctx: &crate::Context,
    group: &str,
    stream: &str,
    events: &[Value],
    discovered: bool,
) -> Result<(), Error> {
    if events.is_empty() {
        return Ok(());
    }
    if discovered {
        #[cfg(not(feature = "discovery"))]
        return Err(Error::new(
            "ServiceDisabled",
            "Service discovery is not enabled",
        ));
        #[cfg(feature = "discovery")]
        {
            db.execute(
                "INSERT INTO native_log_deliveries(account,region,log_group,log_stream,events) VALUES(?1,?2,?3,?4,?5)",
                rusqlite::params![ctx.account, ctx.region, group, stream, serde_json::to_string(events)?],
            )?;
            return Ok(());
        }
    }
    let _ = (db, ctx, group, stream);
    #[cfg(feature = "logs")]
    {
        // Runtime instrumentation is a service write, independent of the application's role.
        let mut service_ctx = ctx.clone();
        service_ctx.identity = None;
        service_ctx.access_key.clear();
        let ctx = &service_ctx;
        for (action, input) in [
            ("CreateLogGroup", json!({"logGroupName":group})),
            (
                "CreateLogStream",
                json!({"logGroupName":group,"logStreamName":stream}),
            ),
        ] {
            if let Err(error) = crate::logs::dispatch(db, ctx, action, &input)
                && error.code != "ResourceAlreadyExistsException"
            {
                return Err(error);
            }
        }
        crate::logs::dispatch(
            db,
            ctx,
            "PutLogEvents",
            &json!({"logGroupName":group,"logStreamName":stream,"logEvents":events}),
        )?;
        Ok(())
    }
    #[cfg(not(feature = "logs"))]
    Err(Error::new(
        "ServiceDisabled",
        "CloudWatch Logs is not enabled",
    ))
}

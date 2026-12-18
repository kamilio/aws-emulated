use super::*;
use std::io::{self, BufRead, BufReader, Read, Write};

pub(super) fn stage(
    db: &Connection,
    ctx: &Context,
    bucket: &str,
    files: &[(&str, &str, bool)],
    temporary: &Path,
) -> Result<PathBuf, Error> {
    let mut parts = BTreeMap::new();
    let mut archive = None;
    for &(key, name, empty) in files {
        if empty && (name.is_empty() || name.ends_with('/')) {
            continue;
        }
        if name.contains('/') {
            return Err(invalid("Stream parts must be directly under the S3 prefix"));
        }
        // The request prefix may itself include the archive filename.
        let name = key.rsplit('/').next().unwrap();
        let base = name.trim_end_matches(|c: char| c.is_ascii_digit());
        let suffix = &name[base.len()..];
        let base = base.trim_end_matches('.');
        safe_name(base)?;
        if ![".xbstream", ".tar", ".gz", ".tgz"]
            .iter()
            .any(|s| base.ends_with(s))
        {
            return Err(invalid("Expected an xbstream, tar or gzip backup"));
        }
        let index = if suffix.is_empty() {
            0
        } else {
            suffix
                .parse::<usize>()
                .map_err(|_| invalid("Invalid backup part number"))?
        };
        if archive.replace(base).is_some_and(|prev| prev != base)
            || parts.insert(index, key).is_some()
        {
            return Err(invalid("Ambiguous backup parts"));
        }
    }
    if parts.keys().copied().ne(0..parts.len()) {
        return Err(invalid("Missing backup part"));
    }
    let name = archive.ok_or_else(|| invalid("The S3 prefix contains no backup objects"))?;
    let path = temporary.join(name);
    let mut file = fs::File::create_new(&path).map_err(runtime_error)?;
    for key in parts.into_values() {
        let body = crate::s3::source_object(db, ctx, bucket, key, None, usize::MAX)?;
        file.write_all(&body).map_err(runtime_error)?;
    }
    Ok(path)
}

pub(super) fn unpack(path: &Path, root: &Path) -> Result<(), Error> {
    let reader = BufReader::new(fs::File::open(path).map_err(runtime_error)?);
    match path.extension().and_then(|e| e.to_str()) {
        Some("xbstream") => xbstream::unpack(reader, root),
        Some("tar") => untar(reader, root),
        _ => untar(flate2::read::MultiGzDecoder::new(reader), root),
    }
}

fn malformed(_: io::Error) -> Error {
    invalid("Invalid or truncated backup archive")
}

fn untar(mut reader: impl Read, root: &Path) -> Result<(), Error> {
    let mut archive = tar::Archive::new(&mut reader);
    for entry in archive.entries().map_err(malformed)? {
        let mut entry = entry.map_err(malformed)?;
        let name = entry.path().map_err(malformed)?.into_owned();
        let name = name.strip_prefix(".").unwrap_or(&name);
        let ty = entry.header().entry_type();
        if name.as_os_str().is_empty() && ty.is_dir() {
            continue;
        }
        safe_name(
            name.to_str()
                .ok_or_else(|| invalid("Invalid tar path"))?
                .trim_end_matches('/'),
        )?;
        let target = root.join(name);
        if ty.is_dir() {
            private_directory(&target).map_err(runtime_error)?;
        } else if ty.is_file() {
            private_directory(target.parent().unwrap()).map_err(runtime_error)?;
            let mut file = fs::File::create_new(target).map_err(malformed)?;
            let size = entry.size();
            if io::copy(&mut entry, &mut file).map_err(malformed)? != size {
                return Err(invalid("Truncated tar entry"));
            }
        } else {
            return Err(invalid(
                "Only regular files and directories are supported in backup archives",
            ));
        }
    }
    // tar stops at its end marker. Read through the gzip checksum and footer.
    io::copy(&mut reader, &mut io::sink()).map_err(malformed)?;
    Ok(())
}

pub(super) fn normalize(root: &Path) -> Result<(), Error> {
    let mut dirs = vec![root.to_owned()];
    let mut files = Vec::new();
    while let Some(dir) = dirs.pop() {
        for entry in fs::read_dir(&dir).map_err(runtime_error)? {
            let entry = entry.map_err(runtime_error)?;
            if entry.file_type().map_err(runtime_error)?.is_dir() {
                dirs.push(entry.path());
            } else {
                files.push(entry.path());
            }
        }
    }
    // Each XtraBackup worker emits independent frames. An empty tablespace
    // log can have no frames at all.
    for path in &mut files {
        let Some(codec @ ("lz4" | "zst")) = path.extension().and_then(|s| s.to_str()) else {
            continue;
        };
        let output = path.with_extension("");
        let mut file = fs::File::create_new(&output).map_err(malformed)?;
        let mut input = BufReader::new(fs::File::open(&path).map_err(runtime_error)?);
        if codec == "lz4" {
            while !input.fill_buf().map_err(malformed)?.is_empty() {
                let mut decoder = lz4::Decoder::new(&mut input).map_err(malformed)?;
                io::copy(&mut decoder, &mut file).map_err(malformed)?;
                decoder.finish().1.map_err(malformed)?;
            }
        } else if !input.fill_buf().map_err(malformed)?.is_empty() {
            zstd::stream::copy_decode(input, &mut file).map_err(malformed)?;
        }
        fs::remove_file(&path).map_err(runtime_error)?;
        *path = output;
    }
    for path in files {
        let name = path.strip_prefix(root).unwrap().to_str().unwrap();
        if name == "xtrabackup_tablespaces" {
            let manifest: Value =
                serde_json::from_reader(fs::File::open(&path).map_err(runtime_error)?)
                    .map_err(|_| invalid("Invalid XtraBackup tablespace manifest"))?;
            if manifest["external_tablespaces"] != json!([]) {
                return Err(invalid("External tablespaces are not supported"));
            }
            fs::remove_file(&path).map_err(runtime_error)?;
            continue;
        }
        if matches!(name, "auto.cnf" | "mysqld-auto.cnf" | "binlog.index") {
            fs::remove_file(&path).map_err(runtime_error)?;
            continue;
        }
        match path.extension().and_then(|s| s.to_str()) {
            Some("delta") if !path.with_extension("meta").is_file() => {
                return Err(invalid("Missing XtraBackup delta or metadata file"));
            }
            Some("meta") if !path.with_extension("delta").is_file() => {
                return Err(invalid("Missing XtraBackup delta or metadata file"));
            }
            Some("cnf") if name == "backup-my.cnf" => {}
            Some(
                "cnf" | "so" | "dll" | "dylib" | "gz" | "bz2" | "xz" | "qp" | "xbcrypt"
                | "xbstream" | "tar" | "zip" | "isl" | "zst" | "lz4",
            ) => return Err(invalid("Unsupported XtraBackup file")),
            _ if name == "xtrabackup_keys" => {
                return Err(invalid("Encrypted backups are not supported"));
            }
            _ => {}
        }
    }
    Ok(())
}

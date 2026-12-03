use super::*;
use std::io::{Cursor, Read};

pub(super) fn decode(
    db: &Connection,
    ctx: &Context,
    input: &Value,
    package: &str,
    image: Option<&[u8]>,
) -> Result<Vec<u8>, Error> {
    if input
        .get("SourceKMSKeyArn")
        .is_some_and(|value| value != "")
    {
        return Err(Error::unsupported(
            "Lambda deployment encryption with SourceKMSKeyArn",
        ));
    }
    let sources = ["ZipFile", "S3Bucket", "ImageUri"]
        .iter()
        .filter(|key| input.get(**key).is_some())
        .count();
    if sources != 1 {
        return Err(invalid(
            "Specify exactly one deployment source: ZipFile, S3Bucket or ImageUri",
        ));
    }
    if input.get("S3Bucket").is_none()
        && ["S3Key", "S3ObjectVersion"]
            .iter()
            .any(|key| input.get(*key).is_some())
    {
        return Err(invalid("S3Key and S3ObjectVersion require S3Bucket"));
    }
    if package == "Image" {
        let uri = required(input, "ImageUri")?;
        return image
            .map(|bytes| Ok(bytes.to_vec()))
            .unwrap_or_else(|| super::image::resolve(db, ctx, uri));
    }
    if package != "Zip" {
        return Err(invalid("PackageType must be Zip or Image"));
    }
    let code = if input.get("S3Bucket").is_some() {
        let bucket = required(input, "S3Bucket")?;
        let key = required(input, "S3Key")?;
        let version = input
            .get("S3ObjectVersion")
            .map(|_| required(input, "S3ObjectVersion"))
            .transpose()?;
        s3_code(db, ctx, bucket, key, version)?
    } else if input.get("ImageUri").is_some() {
        return Err(invalid("ImageUri requires PackageType Image"));
    } else {
        let encoded = required(input, "ZipFile")?;
        let code = base64::engine::general_purpose::STANDARD
            .decode(encoded)
            .map_err(|_| invalid("ZipFile must be base64 encoded"))?;
        if code.len() > 50 * 1024 * 1024 {
            return Err(invalid(
                "Deployment ZIP exceeds the 50 MiB direct-upload limit",
            ));
        }
        code
    };
    entries(&code, |_, file| copy_entry(file, &mut std::io::sink()))?;
    Ok(code)
}

#[cfg(feature = "s3")]
fn s3_code(
    db: &Connection,
    ctx: &Context,
    bucket: &str,
    key: &str,
    version: Option<&str>,
) -> Result<Vec<u8>, Error> {
    crate::s3::deployment_object(db, ctx, bucket, key, version).map_err(|error| {
        if error.status.is_server_error() {
            error
        } else {
            invalid(&format!(
                "Error occurred while GetObject. S3 Error Code: {}. S3 Error Message: {}",
                error.code, error.message
            ))
        }
    })
}

#[cfg(not(feature = "s3"))]
fn s3_code(
    _: &Connection,
    _: &Context,
    _: &str,
    _: &str,
    _: Option<&str>,
) -> Result<Vec<u8>, Error> {
    Err(Error::unsupported(
        "Lambda S3 deployments require the s3 feature",
    ))
}

// Upload validation, Docker copy and native extraction share the same path,
// size, file-type and checksum checks. Only Docker needs a TAR output buffer.
fn entries(
    code: &[u8],
    mut consume: impl FnMut(
        &std::path::Path,
        &mut zip::read::ZipFile<'_, Cursor<&[u8]>>,
    ) -> Result<(), Error>,
) -> Result<(), Error> {
    let mut zip =
        zip::ZipArchive::new(Cursor::new(code)).map_err(|_| invalid("Invalid deployment ZIP"))?;
    if zip.is_empty() || zip.len() > 100_000 || zip.has_duplicate_names() {
        return Err(invalid("Deployment ZIP must contain 1 to 100000 entries"));
    }
    let mut total = 0u64;
    let mut names = std::collections::BTreeSet::new();
    for index in 0..zip.len() {
        let mut file = zip
            .by_index(index)
            .map_err(|_| invalid("Unable to read deployment ZIP"))?;
        if file.name_raw().starts_with(b"/") {
            return Err(invalid("Absolute deployment ZIP path"));
        }
        let path = file
            .enclosed_name()
            .ok_or_else(|| invalid("Unsafe deployment ZIP path"))?;
        if file
            .name()
            .map_err(|_| invalid("Invalid ZIP filename"))?
            .contains('\\')
            || path.as_os_str().is_empty()
            || !names.insert(path.clone())
        {
            return Err(invalid("Invalid or duplicate deployment ZIP path"));
        }
        let mode = file.unix_mode().unwrap_or(0o644);
        let kind = mode & 0o170000;
        if kind != 0 && kind != 0o100000 && kind != 0o040000 {
            return Err(invalid(
                "Deployment ZIP links and special files are unsupported",
            ));
        }
        total = total
            .checked_add(file.size())
            .ok_or_else(|| invalid("Deployment ZIP is too large"))?;
        if total > 250 * 1024 * 1024 {
            return Err(invalid("Uncompressed deployment exceeds 250 MiB"));
        }
        consume(&path, &mut file)?;
        // TAR stops after the declared size; one final read checks the ZIP CRC
        // and rejects oversized content instead of accepting a truncated file.
        let mut extra = [0u8; 1];
        if file
            .read(&mut extra)
            .map_err(|_| invalid("Corrupt deployment ZIP entry"))?
            != 0
        {
            return Err(invalid("Invalid deployment ZIP entry size"));
        }
    }
    Ok(())
}

fn copy_entry(
    file: &mut zip::read::ZipFile<'_, Cursor<&[u8]>>,
    output: &mut impl std::io::Write,
) -> Result<(), Error> {
    let expected = file.size();
    let written = std::io::copy(&mut file.take(expected + 1), output)
        .map_err(|_| invalid("Unable to read or write deployment ZIP entry"))?;
    if written != expected {
        return Err(invalid("Invalid deployment ZIP entry size"));
    }
    Ok(())
}

pub(super) fn archive(code: &[u8]) -> Result<Vec<u8>, Error> {
    let mut tar = tar::Builder::new(Vec::new());
    entries(code, |path, file| {
        let mut header = tar::Header::new_gnu();
        header.set_uid(0);
        header.set_gid(0);
        header.set_mtime(0);
        if file.is_dir() {
            header.set_entry_type(tar::EntryType::Directory);
            header.set_mode(0o755);
            header.set_size(0);
        } else {
            header.set_entry_type(tar::EntryType::Regular);
            header.set_mode(if file.unix_mode().unwrap_or(0o644) & 0o111 != 0 {
                0o755
            } else {
                0o644
            });
            header.set_size(file.size());
        }
        header.set_cksum();
        if file.is_dir() {
            copy_entry(file, &mut std::io::sink())?;
            tar.append_data(&mut header, path, std::io::empty())
        } else {
            tar.append_data(&mut header, path, file)
        }
        .map_err(|_| invalid("Invalid or corrupt deployment entry"))?;
        Ok(())
    })?;
    tar.into_inner()
        .map_err(|_| Error::internal("Unable to prepare deployment archive"))
}

pub(super) fn extract(code: &[u8], directory: &std::path::Path) -> Result<(), Error> {
    use std::os::unix::fs::PermissionsExt;
    entries(code, |path, file| {
        let path = directory.join(path);
        if file.is_dir() {
            std::fs::create_dir_all(&path).map_err(|e| Error::internal(e.to_string()))?;
            copy_entry(file, &mut std::io::sink())?;
        } else {
            if let Some(parent) = path.parent() {
                std::fs::create_dir_all(parent).map_err(|e| Error::internal(e.to_string()))?;
            }
            let mut output =
                std::fs::File::create(&path).map_err(|e| Error::internal(e.to_string()))?;
            let mode = if file.unix_mode().unwrap_or(0o644) & 0o111 != 0 {
                0o755
            } else {
                0o644
            };
            output
                .set_permissions(std::fs::Permissions::from_mode(mode))
                .map_err(|e| Error::internal(e.to_string()))?;
            copy_entry(file, &mut output)?;
        }
        Ok(())
    })
}

// Archives are validated on upload. Read their declared size again when combining
// previously accepted function and layer artifacts, without expanding their bytes.
pub(super) fn uncompressed_size(code: &[u8]) -> Result<i64, Error> {
    let zip =
        zip::ZipArchive::new(Cursor::new(code)).map_err(|_| invalid("Invalid deployment ZIP"))?;
    let size = zip
        .decompressed_size()
        .filter(|v| *v <= 250 * 1024 * 1024)
        .ok_or_else(|| invalid("Uncompressed deployment exceeds 250 MiB"))?;
    Ok(size as i64)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    #[test]
    fn docker_copy_archive_preserves_content_and_checks_crc() {
        let mut zip = zip::ZipWriter::new(Cursor::new(Vec::new()));
        let options = zip::write::SimpleFileOptions::default()
            .compression_method(zip::CompressionMethod::Stored)
            .unix_permissions(0o755);
        zip.add_directory("bin/", options).unwrap();
        zip.start_file("bin/run", options).unwrap();
        let payload = b"#!/bin/sh\necho streamed-zip\n";
        zip.write_all(payload).unwrap();
        let mut code = zip.finish().unwrap().into_inner();
        let bytes = archive(&code).unwrap();
        let mut tar = tar::Archive::new(Cursor::new(bytes));
        let mut entries = tar.entries().unwrap();
        assert!(
            entries
                .next()
                .unwrap()
                .unwrap()
                .header()
                .entry_type()
                .is_dir()
        );
        let mut file = entries.next().unwrap().unwrap();
        assert_eq!(file.path().unwrap().to_str(), Some("bin/run"));
        assert_eq!(file.header().mode().unwrap(), 0o755);
        let mut contents = Vec::new();
        file.read_to_end(&mut contents).unwrap();
        assert_eq!(contents, payload);
        let offset = code
            .windows(payload.len())
            .position(|v| v == payload)
            .unwrap();
        code[offset] ^= 1;
        assert!(archive(&code).is_err());
    }
}

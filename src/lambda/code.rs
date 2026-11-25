use super::*;
use std::io::{Cursor, Read};

pub(super) fn decode(input: &Value) -> Result<Vec<u8>, Error> {
    if input.get("S3Bucket").is_some() || input.get("ImageUri").is_some() {
        return Err(Error::unsupported(
            "Lambda S3 and container-image deployment sources",
        ));
    }
    let encoded = input["ZipFile"]
        .as_str()
        .ok_or_else(|| invalid("Code.ZipFile is required"))?;
    let code = base64::engine::general_purpose::STANDARD
        .decode(encoded)
        .map_err(|_| invalid("ZipFile must be base64 encoded"))?;
    if code.len() > 50 * 1024 * 1024 {
        return Err(invalid(
            "Deployment ZIP exceeds the 50 MiB direct-upload limit",
        ));
    }
    archive(&code)?;
    Ok(code)
}

// Convert validated ZIP entries into a Docker-copy archive. No deployment path is
// extracted on the host, and neither links nor paths outside /var/task are accepted.
pub(super) fn archive(code: &[u8]) -> Result<Vec<u8>, Error> {
    let mut zip =
        zip::ZipArchive::new(Cursor::new(code)).map_err(|_| invalid("Invalid deployment ZIP"))?;
    if zip.is_empty() || zip.len() > 100_000 || zip.has_duplicate_names() {
        return Err(invalid("Deployment ZIP must contain 1 to 100000 entries"));
    }
    let mut tar = tar::Builder::new(Vec::new());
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
        let mut header = tar::Header::new_gnu();
        header.set_uid(0);
        header.set_gid(0);
        header.set_mtime(0);
        if file.is_dir() {
            header.set_entry_type(tar::EntryType::Directory);
            header.set_mode(0o755);
            header.set_size(0);
            header.set_cksum();
            tar.append_data(&mut header, &path, std::io::empty())
                .map_err(|_| invalid("Invalid deployment path"))?;
        } else {
            let mut data = Vec::new();
            let expected = file.size();
            (&mut file)
                .take(expected + 1)
                .read_to_end(&mut data)
                .map_err(|_| invalid("Corrupt deployment ZIP entry"))?;
            if data.len() as u64 != expected {
                return Err(invalid("Invalid deployment ZIP entry size"));
            }
            header.set_entry_type(tar::EntryType::Regular);
            header.set_mode(if mode & 0o111 != 0 { 0o755 } else { 0o644 });
            header.set_size(data.len() as u64);
            header.set_cksum();
            tar.append_data(&mut header, path, data.as_slice())
                .map_err(|_| invalid("Invalid deployment path"))?;
        }
    }
    tar.into_inner()
        .map_err(|_| Error::internal("Unable to prepare deployment archive"))
}

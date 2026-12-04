//! Apply verified OCI layers to QEMU's mapped-xattr filesystem without host symlinks.
use super::*;
use nix::libc;
use std::{
    collections::{BTreeMap, VecDeque},
    ffi::{CString, OsString},
    fs::{self, File},
    io::{Read, Seek, SeekFrom, Write},
    os::unix::{
        ffi::{OsStrExt, OsStringExt},
        fs::{DirBuilderExt, OpenOptionsExt},
    },
    path::{Component, Path, PathBuf},
    time::{Duration, UNIX_EPOCH},
};

const MAX_IMAGE_BYTES: u64 = 10 * 1024 * 1024 * 1024;
fn io(error: std::io::Error) -> Error {
    Error::internal(format!("Native image filesystem: {error}"))
}
fn attribute(path: &Path, name: &std::ffi::CStr, bytes: &[u8]) -> Result<(), Error> {
    let path =
        CString::new(path.as_os_str().as_bytes()).map_err(|_| invalid("NUL in image path"))?;
    if unsafe {
        libc::setxattr(
            path.as_ptr(),
            name.as_ptr(),
            bytes.as_ptr().cast(),
            bytes.len(),
            0,
        )
    } != 0
    {
        return Err(io(std::io::Error::last_os_error()));
    }
    Ok(())
}
fn mode(path: &Path) -> Result<Option<u32>, Error> {
    match fs::symlink_metadata(path) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(io(e)),
        Ok(v) if v.is_symlink() => return Err(invalid("Host symlink in native image filesystem")),
        _ => (),
    }
    let name =
        CString::new(path.as_os_str().as_bytes()).map_err(|_| invalid("NUL in image path"))?;
    let mut bytes = [0; 4];
    if unsafe {
        libc::getxattr(
            name.as_ptr(),
            c"user.virtfs.mode".as_ptr(),
            bytes.as_mut_ptr().cast(),
            bytes.len(),
        )
    } != 4
    {
        return Err(invalid("Missing native image file metadata"));
    }
    Ok(Some(u32::from_le_bytes(bytes)))
}
fn metadata(path: &Path, uid: u32, gid: u32, mode: u32) -> Result<(), Error> {
    attribute(path, c"user.virtfs.uid", &uid.to_le_bytes())?;
    attribute(path, c"user.virtfs.gid", &gid.to_le_bytes())?;
    attribute(path, c"user.virtfs.mode", &mode.to_le_bytes())
}
fn directory(path: &Path) -> Result<(), Error> {
    fs::DirBuilder::new().mode(0o700).create(path).map_err(io)?;
    metadata(path, 0, 0, libc::S_IFDIR | 0o755)
}
fn remove(path: &Path) -> Result<(), Error> {
    match fs::symlink_metadata(path) {
        Ok(v) if v.is_dir() => fs::remove_dir_all(path).map_err(io),
        Ok(_) => fs::remove_file(path).map_err(io),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(io(e)),
    }
}
fn entry_path(path: &Path) -> Result<PathBuf, Error> {
    if path.components().any(|c| {
        matches!(
            c,
            Component::ParentDir | Component::RootDir | Component::Prefix(_)
        )
    }) {
        return Err(invalid("Image layer path escapes its root"));
    }
    Ok(path
        .components()
        .filter(|c| !matches!(c, Component::CurDir))
        .collect())
}
// Only guest symlinks are followed. They are ordinary host files, so neither
// absolute targets nor '..' can send a host filesystem operation outside root.
fn resolve(root: &Path, path: &Path, follow_final: bool, parents: bool) -> Result<PathBuf, Error> {
    let mut queue: VecDeque<OsString> = path
        .as_os_str()
        .as_bytes()
        .split(|v| *v == b'/')
        .map(|v| OsString::from_vec(v.to_vec()))
        .collect();
    let mut resolved = PathBuf::new();
    let mut links = 0;
    while let Some(name) = queue.pop_front() {
        if name.is_empty() || name == "." {
            continue;
        }
        if name == ".." {
            resolved.pop();
            continue;
        }
        let target = root.join(&resolved).join(&name);
        let last = queue.is_empty();
        if last && !follow_final {
            return Ok(target);
        }
        match mode(&target)? {
            Some(m) if m & libc::S_IFMT == libc::S_IFLNK => {
                links += 1;
                if links > 40 {
                    return Err(invalid("Too many image symbolic links"));
                }
                let link = fs::read(&target).map_err(io)?;
                if link.is_empty() || link.contains(&0) {
                    return Err(invalid("Invalid image symbolic link"));
                }
                if link.starts_with(b"/") {
                    resolved.clear();
                }
                for part in link.split(|v| *v == b'/').rev() {
                    queue.push_front(OsString::from_vec(part.to_vec()));
                }
            }
            Some(m) if !last && m & libc::S_IFMT != libc::S_IFDIR => {
                return Err(invalid("Image path parent is not a directory"));
            }
            None if !last && parents => {
                directory(&target)?;
                resolved.push(name);
            }
            None if !last => return Err(invalid("Image path parent is missing")),
            _ => resolved.push(name),
        }
    }
    Ok(root.join(resolved))
}
fn timestamp(path: &Path, seconds: u64) -> Result<(), Error> {
    let time = UNIX_EPOCH
        .checked_add(Duration::from_secs(seconds))
        .ok_or_else(|| invalid("Invalid image file timestamp"))?;
    File::open(path)
        .map_err(io)?
        .set_times(fs::FileTimes::new().set_modified(time))
        .map_err(io)
}
fn whiteout(path: &Path) -> bool {
    path.file_name()
        .is_some_and(|v| v.as_bytes().starts_with(b".wh."))
}

fn apply(root: &Path, layer: &Path) -> Result<(), Error> {
    // OCI whiteouts remove lower-layer contents, regardless of tar entry order.
    for entry in tar::Archive::new(File::open(layer).map_err(io)?)
        .entries()
        .map_err(io)?
    {
        let entry = entry.map_err(io)?;
        let path = entry_path(&entry.path().map_err(io)?)?;
        if !whiteout(&path) {
            continue;
        }
        let parent = resolve(root, path.parent().unwrap_or(Path::new("")), true, true)?;
        if mode(&parent)?.is_none() {
            directory(&parent)?;
        }
        let name = path.file_name().expect("whiteout name").as_bytes();
        if name == b".wh..wh..opq" {
            for entry in fs::read_dir(&parent).map_err(io)? {
                remove(&entry.map_err(io)?.path())?;
            }
        } else {
            let name = &name[4..];
            if name.is_empty() || name == b"." || name == b".." {
                return Err(invalid("Invalid image whiteout"));
            }
            remove(&parent.join(OsString::from_vec(name.to_vec())))?;
        }
    }
    let mut links = BTreeMap::new();
    let mut directories = BTreeMap::new();
    for entry in tar::Archive::new(File::open(layer).map_err(io)?)
        .entries()
        .map_err(io)?
    {
        let mut entry = entry.map_err(io)?;
        let path = entry_path(&entry.path().map_err(io)?)?;
        if whiteout(&path) {
            continue;
        }
        let target = resolve(root, &path, false, true)?;
        let header = entry.header().clone();
        let kind = header.entry_type();
        if target == root && !kind.is_dir() {
            return Err(invalid("Image root must be a directory"));
        }
        links.remove(&target);
        directories.remove(&target);
        if kind.is_hard_link() {
            let source = entry
                .link_name()
                .map_err(io)?
                .ok_or_else(|| invalid("Missing image hardlink target"))?;
            let source = entry_path(&source)?;
            remove(&target)?;
            let source = resolve(root, &source, false, true)?;
            if mode(&source)?.is_some() {
                fs::hard_link(source, &target).map_err(io)?;
            } else {
                links.insert(target, source);
            }
            continue;
        }
        let file_type = if kind.is_dir() {
            libc::S_IFDIR
        } else if kind.is_file() {
            libc::S_IFREG
        } else if kind.is_symlink() {
            libc::S_IFLNK
        } else if kind.is_fifo() {
            libc::S_IFIFO
        } else if kind.is_character_special() {
            libc::S_IFCHR
        } else if kind.is_block_special() {
            libc::S_IFBLK
        } else {
            return Err(invalid("Unsupported image tar entry type"));
        };
        if kind.is_dir() {
            if mode(&target)?.is_none_or(|m| m & libc::S_IFMT != libc::S_IFDIR) {
                remove(&target)?;
                directory(&target)?;
            }
        } else {
            remove(&target)?;
            let mut output = fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(&target)
                .map_err(io)?;
            if kind.is_file() {
                std::io::copy(&mut entry, &mut output).map_err(io)?;
            } else if kind.is_symlink() {
                let link = entry
                    .link_name_bytes()
                    .ok_or_else(|| invalid("Missing image symbolic link target"))?;
                if link.is_empty() || link.contains(&0) {
                    return Err(invalid("Invalid image symbolic link"));
                }
                output.write_all(&link).map_err(io)?;
            }
        }
        let uid =
            u32::try_from(header.uid().map_err(io)?).map_err(|_| invalid("Invalid image uid"))?;
        let gid =
            u32::try_from(header.gid().map_err(io)?).map_err(|_| invalid("Invalid image gid"))?;
        metadata(
            &target,
            uid,
            gid,
            file_type | (header.mode().map_err(io)? & 0o7777),
        )?;
        if kind.is_character_special() || kind.is_block_special() {
            let major = header.device_major().map_err(io)?.unwrap_or(0);
            let minor = header.device_minor().map_err(io)?.unwrap_or(0);
            attribute(
                &target,
                c"user.virtfs.rdev",
                &(libc::makedev(major, minor) as u64).to_le_bytes(),
            )?;
        }
        let time = header.mtime().map_err(io)?;
        if kind.is_dir() {
            directories.insert(target, time);
        } else {
            timestamp(&target, time)?;
        }
    }
    while !links.is_empty() {
        let mut next = BTreeMap::new();
        let mut progress = false;
        for (target, source) in links {
            if mode(&source)?.is_some() {
                fs::hard_link(source, target).map_err(io)?;
                progress = true;
            } else {
                next.insert(target, source);
            }
        }
        if !progress {
            return Err(invalid("Image hardlink target is missing"));
        }
        links = next;
    }
    for (path, time) in directories {
        if mode(&path)?.is_some_and(|m| m & libc::S_IFMT == libc::S_IFDIR) {
            timestamp(&path, time)?;
        }
    }
    Ok(())
}

struct Layer(PathBuf);
impl Drop for Layer {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}
fn inflate(
    mut source: impl Read,
    layer: &Path,
    expected: &str,
    remaining: &mut u64,
) -> Result<(), Error> {
    let mut output = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(layer)
        .map_err(io)?;
    let mut hash = Sha256::new();
    let mut buffer = [0; 64 * 1024];
    loop {
        let n = source.read(&mut buffer).map_err(io)?;
        if n == 0 {
            break;
        }
        *remaining = remaining
            .checked_sub(n as u64)
            .ok_or_else(|| invalid("Uncompressed image exceeds 10 GiB"))?;
        output.write_all(&buffer[..n]).map_err(io)?;
        hash.update(&buffer[..n]);
    }
    if format!("sha256:{:x}", hash.finalize()) != expected {
        return Err(invalid("Image uncompressed layer digest mismatch"));
    }
    Ok(())
}

/// The archive is produced by the common digest-checked ECR transfer path.
/// The caller owns the new root and removes it on failure or cancellation.
pub(crate) fn unpack(archive: &Path, image: &Value, root: &Path) -> Result<(), Error> {
    let mut entries = BTreeMap::new();
    for entry in tar::Archive::new(File::open(archive).map_err(io)?)
        .entries()
        .map_err(io)?
    {
        let entry = entry.map_err(io)?;
        let path = entry.path().map_err(io)?.into_owned();
        if entries
            .insert(path, (entry.raw_file_position(), entry.size()))
            .is_some()
        {
            return Err(invalid("Duplicate image archive entry"));
        }
    }
    let manifest: Value = serde_json::from_str(required(image, "Manifest")?)?;
    let name = |value: &str| {
        PathBuf::from(format!(
            "blobs/sha256/{}",
            value.trim_start_matches("sha256:")
        ))
    };
    let location = |digest: &str| {
        entries
            .get(&name(digest))
            .copied()
            .ok_or_else(|| invalid("Missing image archive blob"))
    };
    let (offset, size) = location(&digest(&manifest["config"], "digest")?)?;
    if size > 4 * 1024 * 1024 {
        return Err(invalid("Image configuration exceeds 4 MiB"));
    }
    let mut source = File::open(archive).map_err(io)?;
    source.seek(SeekFrom::Start(offset)).map_err(io)?;
    let config: Value = serde_json::from_reader((&mut source).take(size))
        .map_err(|_| invalid("Invalid image configuration"))?;
    if config != image["ImageConfiguration"] {
        return Err(invalid("Image configuration changed since deployment"));
    }
    let layers = manifest["layers"]
        .as_array()
        .ok_or_else(|| invalid("Missing image layers"))?;
    let ids = config["rootfs"]["diff_ids"]
        .as_array()
        .filter(|ids| ids.len() == layers.len())
        .ok_or_else(|| invalid("Image root filesystem does not match its layers"))?;
    directory(root)?;
    let mut remaining = MAX_IMAGE_BYTES;
    for (descriptor, expected) in layers.iter().zip(ids) {
        let (offset, size) = location(&digest(descriptor, "digest")?)?;
        source.seek(SeekFrom::Start(offset)).map_err(io)?;
        let layer = Layer(root.with_extension("layer"));
        let bytes = (&mut source).take(size);
        let expected = expected
            .as_str()
            .ok_or_else(|| invalid("Invalid image layer diff_id"))?;
        match descriptor["mediaType"].as_str() {
            Some(
                "application/vnd.docker.image.rootfs.diff.tar.gzip"
                | "application/vnd.oci.image.layer.v1.tar+gzip",
            ) => inflate(
                flate2::read::MultiGzDecoder::new(bytes),
                &layer.0,
                expected,
                &mut remaining,
            )?,
            Some("application/vnd.oci.image.layer.v1.tar") => {
                inflate(bytes, &layer.0, expected, &mut remaining)?
            }
            _ => return Err(invalid("Unsupported native image layer media type")),
        }
        apply(root, &layer.0)?;
    }
    // Mountpoints are resolved inside the image, including images with /var -> /tmp
    // or /etc/resolv.conf symlinks. A file occupying a directory is a bad image.
    for path in ["tmp", "proc", "sys", "dev", "etc"] {
        let target = resolve(root, Path::new(path), true, true)?;
        match mode(&target)? {
            None => directory(&target)?,
            Some(m) if m & libc::S_IFMT == libc::S_IFDIR => (),
            _ => return Err(invalid("Image mountpoint is not a directory")),
        }
    }
    let dns = resolve(root, Path::new("etc/resolv.conf"), true, true)?;
    if mode(&dns)?.is_none() {
        fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&dns)
            .map_err(io)?;
        metadata(&dns, 0, 0, libc::S_IFREG | 0o644)?;
    } else if mode(&dns)?.is_none_or(|m| m & libc::S_IFMT != libc::S_IFREG) {
        return Err(invalid("Image DNS configuration is not a file"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::MetadataExt;
    struct Workspace(PathBuf);
    impl Workspace {
        fn new() -> Self {
            let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                .join(".work")
                .join(format!("image-filesystem-{}", uuid::Uuid::new_v4()));
            fs::create_dir_all(&path).unwrap();
            Self(path)
        }
        fn layer(&self, name: &str, entries: &[(&str, u8, &str)]) -> PathBuf {
            let path = self.0.join(name);
            let mut tar = tar::Builder::new(File::create(&path).unwrap());
            for (name, kind, value) in entries {
                let mut header = tar::Header::new_gnu();
                header.set_entry_type(tar::EntryType::new(*kind));
                header.set_mode(if *kind == b'5' { 0o755 } else { 0o640 });
                header.set_uid(123);
                header.set_gid(456);
                header.set_mtime(1700000000);
                let bytes = if *kind == b'0' { value.as_bytes() } else { b"" };
                header.set_size(bytes.len() as u64);
                if *kind == b'1' || *kind == b'2' {
                    header.set_link_name(value).unwrap();
                }
                header.set_cksum();
                tar.append_data(&mut header, name, bytes).unwrap();
            }
            tar.finish().unwrap();
            path
        }
    }
    impl Drop for Workspace {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
    #[test]
    fn layers_preserve_links_and_apply_whiteouts_before_new_files() {
        let work = Workspace::new();
        let root = work.0.join("root");
        directory(&root).unwrap();
        let lower = work.layer(
            "lower.tar",
            &[
                ("var", b'5', ""),
                ("var/old", b'0', "remove"),
                ("var/keep", b'0', "old"),
                ("deleted", b'0', "gone"),
                ("bin", b'2', "/usr/bin"),
                ("usr", b'5', ""),
                ("usr/bin", b'5', ""),
            ],
        );
        apply(&root, &lower).unwrap();
        let upper = work.layer(
            "upper.tar",
            &[
                ("var/new", b'0', "new"),
                ("var/.wh..wh..opq", b'0', ""),
                (".wh.deleted", b'0', ""),
                ("bin/app", b'0', "executable"),
                ("linked", b'1', "usr/bin/app"),
                ("forward", b'1', "later"),
                ("later", b'0', "future"),
                ("replaced", b'1', "never"),
                ("replaced", b'0', "replacement"),
            ],
        );
        apply(&root, &upper).unwrap();
        assert!(!root.join("var/old").exists());
        assert!(!root.join("var/keep").exists());
        assert!(!root.join("deleted").exists());
        assert_eq!(fs::read(root.join("var/new")).unwrap(), b"new");
        assert_eq!(fs::read(root.join("bin")).unwrap(), b"/usr/bin");
        assert!(!fs::symlink_metadata(root.join("bin")).unwrap().is_symlink());
        assert_eq!(
            fs::metadata(root.join("linked")).unwrap().ino(),
            fs::metadata(root.join("usr/bin/app")).unwrap().ino()
        );
        assert_eq!(fs::read(root.join("forward")).unwrap(), b"future");
        assert_eq!(fs::read(root.join("replaced")).unwrap(), b"replacement");
        let changed = work.layer("changed.tar", &[("usr/bin/app", b'0', "changed")]);
        apply(&root, &changed).unwrap();
        assert_eq!(fs::read(root.join("linked")).unwrap(), b"executable");
        assert_eq!(fs::read(root.join("usr/bin/app")).unwrap(), b"changed");
        assert_eq!(
            mode(&root.join("usr/bin/app")).unwrap(),
            Some(libc::S_IFREG | 0o640)
        );
        assert_eq!(
            fs::metadata(root.join("usr/bin/app")).unwrap().mtime(),
            1700000000
        );
    }
    #[test]
    fn image_symlinks_stay_inside_root_and_cycles_fail() {
        let work = Workspace::new();
        let root = work.0.join("root");
        directory(&root).unwrap();
        fs::write(work.0.join("outside"), "host").unwrap();
        let layer = work.layer(
            "paths.tar",
            &[
                ("escape", b'2', "../../.."),
                ("escape/outside", b'0', "guest"),
                ("absolute", b'2', "/nested"),
                ("absolute/data", b'0', "nested"),
            ],
        );
        apply(&root, &layer).unwrap();
        assert_eq!(fs::read(work.0.join("outside")).unwrap(), b"host");
        assert_eq!(fs::read(root.join("outside")).unwrap(), b"guest");
        assert_eq!(fs::read(root.join("nested/data")).unwrap(), b"nested");
        let layer = work.layer(
            "cycle.tar",
            &[("cycle", b'2', "cycle"), ("cycle/file", b'0', "no")],
        );
        assert!(
            apply(&root, &layer)
                .unwrap_err()
                .message
                .contains("Too many")
        );
        // A hostile host symlink is never treated as mapped guest metadata.
        std::os::unix::fs::symlink(&work.0, root.join("host-link")).unwrap();
        assert!(resolve(&root, Path::new("host-link/outside"), true, false).is_err());
    }
    #[test]
    fn traversal_and_invalid_whiteouts_are_rejected() {
        let work = Workspace::new();
        let root = work.0.join("root");
        directory(&root).unwrap();
        let layer = work.layer("bad.tar", &[("ordinary", b'0', "no")]);
        let mut bytes = fs::read(&layer).unwrap();
        bytes[..100].fill(0);
        bytes[..10].copy_from_slice(b"../outside");
        let header = tar::Header::from_byte_slice(&bytes[..512]);
        let mut header = header.clone();
        header.set_cksum();
        bytes[..512].copy_from_slice(header.as_bytes());
        fs::write(&layer, bytes).unwrap();
        assert!(
            apply(&root, &layer)
                .unwrap_err()
                .message
                .contains("escapes")
        );
        assert!(!work.0.join("outside").exists());
        let layer = work.layer("whiteout.tar", &[(".wh...", b'0', "")]);
        assert!(
            apply(&root, &layer)
                .unwrap_err()
                .message
                .contains("whiteout")
        );
    }
    #[test]
    fn uncompressed_digest_and_size_are_checked_before_application() {
        let work = Workspace::new();
        let expected = format!("sha256:{:x}", Sha256::digest(b"data"));
        let mut remaining = 4;
        inflate(&b"data"[..], &work.0.join("ok"), &expected, &mut remaining).unwrap();
        assert_eq!(remaining, 0);
        assert!(
            inflate(&b"wrong"[..], &work.0.join("digest"), &expected, &mut 1024)
                .unwrap_err()
                .message
                .contains("digest")
        );
        assert!(
            inflate(&b"large"[..], &work.0.join("size"), &expected, &mut 4)
                .unwrap_err()
                .message
                .contains("exceeds")
        );
    }
    #[test]
    fn archive_config_gzip_and_repeated_layers_produce_a_mountable_tree() {
        let work = Workspace::new();
        let raw = fs::read(work.layer(
            "input.tar",
            &[
                ("etc", b'5', ""),
                ("etc/resolv.conf", b'2', "/run/dns"),
                ("value", b'0', "data"),
            ],
        ))
        .unwrap();
        let mut compressed =
            flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        compressed.write_all(&raw).unwrap();
        let compressed = compressed.finish().unwrap();
        let layer_digest = format!("sha256:{:x}", Sha256::digest(&compressed));
        let diff_id = format!("sha256:{:x}", Sha256::digest(&raw));
        let config = json!({"rootfs":{"type":"layers","diff_ids":[diff_id,diff_id]}});
        let config_bytes = serde_json::to_vec(&config).unwrap();
        let config_digest = format!("sha256:{:x}", Sha256::digest(&config_bytes));
        let descriptor = json!({"digest":layer_digest,"mediaType":"application/vnd.oci.image.layer.v1.tar+gzip"});
        let image = json!({"Manifest":json!({"config":{"digest":config_digest},"layers":[descriptor,descriptor]}).to_string(),"ImageConfiguration":config});
        let path = work.0.join("archive.tar");
        let mut tar = tar::Builder::new(File::create(&path).unwrap());
        for (digest, bytes) in [
            (&config_digest, &config_bytes),
            (&layer_digest, &compressed),
        ] {
            let mut header = tar::Header::new_gnu();
            header.set_size(bytes.len() as u64);
            header.set_mode(0o644);
            header.set_cksum();
            tar.append_data(
                &mut header,
                format!("blobs/sha256/{}", &digest[7..]),
                &bytes[..],
            )
            .unwrap();
        }
        tar.finish().unwrap();
        drop(tar);
        let root = work.0.join("root");
        unpack(&path, &image, &root).unwrap();
        assert_eq!(fs::read(root.join("value")).unwrap(), b"data");
        assert_eq!(
            mode(&root.join("run/dns")).unwrap(),
            Some(libc::S_IFREG | 0o644)
        );
        assert!(!root.with_extension("layer").exists());
        let mut changed = image.clone();
        changed["ImageConfiguration"]["config"] = json!({"Env":["BAD=true"]});
        assert!(
            unpack(&path, &changed, &work.0.join("changed"))
                .unwrap_err()
                .message
                .contains("changed since deployment")
        );
    }
}

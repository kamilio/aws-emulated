//! Share equal ranges of consecutive verified native backups. The kernel compares
//! bytes before sharing them and preserves independent copy-on-write files.
use super::*;

pub(super) async fn compact(previous: PathBuf, current: PathBuf) {
    #[cfg(target_os = "linux")]
    if let Err(error) = tokio::task::spawn_blocking(move || {
        // Unsupported filesystems simply retain the complete native capture.
        if let Err(error) = linux::tree(&previous.join("backup"), &current.join("backup")) {
            tracing::debug!(%error, "Snapshot extent sharing unavailable");
        }
    })
    .await
    {
        tracing::warn!(%error, "Snapshot space reclamation interrupted");
    }
    #[cfg(not(target_os = "linux"))]
    let _ = (previous, current);
}

#[cfg(target_os = "linux")]
mod linux {
    use nix::libc;
    use std::{fs, io, os::fd::AsRawFd, path::Path};

    // linux/fs.h file_dedupe_range followed by one file_dedupe_range_info.
    // FIDEDUPERANGE encodes only the header size in its request number.
    #[repr(C)]
    struct Header {
        offset: u64,
        length: u64,
        count: u16,
        reserved: u16,
        reserved2: u32,
    }
    #[repr(C)]
    struct Request {
        header: Header,
        dest_fd: i64,
        dest_offset: u64,
        bytes_deduped: u64,
        status: i32,
        reserved: u32,
    }

    pub(super) fn tree(previous: &Path, current: &Path) -> io::Result<()> {
        for item in fs::read_dir(current)? {
            let item = item?;
            let prior = previous.join(item.file_name());
            let Ok(old) = prior.symlink_metadata() else {
                continue;
            };
            let kind = item.file_type()?;
            if kind.is_dir() && old.is_dir() {
                tree(&prior, &item.path())?;
            } else if kind.is_file() && old.is_file() {
                let length = old.len().min(item.metadata()?.len()) / 4096 * 4096;
                if length == 0 {
                    continue;
                }
                let source = fs::File::open(prior)?;
                let dest = fs::OpenOptions::new().write(true).open(item.path())?;
                // Bound the amount a single changed page prevents us from sharing.
                const RANGE: usize = 128 * 1024;
                for offset in (0..length).step_by(RANGE) {
                    let mut request = Request {
                        header: Header {
                            offset,
                            length: (length - offset).min(RANGE as u64),
                            count: 1,
                            reserved: 0,
                            reserved2: 0,
                        },
                        dest_fd: dest.as_raw_fd().into(),
                        dest_offset: offset,
                        bytes_deduped: 0,
                        status: 0,
                        reserved: 0,
                    };
                    // SAFETY: both descriptors remain open and the writable C-layout
                    // buffer contains exactly the one destination declared in count.
                    let rc = unsafe {
                        libc::ioctl(
                            source.as_raw_fd(),
                            libc::_IOWR::<Header>(0x94, 54),
                            &mut request,
                        )
                    };
                    if rc < 0 {
                        return Err(io::Error::last_os_error());
                    }
                    if request.status < 0 {
                        return Err(io::Error::from_raw_os_error(-request.status));
                    }
                }
            }
        }
        Ok(())
    }
}

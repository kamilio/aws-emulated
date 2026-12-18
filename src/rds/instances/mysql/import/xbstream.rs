use super::*;
use std::io::{BufRead, BufReader, Read, Write};

pub(super) fn unpack(input: impl Read, root: &Path) -> Result<(), Error> {
    let mut input = BufReader::new(input);
    // A closed file stays in the map so later chunks cannot recreate it.
    let mut files: BTreeMap<String, Option<u64>> = BTreeMap::new();
    let crc = crc::Crc::<u32>::new(&crc::CRC_32_ISO_HDLC);
    let mut buffer = [0u8; 65536];
    while !input.fill_buf().map_err(runtime_error)?.is_empty() {
        let mut header = [0u8; 14];
        input
            .read_exact(&mut header)
            .map_err(|_| invalid("Truncated xbstream header"))?;
        if &header[..8] != b"XBSTCK01" || header[8] != 0 {
            return Err(invalid("Unsupported xbstream format or flags"));
        }
        let kind = header[9];
        if !matches!(kind, b'P' | b'E') {
            return Err(invalid("Unsupported xbstream chunk type"));
        }
        let length = u32::from_le_bytes(header[10..14].try_into().unwrap()) as usize;
        // Percona's reader requires pathlen < FN_REFLEN (512).
        if length == 0 || length >= 512 {
            return Err(invalid("Invalid xbstream path length"));
        }
        let mut name = vec![0u8; length];
        input
            .read_exact(&mut name)
            .map_err(|_| invalid("Truncated xbstream path"))?;
        let name = String::from_utf8(name).map_err(|_| invalid("Invalid xbstream path"))?;
        let name = if let Some(relative) = name.strip_prefix("./") {
            relative.to_owned()
        } else {
            name
        };
        safe_name(&name)?;
        let previous = files.get(&name).copied();
        if previous == Some(None) {
            return Err(invalid("Xbstream chunk follows file EOF"));
        }

        let (length, checksum) = if kind == b'P' {
            let mut payload = [0u8; 20];
            input
                .read_exact(&mut payload)
                .map_err(|_| invalid("Truncated xbstream payload header"))?;
            let length = u64::from_le_bytes(payload[..8].try_into().unwrap());
            let offset = u64::from_le_bytes(payload[8..16].try_into().unwrap());
            let checksum = u32::from_le_bytes(payload[16..20].try_into().unwrap());
            if offset != previous.flatten().unwrap_or(0) || offset.checked_add(length).is_none() {
                return Err(invalid("Invalid xbstream payload offset"));
            }
            (length, checksum)
        } else {
            (0, 0)
        };

        // EOF alone represents an empty file. Only files created by this
        // reader may be opened again for subsequent payload chunks.
        if kind == b'P' || previous.is_none() {
            let path = root.join(&name);
            private_directory(path.parent().unwrap()).map_err(runtime_error)?;
            let mut options = OpenOptions::new();
            options.append(true).create_new(previous.is_none());
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                options.mode(0o600);
            }
            let mut file = options.open(path).map_err(runtime_error)?;
            let mut digest = crc.digest();
            let mut remaining = length;
            while remaining != 0 {
                let count = remaining.min(buffer.len() as u64) as usize;
                input
                    .read_exact(&mut buffer[..count])
                    .map_err(|_| invalid("Truncated xbstream payload"))?;
                digest.update(&buffer[..count]);
                file.write_all(&buffer[..count]).map_err(runtime_error)?;
                remaining -= count as u64;
            }
            if kind == b'P' && digest.finalize() != checksum {
                return Err(invalid("Invalid xbstream payload checksum"));
            }
        }
        files.insert(
            name,
            (kind == b'P').then(|| previous.flatten().unwrap_or(0) + length),
        );
    }
    if files.is_empty() || files.values().any(Option::is_some) {
        return Err(invalid("Xbstream is empty or missing file EOF"));
    }
    Ok(())
}

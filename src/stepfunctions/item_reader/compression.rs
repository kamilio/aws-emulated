//! Bound both expanded bytes and the Zstandard decoder's window.
use super::{failed, MAX_OBJECT};
use crate::Error;
use std::{borrow::Cow, io::Read};

pub(super) fn decode(bytes: &[u8]) -> Result<Cow<'_, [u8]>, Error> {
    if bytes.starts_with(&[0x1f, 0x8b]) {
        return bounded(flate2::read::MultiGzDecoder::new(bytes), "GZIP").map(Cow::Owned);
    }
    let zstd = bytes.starts_with(&[0x28, 0xb5, 0x2f, 0xfd])
        || bytes.get(..4).is_some_and(|magic| {
            (0x50..=0x5f).contains(&magic[0]) && magic[1..] == [0x2a, 0x4d, 0x18]
        });
    if zstd {
        let mut decoder = zstd::stream::read::Decoder::new(bytes)
            .map_err(|error| failed(format!("Invalid ZSTD ItemReader input: {error}")))?;
        decoder
            .window_log_max(MAX_OBJECT.ilog2())
            .map_err(|error| failed(format!("Invalid ZSTD ItemReader window: {error}")))?;
        return bounded(decoder, "ZSTD").map(Cow::Owned);
    }
    Ok(Cow::Borrowed(bytes))
}

fn bounded(reader: impl Read, format: &str) -> Result<Vec<u8>, Error> {
    let mut decoded = Vec::new();
    reader
        .take(MAX_OBJECT as u64 + 1)
        .read_to_end(&mut decoded)
        .map_err(|error| failed(format!("Invalid {format} ItemReader input: {error}")))?;
    if decoded.len() > MAX_OBJECT {
        return Err(failed("Local ItemReader expanded input exceeds 16 MiB"));
    }
    Ok(decoded)
}

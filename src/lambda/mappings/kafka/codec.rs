use bytes::{Buf, Bytes};
use kafka_protocol::records::Compression;
use std::io::{self, Read};

const SNAPPY: &[u8; 16] = b"\x82SNAPPY\0\0\0\0\x01\0\0\0\x01";
fn oversized() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "Expanded record batch exceeds 128 MiB",
    )
}
fn invalid(error: impl std::fmt::Display) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, error.to_string())
}
fn reserve(output: &mut Vec<u8>, length: usize, limit: usize) -> io::Result<()> {
    let required = output
        .len()
        .checked_add(length)
        .filter(|n| *n <= limit)
        .ok_or_else(oversized)?;
    if required > output.capacity() {
        let capacity = required.next_power_of_two().min(limit);
        output
            .try_reserve_exact(capacity - output.len())
            .map_err(invalid)?;
    }
    Ok(())
}
fn read(reader: &mut impl Read, limit: usize) -> io::Result<Bytes> {
    let mut output = Vec::new();
    let mut buffer = [0_u8; 64 * 1024];
    loop {
        // Probe one byte beyond the limit without extending the output allocation.
        let remaining = buffer.len().min(limit - output.len() + 1);
        let length = reader.read(&mut buffer[..remaining])?;
        if length == 0 {
            return Ok(output.into());
        }
        reserve(&mut output, length, limit)?;
        output.extend_from_slice(&buffer[..length]);
    }
}
fn snappy_block(block: &[u8], output: &mut Vec<u8>, limit: usize) -> io::Result<()> {
    // Snappy declares its expanded size before its literals/copies. Check it before
    // allocating, including the sum of all blocks in an Xerial stream.
    let length = snap::raw::decompress_len(block).map_err(invalid)?;
    reserve(output, length, limit)?;
    let start = output.len();
    output.resize(start + length, 0);
    snap::raw::Decoder::new()
        .decompress(block, &mut output[start..])
        .map_err(invalid)?;
    Ok(())
}
pub(super) fn expand(mut input: Bytes, codec: Compression, limit: usize) -> io::Result<Bytes> {
    match codec {
        Compression::None => {
            if input.len() > limit {
                return Err(oversized());
            }
            Ok(input)
        }
        Compression::Gzip => read(
            &mut flate2::read::MultiGzDecoder::new(input.as_ref()),
            limit,
        ),
        Compression::Lz4 => {
            let mut decoder = lz4::Decoder::new(input.as_ref())?;
            let output = read(&mut decoder, limit)?;
            let (remaining, result) = decoder.finish();
            result?;
            if !remaining.is_empty() {
                return Err(invalid("Trailing LZ4 frame bytes"));
            }
            Ok(output)
        }
        Compression::Zstd => {
            let mut decoder = zstd::stream::read::Decoder::new(input.as_ref())?;
            // Bound decoder history as well as the output buffer. A forged frame
            // cannot demand a window larger than the accepted batch itself.
            decoder.window_log_max(27)?;
            read(&mut decoder, limit)
        }
        Compression::Snappy => {
            let mut output = Vec::new();
            if input.starts_with(SNAPPY) {
                input.advance(SNAPPY.len());
                while !input.is_empty() {
                    let length = input.try_get_u32().map_err(invalid)? as usize;
                    if length > input.len() {
                        return Err(invalid("Truncated Snappy block"));
                    }
                    snappy_block(&input.split_to(length), &mut output, limit)?;
                }
            } else {
                snappy_block(&input, &mut output, limit)?;
            }
            Ok(output.into())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::{BufMut, BytesMut};
    use kafka_protocol::compression::{Compressor, Gzip, Lz4, Snappy, Zstd};

    fn compress(codec: Compression, source: &[u8]) -> Bytes {
        let mut buffer = BytesMut::new();
        match codec {
            Compression::None => buffer.extend_from_slice(source),
            Compression::Gzip => Gzip::compress(&mut buffer, |b| {
                b.put_slice(source);
                Ok(())
            })
            .unwrap(),
            Compression::Snappy => Snappy::compress(&mut buffer, |b| {
                b.put_slice(source);
                Ok(())
            })
            .unwrap(),
            Compression::Lz4 => Lz4::compress(&mut buffer, |b| {
                b.put_slice(source);
                Ok(())
            })
            .unwrap(),
            Compression::Zstd => Zstd::compress(&mut buffer, |b| {
                b.put_slice(source);
                Ok(())
            })
            .unwrap(),
        }
        buffer.freeze()
    }
    #[test]
    fn codecs_accept_exact_limit_and_reject_expansion_past_it() {
        let source = (0..180_000).map(|n| (n % 251) as u8).collect::<Vec<_>>();
        for codec in [
            Compression::None,
            Compression::Gzip,
            Compression::Snappy,
            Compression::Lz4,
            Compression::Zstd,
        ] {
            let data = compress(codec, &source);
            assert_eq!(
                expand(data.clone(), codec, source.len()).unwrap().as_ref(),
                source
            );
            assert!(
                expand(data, codec, source.len() - 1)
                    .unwrap_err()
                    .to_string()
                    .contains("exceeds")
            );
        }
    }
    #[test]
    fn truncated_frames_and_checksums_fail() {
        for codec in [
            Compression::Gzip,
            Compression::Snappy,
            Compression::Lz4,
            Compression::Zstd,
        ] {
            let source = compress(codec, b"truncated Kafka data");
            assert!(
                expand(source.slice(..source.len() - 1), codec, 1024).is_err(),
                "{codec:?}"
            );
        }
        let mut gzip = compress(Compression::Gzip, b"checksum").to_vec();
        let checksum = gzip.len() - 8;
        gzip[checksum] ^= 1;
        assert!(expand(gzip.into(), Compression::Gzip, 1024).is_err());
    }
    #[test]
    fn raw_snappy_and_forged_lengths_are_checked_before_allocation() {
        let raw = snap::raw::Encoder::new()
            .compress_vec(b"raw Kafka Snappy")
            .unwrap();
        assert_eq!(
            expand(raw.into(), Compression::Snappy, 1024)
                .unwrap()
                .as_ref(),
            b"raw Kafka Snappy"
        );
        // A five-byte header asks for 2 GiB, without supplying any actual records.
        let forged = b"\x80\x80\x80\x80\x08";
        assert!(
            expand(
                Bytes::copy_from_slice(forged),
                Compression::Snappy,
                128 * 1024 * 1024
            )
            .unwrap_err()
            .to_string()
            .contains("exceeds")
        );
        let mut framed = SNAPPY.to_vec();
        framed.extend_from_slice(&(forged.len() as u32).to_be_bytes());
        framed.extend_from_slice(forged);
        assert!(
            expand(framed.into(), Compression::Snappy, 128 * 1024 * 1024)
                .unwrap_err()
                .to_string()
                .contains("exceeds")
        );
    }
    #[test]
    fn zstd_rejects_forged_two_gibibyte_history_window() {
        let frame = Bytes::from_static(&[0x28, 0xb5, 0x2f, 0xfd, 0, 0xa8, 1, 0, 0]);
        let error = expand(frame, Compression::Zstd, 128 * 1024 * 1024).unwrap_err();
        assert!(error.to_string().contains("too much memory"), "{error}");
    }
    #[test]
    fn output_limit_stops_reader_before_allocating_or_consuming_the_rest() {
        let mut input = io::repeat(0).take(512 * 1024 * 1024);
        assert!(
            read(&mut input, 65536)
                .unwrap_err()
                .to_string()
                .contains("exceeds")
        );
        assert_eq!(input.limit(), 512 * 1024 * 1024 - 65537);
    }
}

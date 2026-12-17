//! Trackerless BEP 5 metainfo. Peer discovery/distribution isn't hosted by the emulator.
use super::*;

const PIECE_LENGTH: usize = 256 * 1024;
const MAX_LENGTH: u64 = 5 * 1024 * 1024 * 1024;

fn string(output: &mut Vec<u8>, value: &[u8]) {
    output.extend_from_slice(value.len().to_string().as_bytes());
    output.push(b':');
    output.extend_from_slice(value);
}
fn integer(output: &mut Vec<u8>, value: u64) {
    output.extend_from_slice(format!("i{value}e").as_bytes());
}

pub(super) fn get(
    db: &Connection,
    bucket: &str,
    key: &str,
    object: &Object,
    headers: &HeaderMap,
    prepared: Option<&encryption::Prepared>,
) -> Result<Response, Error> {
    if bucket.ends_with("--x-s3")
        || matches!(
            storage::class(&object.headers),
            "EXPRESS_ONEZONE" | "OUTPOSTS"
        )
    {
        return Err(Error::unsupported(
            "S3 torrents for directory buckets or Outposts",
        ));
    }
    if headers.keys().any(|name| {
        name.as_str()
            .starts_with("x-amz-server-side-encryption-customer-")
    }) || object
        .headers
        .keys()
        .any(|name| name.starts_with("x-amz-server-side-encryption-customer-"))
    {
        return Err(s3_error(
            StatusCode::BAD_REQUEST,
            "InvalidRequest",
            "Torrents are unavailable for customer-key encrypted objects",
        ));
    }
    if object.size as u64 >= MAX_LENGTH {
        return Err(s3_error(
            StatusCode::BAD_REQUEST,
            "InvalidRequest",
            "Torrents require an object smaller than 5 GiB",
        ));
    }
    storage::readable(
        &object.headers,
        object.restored_until,
        object.access_tier.as_deref(),
    )?;
    let mut pieces = Vec::with_capacity(object.size.div_ceil(PIECE_LENGTH) * 20);
    if object
        .headers
        .get("x-amz-server-side-encryption")
        .is_some_and(|value| value == "aws:kms")
    {
        // Reuse authenticated decryption; this existing path needs the full ciphertext.
        let loaded = load_object(db, bucket, key, Some(&object.version), true, prepared)?
            .ok_or_else(|| Error::internal("Torrent object disappeared"))?;
        for piece in loaded.body.chunks(PIECE_LENGTH) {
            pieces.extend_from_slice(&sha1::Sha1::digest(piece));
        }
    } else if object.size != 0 {
        let id: i64 = db.query_row(
            "SELECT id FROM s3_objects WHERE bucket=?1 AND key=?2 AND version=?3",
            params![bucket, key, object.version],
            |r| r.get(0),
        )?;
        let blob = db.blob_open("main", "s3_objects", "body", id, true)?;
        let mut buffer = vec![0; PIECE_LENGTH.min(object.size)];
        for offset in (0..object.size).step_by(PIECE_LENGTH) {
            let length = (object.size - offset).min(PIECE_LENGTH);
            blob.read_at_exact(&mut buffer[..length], offset)?;
            pieces.extend_from_slice(&sha1::Sha1::digest(&buffer[..length]));
        }
    }
    // Bencoded dictionary keys must be sorted by their raw bytes.
    let mut output = Vec::with_capacity(pieces.len() + key.len() + 128);
    output.extend_from_slice(b"d4:infod6:length");
    integer(&mut output, object.size as u64);
    output.extend_from_slice(b"4:name");
    string(
        &mut output,
        key.rsplit('/')
            .find(|part| !part.is_empty())
            .unwrap_or("object")
            .as_bytes(),
    );
    output.extend_from_slice(b"12:piece length");
    integer(&mut output, PIECE_LENGTH as u64);
    output.extend_from_slice(b"6:pieces");
    string(&mut output, &pieces);
    output.extend_from_slice(b"e5:nodeslee");
    tiering::access(db, bucket, key, object)?;
    response(
        StatusCode::OK,
        &[
            ("content-type", "application/x-bittorrent".into()),
            ("content-length", output.len().to_string()),
        ],
        output,
    )
}

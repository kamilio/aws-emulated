use super::super::super::*;
use base64::engine::general_purpose::STANDARD as BASE64;
use bytes::{Buf, Bytes};
use kafka_protocol::{
    compression::{self, Decompressor},
    messages::fetch_response::PartitionData,
    protocol::buf::ByteBuf,
    records::{Compression, RecordBatchDecoder, TimestampType},
};

fn failure(error: impl std::fmt::Display) -> Error {
    Error::new("KafkaOperationFailed", format!("Kafka records: {error}"))
}
fn variable(buf: &mut Bytes, bits: u32) -> Result<i64, Error> {
    let mut value = 0_u64;
    for shift in (0..bits).step_by(7) {
        let byte = buf.try_get_u8().map_err(failure)?;
        if bits - shift < 7 && u32::from(byte) >= (1 << (bits - shift)) {
            return Err(failure("Variable integer overflow"));
        }
        value |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Ok((value >> 1) as i64 ^ -((value & 1) as i64));
        }
    }
    Err(failure("Invalid variable integer"))
}
fn nullable(buf: &mut Bytes) -> Result<Option<Bytes>, Error> {
    let length = variable(buf, 32)?;
    if length == -1 {
        return Ok(None);
    }
    if length < 0 {
        return Err(failure("Invalid nullable byte length"));
    }
    Ok(Some(buf.try_get_bytes(length as usize).map_err(failure)?))
}

// Kafka permits repeated header names. Decode the record fields directly because
// kafka-protocol's Record representation stores headers in a map and loses them.
pub(super) fn decode(
    partition: &PartitionData,
    topic: &str,
    start: i64,
    limit: usize,
) -> Result<(Vec<Value>, i64), Error> {
    let mut data = partition.records.clone().unwrap_or_default();
    let mut output = Vec::new();
    let mut next = start;
    let mut aborted = partition.aborted_transactions.clone().unwrap_or_default();
    aborted.sort_by_key(|v| v.first_offset);
    let mut aborted_index = 0;
    let mut active = std::collections::HashSet::new();
    while data.has_remaining() {
        if data.remaining() < 61 {
            return Err(failure("Truncated record batch"));
        }
        let length = i32::from_be_bytes(data[8..12].try_into().expect("length"));
        if length < 49 || length as usize > data.remaining() - 12 {
            return Err(failure("Invalid record batch length"));
        }
        let batch = data.split_to(12 + length as usize);
        let mut infos =
            RecordBatchDecoder::decode_batch_info(&mut batch.clone()).map_err(failure)?;
        let info = infos
            .pop()
            .filter(|_| infos.is_empty())
            .ok_or_else(|| failure("Unsupported record batch format"))?;
        let mut compressed = batch.slice(61..);
        let mut decoded = match info.compression {
            Compression::None => compression::None::decompress(&mut compressed, |buf| {
                Ok(buf.try_get_bytes(buf.remaining())?)
            }),
            Compression::Gzip => compression::Gzip::decompress(&mut compressed, |buf| {
                Ok(buf.try_get_bytes(buf.remaining())?)
            }),
            Compression::Snappy => compression::Snappy::decompress(&mut compressed, |buf| {
                Ok(buf.try_get_bytes(buf.remaining())?)
            }),
            Compression::Lz4 => compression::Lz4::decompress(&mut compressed, |buf| {
                Ok(buf.try_get_bytes(buf.remaining())?)
            }),
            Compression::Zstd => compression::Zstd::decompress(&mut compressed, |buf| {
                Ok(buf.try_get_bytes(buf.remaining())?)
            }),
        }
        .map_err(failure)?;
        if decoded.len() > 128 * 1024 * 1024 {
            return Err(failure("Expanded record batch exceeds 128 MiB"));
        }
        for _ in 0..info.record_count {
            let length = variable(&mut decoded, 32)?;
            if length < 0 {
                return Err(failure("Invalid record length"));
            }
            let mut record = decoded.try_get_bytes(length as usize).map_err(failure)?;
            let _ = record.try_get_u8().map_err(failure)?;
            let timestamp_delta = variable(&mut record, 64)?;
            let offset_delta = variable(&mut record, 32)?;
            if offset_delta < 0 {
                return Err(failure("Invalid record offset"));
            }
            let offset = info
                .min_offset
                .checked_add(offset_delta)
                .ok_or_else(|| failure("Offset overflow"))?;
            let timestamp = info
                .min_timestamp
                .checked_add(timestamp_delta)
                .ok_or_else(|| failure("Timestamp overflow"))?;
            let key = nullable(&mut record)?;
            let value = nullable(&mut record)?;
            let count = variable(&mut record, 32)?;
            if count < 0 {
                return Err(failure("Invalid header count"));
            }
            let mut headers = Vec::new();
            for _ in 0..count {
                let name = nullable(&mut record)?.ok_or_else(|| failure("Null header name"))?;
                let name = std::str::from_utf8(&name).map_err(failure)?;
                let value = nullable(&mut record)?;
                headers.push(json!({name:value.map(|v|v.to_vec())}));
            }
            if record.has_remaining() {
                return Err(failure("Trailing record bytes"));
            }
            while aborted
                .get(aborted_index)
                .is_some_and(|v| v.first_offset <= offset)
            {
                active.insert(aborted[aborted_index].producer_id);
                aborted_index += 1;
            }
            let discarded =
                info.control || (info.transactional && active.contains(&info.producer_id));
            if info.control {
                active.remove(&info.producer_id);
            }
            if offset < start {
                continue;
            }
            // read_committed must never expose records at or beyond the last stable offset.
            if offset >= partition.last_stable_offset {
                return Ok((output, next));
            }
            if !discarded && output.len() == limit {
                return Ok((output, next));
            }
            next = offset
                .checked_add(1)
                .ok_or_else(|| failure("Offset overflow"))?;
            if discarded {
                continue;
            }
            output.push(json!({"topic":topic,"partition":partition.partition_index,"offset":offset,"timestamp":timestamp,"timestampType":if info.timestamp_type==TimestampType::Creation {"CREATE_TIME"} else {"LOG_APPEND_TIME"},"key":key.map(|v|BASE64.encode(v)),"value":value.map(|v|BASE64.encode(v)),"headers":headers}));
        }
        if decoded.has_remaining() {
            return Err(failure("Trailing batch bytes"));
        }
    }
    Ok((output, next))
}

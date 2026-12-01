use crate::Error;
use serde_json::{Value, json};
use std::io::{Read, Seek, SeekFrom};

/// Read one bounded native output batch. Return consumed bytes and CloudWatch events.
/// Unfinished lines wait for more output unless the writer has stopped.
pub fn read_output(
    file: &mut std::fs::File,
    offset: u64,
    flush: bool,
) -> Result<(usize, Vec<Value>), Error> {
    const LIMIT: usize = 256 * 1024;
    let runtime_error =
        |error: std::io::Error| Error::internal(format!("Reading native logs: {error}"));
    let end = file.metadata().map_err(runtime_error)?.len();
    file.seek(SeekFrom::Start(offset)).map_err(runtime_error)?;
    let mut bytes = Vec::new();
    file.take(LIMIT as u64)
        .read_to_end(&mut bytes)
        .map_err(runtime_error)?;
    let final_page = flush && offset + bytes.len() as u64 >= end;
    let mut consumed = 0;
    let mut events = Vec::new();
    let now = chrono::Utc::now().timestamp_millis();
    while consumed < bytes.len() && events.len() < 1000 {
        let remaining = &bytes[consumed..];
        let (end, delimiter) = if let Some(end) = remaining.iter().position(|byte| *byte == b'\n') {
            (end, 1)
        } else if final_page || remaining.len() == LIMIT {
            let mut end = remaining.len();
            if !final_page
                && let Some(start) = remaining.iter().rposition(|byte| byte & 0xc0 != 0x80)
            {
                let width = match remaining[start] {
                    0xc2..=0xdf => 2,
                    0xe0..=0xef => 3,
                    0xf0..=0xf4 => 4,
                    _ => 1,
                };
                if end - start < width {
                    end = start;
                }
            }
            (end, 0)
        } else {
            break;
        };
        if end + delimiter == 0 {
            break;
        }
        let message = String::from_utf8_lossy(&remaining[..end]);
        if !message.is_empty() {
            events.push(json!({"timestamp":now,"message":message}));
        }
        consumed += end + delimiter;
    }
    Ok((consumed, events))
}

use super::*;

const MAX_MESSAGE_BYTES: usize = 1_048_576 - 26;

fn escaped_len(text: &str) -> usize {
    text.bytes()
        .map(|byte| match byte {
            b'"' | b'\\' | b'\n' | b'\r' | b'\t' | 8 | 12 => 2,
            0..=31 => 6,
            _ => 1,
        })
        .sum()
}

fn strings(value: &Value, pointer: &str, path: &str, fields: &mut Vec<(usize, String, String)>) {
    match value {
        Value::String(text) => {
            fields.push((
                escaped_len(text),
                pointer.to_owned(),
                format!("@ptr.{path}"),
            ));
        }
        Value::Object(object) => {
            for (key, value) in object {
                let token = key.replace('~', "~0").replace('/', "~1");
                let quoted = serde_json::to_string(key).unwrap();
                let key = quoted[1..quoted.len() - 1].replace('\'', "\\'");
                strings(
                    value,
                    &format!("{pointer}/{token}"),
                    &format!("{path}['{key}']"),
                    fields,
                );
            }
        }
        Value::Array(array) => {
            for (index, value) in array.iter().enumerate() {
                strings(
                    value,
                    &format!("{pointer}/{index}"),
                    &format!("{path}[{index}]"),
                    fields,
                );
            }
        }
        _ => {}
    }
}

pub(super) fn split(message: &mut Value, mut size: usize) -> Result<Vec<(String, String)>, Error> {
    let object = message
        .as_object()
        .ok_or_else(|| invalid("Oversized log message must be an object"))?;
    let mut fields = Vec::new();
    strings(message, "", "$", &mut fields);
    fields.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));

    // Plan all truncations before modifying the message, including pointer metadata.
    let mut cuts = Vec::new();
    for (length, pointer, key) in fields.into_iter().take(10) {
        // Comma, quoted key, colon, and a quoted 36-byte UUID.
        let overhead = escaped_len(&key) + 42;
        if length <= overhead {
            continue;
        }
        if object.contains_key(&key) {
            return Err(invalid(
                "Log object pointer would overwrite an existing field",
            ));
        }
        let text = message.pointer(&pointer).unwrap().as_str().unwrap();
        let needed = size + overhead - MAX_MESSAGE_BYTES;
        let mut removed = 0;
        let mut cut = text.len();
        for (index, character) in text.char_indices().rev() {
            removed += escaped_len(&text[index..index + character.len_utf8()]);
            cut = index;
            if removed >= needed {
                break;
            }
        }
        size = size + overhead - removed;
        cuts.push((pointer, key, cut));
        if size <= MAX_MESSAGE_BYTES {
            break;
        }
    }
    if size > MAX_MESSAGE_BYTES {
        return Err(invalid(
            "Log message cannot fit after truncating ten string fields",
        ));
    }

    let mut excess = Vec::with_capacity(cuts.len());
    for (pointer, key, cut) in cuts {
        let Value::String(text) = message.pointer_mut(&pointer).unwrap() else {
            unreachable!();
        };
        let tail = text.split_off(cut);
        let id = uuid::Uuid::new_v4().to_string();
        message
            .as_object_mut()
            .unwrap()
            .insert(key, Value::String(id.clone()));
        excess.push((id, tail));
    }
    Ok(excess)
}

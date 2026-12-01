use super::{Error, Value, invalid, json};
use rand::{
    SeedableRng,
    rngs::{OsRng, StdRng},
    seq::SliceRandom,
};

pub(super) fn generate(input: &Value) -> Result<Value, Error> {
    let length = match input.get("PasswordLength").filter(|value| !value.is_null()) {
        None => 32,
        Some(value) => value
            .as_u64()
            .filter(|length| (1..=4096).contains(length))
            .ok_or_else(|| invalid("PasswordLength must be an integer from 1 to 4096"))?
            as usize,
    };
    for field in [
        "ExcludeLowercase",
        "ExcludeUppercase",
        "ExcludeNumbers",
        "ExcludePunctuation",
        "IncludeSpace",
        "RequireEachIncludedType",
    ] {
        if input
            .get(field)
            .is_some_and(|value| !value.is_null() && !value.is_boolean())
        {
            return Err(invalid(format!("{field} must be a boolean")));
        }
    }
    let excluded = match input
        .get("ExcludeCharacters")
        .filter(|value| !value.is_null())
    {
        None => "",
        Some(value) => value
            .as_str()
            .filter(|value| value.chars().count() <= 4096)
            .ok_or_else(|| invalid("ExcludeCharacters must contain at most 4096 characters"))?,
    };
    let mut groups = Vec::new();
    for (field, characters) in [
        ("ExcludeLowercase", b"abcdefghijklmnopqrstuvwxyz".as_slice()),
        ("ExcludeUppercase", b"ABCDEFGHIJKLMNOPQRSTUVWXYZ".as_slice()),
        ("ExcludeNumbers", b"0123456789".as_slice()),
        (
            "ExcludePunctuation",
            b"!\"#$%&'()*+,-./:;<=>?@[\\]^_`{|}~".as_slice(),
        ),
        ("IncludeSpace", b" ".as_slice()),
    ] {
        let include = if field == "IncludeSpace" {
            input[field] == true
        } else {
            input[field] != true
        };
        if !include {
            continue;
        }
        let remaining: Vec<u8> = characters
            .iter()
            .copied()
            .filter(|byte| !excluded.contains(*byte as char))
            .collect();
        if !remaining.is_empty() {
            groups.push(remaining);
        }
    }
    if groups.is_empty() {
        return Err(invalid("No password characters remain after exclusions"));
    }
    let require_each = input["RequireEachIncludedType"].as_bool().unwrap_or(true);
    if require_each && length < groups.len() {
        return Err(invalid(
            "PasswordLength is too short for the required character types",
        ));
    }
    let mut random = StdRng::from_rng(OsRng)
        .map_err(|_| Error::internal("Password randomness is unavailable"))?;
    let alphabet: Vec<_> = groups.iter().flatten().copied().collect();
    let mut password = Vec::with_capacity(length);
    if require_each {
        for group in &groups {
            password.push(*group.choose(&mut random).expect("nonempty character class"));
        }
    }
    while password.len() < length {
        password.push(*alphabet.choose(&mut random).expect("nonempty alphabet"));
    }
    password.shuffle(&mut random);
    Ok(json!({"RandomPassword":String::from_utf8(password).expect("ASCII password")}))
}

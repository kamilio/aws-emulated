use super::{Context, Error, Key, STANDARD, Value, arn, json, load, number, params, validation};
use base64::Engine;
use rusqlite::Connection;
use sha2::{Digest, Sha256};

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let limit = if action == "ListAliases" {
        number(input, "Limit", 50, 1, 100)?
    } else {
        number(input, "Limit", 100, 1, 1000)?
    };
    let key = if action == "ListAliases" {
        input
            .get("KeyId")
            .map(|value| {
                let id = value
                    .as_str()
                    .filter(|id| !id.is_empty() && id.len() <= 2048)
                    .ok_or_else(|| validation("KeyId must contain 1 to 2048 characters"))?;
                if id.starts_with("alias/") || id.contains(":alias/") {
                    return Err(validation("KeyId must be a key ID or key ARN"));
                }
                Ok::<_, Error>(load(db, ctx, id)?.id)
            })
            .transpose()?
    } else {
        None
    };
    let scope = json!([action, ctx.account, ctx.region, key]);
    let after = marker(input, &scope)?;
    let mut rows = if action == "ListKeys" {
        let mut statement = db.prepare("SELECT id,json_extract(metadata,'$.Arn'),json_extract(metadata,'$.KeyId') FROM kms_keys WHERE account=?1 AND region=?2 AND id>?3 ORDER BY id LIMIT ?4")?;
        statement
            .query_map(params![ctx.account, ctx.region, after, limit + 1], |r| {
                let id: String = r.get(0)?;
                Ok((
                    id.clone(),
                    json!({"KeyId":r.get::<_,String>(2)?,"KeyArn":r.get::<_,String>(1)?}),
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?
    } else {
        // Separate statements keep filtered scans on the key/name index.
        let sql = if key.is_some() {
            "SELECT name,(SELECT json_extract(metadata,'$.KeyId') FROM kms_keys WHERE id=kms_aliases.key_id),created,modified FROM kms_aliases WHERE account=?1 AND region=?2 AND name>?3 AND key_id=?4 ORDER BY name LIMIT ?5"
        } else {
            "SELECT name,(SELECT json_extract(metadata,'$.KeyId') FROM kms_keys WHERE id=kms_aliases.key_id),created,modified FROM kms_aliases WHERE account=?1 AND region=?2 AND name>?3 ORDER BY name LIMIT ?5"
        };
        let mut statement = db.prepare(sql)?;
        statement.query_map(params![ctx.account,ctx.region,after,key,limit+1], |r| {
            let name: String = r.get(0)?;
            let alias = json!({"AliasName":name,"AliasArn":arn(ctx,"alias",name.trim_start_matches("alias/")),"TargetKeyId":r.get::<_,String>(1)?,"CreationDate":r.get::<_,f64>(2)?,"LastUpdatedDate":r.get::<_,f64>(3)?});
            Ok((name,alias))
        })?.collect::<Result<Vec<_>,_>>()?
    };
    if action == "ListAliases" && key.is_none() {
        rows.extend(super::managed::unbound_aliases(db, ctx, &after)?);
        rows.sort_by(|a, b| a.0.cmp(&b.0));
    }
    Ok(page(
        if action == "ListKeys" {
            "Keys"
        } else {
            "Aliases"
        },
        rows,
        limit,
        &scope,
    ))
}

pub(super) fn tags(ctx: &Context, key: &Key, input: &Value) -> Result<Value, Error> {
    let limit = number(input, "Limit", 50, 1, 50)?;
    let scope = json!(["ListResourceTags", ctx.account, ctx.region, key.id]);
    let after = marker(input, &scope)?;
    let rows = key
        .tags
        .iter()
        .filter(|(name, _)| *name > &after)
        .take(limit as usize + 1)
        .map(|(name, value)| (name.clone(), json!({"TagKey":name,"TagValue":value})))
        .collect();
    Ok(page("Tags", rows, limit, &scope))
}

fn marker(input: &Value, scope: &Value) -> Result<String, Error> {
    let invalid = || {
        Error::new(
            "InvalidMarkerException",
            "The listing marker is invalid for this request",
        )
    };
    let after = match input.get("Marker") {
        None => String::new(),
        Some(marker) => {
            let marker = marker
                .as_str()
                .filter(|marker| !marker.is_empty() && marker.len() <= 1024)
                .ok_or_else(invalid)?;
            let bytes = STANDARD.decode(marker).map_err(|_| invalid())?;
            if bytes.len() <= 36
                || !bytes.starts_with(b"KML1")
                || bytes[4..36] != Sha256::digest(scope.to_string())[..]
            {
                return Err(invalid());
            }
            String::from_utf8(bytes[36..].to_vec()).map_err(|_| invalid())?
        }
    };
    Ok(after)
}

fn page(field: &str, mut rows: Vec<(String, Value)>, limit: i64, scope: &Value) -> Value {
    let more = rows.len() > limit as usize;
    rows.truncate(limit as usize);
    let mut result = json!({"Truncated":more});
    result[field] = json!(rows.iter().map(|(_, row)| row).collect::<Vec<_>>());
    if more {
        // Raw UTF-8 avoids JSON escaping expanding a legal tag cursor beyond 1024 bytes.
        let mut marker = b"KML1".to_vec();
        marker.extend_from_slice(&Sha256::digest(scope.to_string()));
        marker.extend_from_slice(rows.last().expect("page").0.as_bytes());
        result["NextMarker"] = json!(STANDARD.encode(marker));
    }
    result
}

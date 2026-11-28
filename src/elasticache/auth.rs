//! Durable native Redis AUTH rotation for encrypted replication groups.
use super::{runtime::*, *};
use std::collections::HashMap;
use tokio::process::Child;

pub(super) fn validate(token: &str, encrypted: bool, mode: &str) -> Result<(), Error> {
    if !encrypted
        || mode != "required"
        || !(16..=128).contains(&token.len())
        || !token
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"!&#$^<>-".contains(&c))
    {
        return Err(invalid(
            "AuthToken requires TLS mode required and 16 to 128 alphanumeric or !&#$^<>- characters",
        ));
    }
    Ok(())
}

pub(super) fn tokens(doc: &Value) -> Vec<String> {
    if let Some(tokens) = doc["Local"]["AuthTokens"].as_array() {
        tokens
            .iter()
            .filter_map(|v| v.as_str().map(str::to_owned))
            .collect()
    } else {
        text(&doc["Local"], "AuthToken")
            .map(str::to_owned)
            .into_iter()
            .collect()
    }
}

pub(super) fn control_tokens(doc: &Value) -> Vec<String> {
    let mut result = tokens(doc);
    for token in doc["Local"]["PreviousAuthTokens"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
    {
        if !result.iter().any(|v| v == token) {
            result.push(token.to_owned());
        }
    }
    result
}

pub(super) fn modify(
    group: &mut Value,
    clusters: &mut [Value],
    input: &Value,
) -> Result<(), Error> {
    if input.get("AuthToken").is_none() && input.get("AuthTokenUpdateStrategy").is_none() {
        return Ok(());
    }
    let strategy = text(input, "AuthTokenUpdateStrategy").unwrap_or("ROTATE");
    if group["UserGroupIds"]
        .as_array()
        .is_some_and(|v| !v.is_empty())
    {
        if strategy == "DELETE" && input.get("AuthToken").is_none() {
            return Ok(());
        }
        return Err(invalid("Remove user groups before enabling AUTH tokens"));
    }
    if strategy == "DELETE" {
        return Err(Error::unsupported(
            "ElastiCache AUTH deletion requires RBAC user groups",
        ));
    }
    if !matches!(strategy, "ROTATE" | "SET") {
        return Err(invalid(
            "AuthTokenUpdateStrategy must be ROTATE, SET or DELETE",
        ));
    }
    let token = required(input, "AuthToken")?;
    validate(
        token,
        group["TransitEncryptionEnabled"] == true,
        text(group, "TransitEncryptionMode").unwrap_or("required"),
    )?;
    let first = clusters
        .first()
        .ok_or_else(|| Error::internal("Missing replication group members"))?;
    let old = tokens(first);
    let current = text(&first["Local"], "AuthToken");
    let optional = strategy != "SET" && (old.is_empty() || first["Local"]["AuthOptional"] == true);
    let desired = if strategy == "SET" {
        if Some(token) != current {
            return Err(invalid(
                "SET requires the latest token from a previous ROTATE",
            ));
        }
        vec![token.to_owned()]
    } else if Some(token) == current {
        old.clone()
    } else {
        std::iter::once(token.to_owned())
            .chain(current.map(str::to_owned))
            .collect()
    };
    if desired == old && optional == (first["Local"]["AuthOptional"] == true) {
        return Ok(());
    }
    let managed = old.is_empty() || first["Local"].get("Rbac").is_some();
    if managed {
        super::rbac::prepare_nodes(group, clusters);
    }
    for doc in clusters {
        doc["Local"]["PreviousAuthTokens"] = json!(tokens(doc));
        doc["Local"]["AuthToken"] = json!(token);
        doc["Local"]["AuthTokens"] = json!(desired);
        doc["Local"]["AuthOptional"] = json!(optional);
        doc["AuthTokenEnabled"] = json!(true);
        if managed && doc["Local"].get("Transport").is_none() {
            super::transport::prepare(doc)?;
            doc["Local"]["LegacyTls"] = json!(true);
            group["Local"]["TransportUpdating"] = json!(true);
        }
    }
    group["AuthTokenEnabled"] = json!(true);
    if !managed {
        group["Local"]["AuthUpdating"] = json!(true);
    }
    group["Status"] = json!("modifying");
    group["NodeGroups"][0]["Status"] = json!("modifying");
    Ok(())
}

pub(super) async fn reconcile(
    store: &Store,
    caches: &Caches,
    live: &mut HashMap<String, Child>,
    group: &mut Value,
) -> Result<(), Error> {
    if group["Local"]["AuthUpdating"] != true {
        return Ok(());
    }
    let ctx = context(group)?;
    let mut docs = super::replication::cluster_names(group)?
        .into_iter()
        .map(|name| load(&*store.lock()?, &ctx, "cluster", &name))
        .collect::<Result<Vec<_>, _>>()?;
    // Admit both generations everywhere before changing replication credentials.
    // Persisted previous tokens let control connections reach either checkpoint.
    for doc in &mut docs {
        if caches.start(store, live, doc).await? {
            available(doc);
            save_cluster(store, doc)?;
        }
        set_tokens(caches, doc, control_tokens(doc)).await?;
    }
    for doc in &docs {
        command(
            caches,
            doc,
            &[
                "CONFIG".into(),
                "SET".into(),
                "masterauth".into(),
                required(&doc["Local"], "AuthToken")?.into(),
            ],
        )
        .await?;
    }
    for doc in &docs {
        set_tokens(caches, doc, tokens(doc)).await?;
    }
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let modified = json!(chrono::Utc::now().to_rfc3339());
    for mut doc in docs {
        doc["Local"]
            .as_object_mut()
            .expect("local state")
            .remove("PreviousAuthTokens");
        doc["AuthTokenLastModifiedDate"] = modified.clone();
        save(
            &tx,
            &ctx,
            "cluster",
            required(&doc, "CacheClusterId")?,
            &doc,
        )?;
    }
    group["Local"]
        .as_object_mut()
        .expect("local state")
        .remove("AuthUpdating");
    group["AuthTokenLastModifiedDate"] = modified;
    save(
        &tx,
        &ctx,
        "replicationgroup",
        required(group, "ReplicationGroupId")?,
        group,
    )?;
    tx.commit()?;
    Ok(())
}

async fn set_tokens(caches: &Caches, doc: &Value, tokens: Vec<String>) -> Result<(), Error> {
    let mut args = vec![
        "ACL".into(),
        "SETUSER".into(),
        "default".into(),
        "resetpass".into(),
    ];
    args.extend(tokens.into_iter().map(|token| format!(">{token}")));
    command(caches, doc, &args).await?;
    Ok(())
}

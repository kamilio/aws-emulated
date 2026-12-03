use super::*;
use crate::discovery::Discovery;

pub(crate) fn migrate(db: &Connection) -> Result<(), Error> {
    db.execute_batch("CREATE TABLE IF NOT EXISTS cloudfront_kvs_catalog(id INTEGER PRIMARY KEY CHECK(id=1),source TEXT NOT NULL,owner TEXT NOT NULL);")?;
    Ok(())
}
fn disabled() -> Error {
    error(
        "ServiceUnavailable",
        "The bound key value store catalog is unavailable",
        StatusCode::SERVICE_UNAVAILABLE,
    )
}
fn saved(store: &Store) -> Result<Option<(String, String)>, Error> {
    Ok(store
        .lock()?
        .query_row(
            "SELECT source,owner FROM cloudfront_kvs_catalog WHERE id=1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?)
}
fn has_local(store: &Store) -> Result<bool, Error> {
    Ok(store.lock()?.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='cloudfront_kvs_meta')",[],|r|r.get(0))?)
}
fn local_owner(store: &Store) -> Result<String, Error> {
    #[cfg(feature = "cloudfrontkeyvaluestore")]
    {
        crate::cloudfrontkeyvaluestore::catalog(store)
    }
    #[cfg(not(feature = "cloudfrontkeyvaluestore"))]
    {
        let _ = store;
        Err(disabled())
    }
}
fn bind(store: &Store, source: &str, owner: &str) -> Result<(String, String), Error> {
    if uuid::Uuid::parse_str(owner).is_err() {
        return Err(Error::internal("Invalid key value store catalog identity"));
    }
    store.lock()?.execute(
        "INSERT OR IGNORE INTO cloudfront_kvs_catalog(id,source,owner) VALUES(1,?1,?2)",
        params![source, owner],
    )?;
    saved(store)?.ok_or_else(|| Error::internal("Missing key value store binding"))
}
fn invoke_local(
    store: &Store,
    ctx: &Context,
    owner: &str,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    #[cfg(feature = "cloudfrontkeyvaluestore")]
    {
        crate::cloudfrontkeyvaluestore::control(store, ctx, owner, action, input)
    }
    #[cfg(not(feature = "cloudfrontkeyvaluestore"))]
    {
        let _ = (store, ctx, owner, action, input);
        Err(disabled())
    }
}
pub(super) fn call_local(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let (source, owner) = match saved(store)? {
        Some(binding) => binding,
        None => bind(store, "local", &local_owner(store)?)?,
    };
    if source != "local" {
        return Err(disabled());
    }
    invoke_local(store, ctx, &owner, action, input)
}
pub(super) async fn call(
    store: &Store,
    ctx: &Context,
    services: Option<&Discovery>,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let (source, owner) = match saved(store)? {
        Some(binding) => binding,
        None => {
            if has_local(store)? {
                bind(store, "local", &local_owner(store)?)?
            } else {
                let catalog = services
                    .ok_or_else(disabled)?
                    .json(
                        ctx,
                        "cloudfront-keyvaluestore",
                        "AwsEmulatedCloudFrontKeyValueStore.Catalog",
                        &json!({}),
                    )
                    .await?;
                bind(store, "remote", required(&catalog, "Owner")?)?
            }
        }
    };
    let value = match source.as_str() {
        "local" => invoke_local(store, ctx, &owner, action, input)?,
        "remote" => {
            services
                .ok_or_else(disabled)?
                .json(
                    ctx,
                    "cloudfront-keyvaluestore",
                    "AwsEmulatedCloudFrontKeyValueStore.Control",
                    &json!({"Owner":owner,"Action":action,"Input":input}),
                )
                .await?
        }
        _ => return Err(Error::internal("Invalid key value store catalog binding")),
    };
    Ok(value)
}
pub(super) fn local(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Output, Error> {
    output(action, call_local(store, ctx, action, input)?)
}
pub(super) async fn dispatch(
    store: &Store,
    ctx: &Context,
    services: Option<&Discovery>,
    action: &str,
    input: &Value,
) -> Result<Output, Error> {
    output(action, call(store, ctx, services, action, input).await?)
}
fn output(action: &str, value: Value) -> Result<Output, Error> {
    Ok(match action {
        "Create" => Output::new("KeyValueStore", value["Document"].clone())
            .version(required(&value, "ETag")?.into())
            .created(format!(
                "/2020-05-31/key-value-store/{}",
                required(&value["Document"], "Name")?
            )),
        "Describe" | "Update" => Output::new("KeyValueStore", value["Document"].clone())
            .version(required(&value, "ETag")?.into()),
        "List" => Output::new("KeyValueStoreList", value),
        "Tags" => Output::new("Tags", value),
        "Delete" | "Tag" | "Untag" => Output::empty(StatusCode::NO_CONTENT),
        _ => return Err(Error::unsupported(action)),
    })
}
pub(super) fn request(
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    root: &str,
    input: &Value,
    query: &Value,
) -> Result<Option<(&'static str, Value)>, Error> {
    let path = uri.path().strip_prefix("/2020-05-31/").unwrap_or("");
    let mut value = input.clone();
    let action = if path == "key-value-store" {
        if *method == Method::POST {
            if root != "CreateKeyValueStoreRequest" {
                return Err(invalid("Expected CreateKeyValueStoreRequest"));
            }
            "Create"
        } else if *method == Method::GET {
            value = query.clone();
            "List"
        } else {
            return Err(Error::unsupported(path));
        }
    } else if let Some(name) = path.strip_prefix("key-value-store/") {
        let name = percent_encoding::percent_decode_str(name)
            .decode_utf8()
            .map_err(|_| invalid("Store name must be UTF-8"))?;
        if !value.is_object() {
            value = json!({})
        }
        value["Name"] = json!(name);
        value["IfMatch"] = headers
            .get("if-match")
            .and_then(|v| v.to_str().ok())
            .map(|v| json!(v))
            .unwrap_or(Value::Null);
        match *method {
            Method::GET => "Describe",
            Method::DELETE => "Delete",
            Method::PUT => {
                if root != "UpdateKeyValueStoreRequest" {
                    return Err(invalid("Expected UpdateKeyValueStoreRequest"));
                }
                "Update"
            }
            _ => return Err(Error::unsupported(path)),
        }
    } else if path == "tagging" && text(query, "Resource").contains(":key-value-store/") {
        value = json!({"Resource":query["Resource"]});
        match (method, text(query, "Operation"), root) {
            (&Method::GET, _, _) => "Tags",
            (&Method::POST, "Tag", "Tags") => {
                value["Tags"] = input.clone();
                "Tag"
            }
            (&Method::POST, "Untag", "TagKeys") => {
                value["TagKeys"] = input.clone();
                "Untag"
            }
            _ => return Err(invalid("Invalid tagging operation")),
        }
    } else {
        return Ok(None);
    };
    Ok(Some((action, value)))
}

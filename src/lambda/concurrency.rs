use super::*;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

pub(super) type Active = Arc<Mutex<BTreeMap<String, (usize, usize)>>>;
pub(super) struct Lease {
    active: Active,
    key: String,
    on_demand: bool,
}
impl Drop for Lease {
    fn drop(&mut self) {
        let mut active = self.active.lock().expect("Lambda admission");
        let counts = active.get_mut(&self.key).expect("active Lambda");
        counts.0 -= 1;
        counts.1 -= usize::from(self.on_demand);
        if counts.0 == 0 {
            active.remove(&self.key);
        }
    }
}
pub(super) fn admit(
    store: &Store,
    ctx: &Context,
    config: &Value,
    provisioned: bool,
    active: &Active,
) -> Result<Lease, Error> {
    let db = store.lock()?;
    let name = required(config, "FunctionName")?;
    let version = required(config, "Version")?;
    let limit = if let Some(binding) = config.get("CapacityProviderConfig") {
        let settings = scaling::get(&db, ctx, name, version)?;
        let per_environment = binding["LambdaManagedInstancesCapacityProviderConfig"]
            ["PerExecutionEnvironmentMaxConcurrency"].as_u64().unwrap_or(1);
        settings["MaxExecutionEnvironments"].as_u64().map(|n| (n * per_environment) as usize)
    } else {
        None
    };
    let reserved = reservation(&db, ctx, name)?;
    let committed = committed_capacity(&db, ctx, None)?;
    let reserved_names = {
        let mut query = db.prepare(
            "SELECT name FROM lambda_reserved_concurrency WHERE account=?1 AND region=?2",
        )?;
        query
            .query_map(params![ctx.account, ctx.region], |r| r.get::<_, String>(0))?
            .collect::<Result<std::collections::BTreeSet<_>, _>>()?
    };
    let prefix = format!("{}:{}:", ctx.account, ctx.region);
    let function = format!("{prefix}{name}:");
    let key = format!("{function}{version}");
    let mut counts = active.lock().expect("Lambda admission");
    let concurrent = counts.get(&key).map_or(0, |v| v.0);
    let own = counts.iter().filter(|(k, _)| k.starts_with(&function)).map(|(_, v)| v.0).sum::<usize>();
    let total = counts
        .iter()
        .filter(|(k, _)| k.starts_with(&prefix))
        .map(|(_, v)| v.0)
        .sum::<usize>();
    let unreserved = reserved.is_none() && !provisioned;
    let used = counts
        .iter()
        .filter(|(k, _)| {
            k.strip_prefix(&prefix)
                .and_then(|key| key.split_once(':').map(|(name, _)| name))
                .is_some_and(|name| !reserved_names.contains(name))
        })
        .map(|(_, v)| v.1)
        .sum::<usize>();
    if limit.is_some_and(|max| concurrent >= max)
        || total >= 1000
        || reserved.is_some_and(|limit| own >= limit as usize)
        || (unreserved && used >= 1000usize.saturating_sub(committed as usize))
    {
        let mut error = Error::new(
            "TooManyRequestsException",
            "Lambda concurrent invocation limit exceeded",
        );
        error.status = StatusCode::TOO_MANY_REQUESTS;
        error.details.insert(
            "Type".into(),
            json!(if reserved.is_some_and(|limit| own >= limit as usize) {
                "ReservedFunctionConcurrentInvocationLimitExceeded"
            } else {
                "ConcurrentInvocationLimitExceeded"
            }),
        );
        return Err(error);
    }
    let own = counts.entry(key.clone()).or_default();
    own.0 += 1;
    own.1 += usize::from(!provisioned);
    Ok(Lease {
        active: active.clone(),
        key,
        on_demand: !provisioned,
    })
}

pub(super) fn account_settings(db: &Connection, ctx: &Context) -> Result<Response, Error> {
    let (count, bytes) = code::usage(db, ctx)?;
    let reserved: i64 = db.query_row(
        "SELECT COALESCE(SUM(reserved),0) FROM lambda_reserved_concurrency WHERE account=?1 AND region=?2",
        params![ctx.account, ctx.region],
        |row| row.get(0),
    )?;
    Ok(axum::Json(json!({
        "AccountLimit": {
            "TotalCodeSize": code::STORAGE_LIMIT,
            "CodeSizeUnzipped": 262_144_000,
            "CodeSizeZipped": 52_428_800,
            "ConcurrentExecutions": 1000,
            "UnreservedConcurrentExecutions": (1000 - reserved).max(0),
        },
        "AccountUsage": {"TotalCodeSize": bytes, "FunctionCount": count},
    }))
    .into_response())
}

pub(super) fn reservation(
    db: &Connection,
    ctx: &Context,
    name: &str,
) -> Result<Option<i64>, Error> {
    Ok(db.query_row("SELECT reserved FROM lambda_reserved_concurrency WHERE account=?1 AND region=?2 AND name=?3",params![ctx.account,ctx.region,name],|r|r.get(0)).optional()?)
}
// Reserved functions include their provisioned allocations. Unreserved functions
// commit provisioned capacity separately, leaving at least 100 ordinary executions.
fn committed_capacity(db: &Connection, ctx: &Context, except: Option<&str>) -> Result<i64, Error> {
    Ok(db.query_row("SELECT COALESCE((SELECT SUM(reserved) FROM lambda_reserved_concurrency WHERE account=?1 AND region=?2 AND (?3 IS NULL OR name!=?3)),0)+COALESCE((SELECT SUM(json_extract(p.document,'$.RequestedProvisionedConcurrentExecutions')) FROM lambda_provisioned_concurrency p WHERE p.account=?1 AND p.region=?2 AND (?3 IS NULL OR p.name!=?3) AND NOT EXISTS(SELECT 1 FROM lambda_reserved_concurrency r WHERE r.account=p.account AND r.region=p.region AND r.name=p.name)),0)",params![ctx.account,ctx.region,except],|r|r.get(0))?)
}
fn requested(
    db: &Connection,
    ctx: &Context,
    name: &str,
    except: Option<&str>,
) -> Result<i64, Error> {
    Ok(db.query_row("SELECT COALESCE(SUM(json_extract(document,'$.RequestedProvisionedConcurrentExecutions')),0) FROM lambda_provisioned_concurrency WHERE account=?1 AND region=?2 AND name=?3 AND (?4 IS NULL OR qualifier!=?4)",params![ctx.account,ctx.region,name,except],|r|r.get(0))?)
}

pub(super) fn reserved(
    db: &Connection,
    ctx: &Context,
    name: &str,
    qualifier: &str,
    method: &Method,
    input: &Value,
) -> Result<Response, Error> {
    if qualifier != "$LATEST" {
        return Err(invalid("Concurrency applies to unqualified functions"));
    }
    if !exists(db, ctx, name, "$LATEST")? {
        return Err(not_found("Function not found"));
    }
    match *method {
        Method::GET => Ok(axum::Json(
            reservation(db, ctx, name)?
                .map_or(json!({}), |n| json!({"ReservedConcurrentExecutions":n})),
        )
        .into_response()),
        Method::PUT => {
            let count = input["ReservedConcurrentExecutions"]
                .as_i64()
                .filter(|n| (0..=i32::MAX as i64).contains(n))
                .ok_or_else(|| {
                    invalid("ReservedConcurrentExecutions must be a nonnegative 32-bit integer")
                })?;
            if count < requested(db, ctx, name, None)? {
                return Err(invalid(
                    "Reserved concurrency cannot be less than provisioned concurrency",
                ));
            }
            if count + committed_capacity(db, ctx, Some(name))? > 900 {
                return Err(Error::new(
                    "LimitExceededException",
                    "Specified ReservedConcurrentExecutions for function decreases account's UnreservedConcurrentExecution below its minimum value of [100].",
                ));
            }
            db.execute("INSERT INTO lambda_reserved_concurrency(account,region,name,reserved) VALUES(?1,?2,?3,?4) ON CONFLICT(account,region,name) DO UPDATE SET reserved=excluded.reserved",params![ctx.account,ctx.region,name,count])?;
            Ok(axum::Json(json!({"ReservedConcurrentExecutions":count})).into_response())
        }
        Method::DELETE => {
            db.execute("DELETE FROM lambda_reserved_concurrency WHERE account=?1 AND region=?2 AND name=?3",params![ctx.account,ctx.region,name])?;
            Ok(StatusCode::NO_CONTENT.into_response())
        }
        _ => Err(Error::unsupported("Lambda concurrency method")),
    }
}

pub(super) fn alias_update(
    db: &Connection,
    ctx: &Context,
    name: &str,
    alias: &str,
    document: &Value,
) -> Result<(), Error> {
    let present: bool=db.query_row("SELECT EXISTS(SELECT 1 FROM lambda_provisioned_concurrency WHERE account=?1 AND region=?2 AND name=?3 AND qualifier=?4)",params![ctx.account,ctx.region,name,alias],|r|r.get(0))?;
    if !present {
        return Ok(());
    }
    if document["RoutingConfig"]["AdditionalVersionWeights"]
        .as_object()
        .is_some_and(|v| !v.is_empty())
    {
        return Err(invalid(
            "Weighted aliases are not supported for provisioned concurrency",
        ));
    }
    let version = required(document, "FunctionVersion")?;
    version_conflict(db, ctx, name, alias, version)?;
    db.execute("UPDATE lambda_provisioned_concurrency SET version=?5,generation=?6,document=json_remove(json_set(document,'$.Status','IN_PROGRESS','$.LastModified',?7),'$.StatusReason') WHERE account=?1 AND region=?2 AND name=?3 AND qualifier=?4 AND version!=?5",params![ctx.account,ctx.region,name,alias,version,uuid::Uuid::new_v4().to_string(),chrono::Utc::now().to_rfc3339()])?;
    Ok(())
}
fn version_conflict(
    db: &Connection,
    ctx: &Context,
    name: &str,
    qualifier: &str,
    version: &str,
) -> Result<(), Error> {
    let used:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM lambda_provisioned_concurrency WHERE account=?1 AND region=?2 AND name=?3 AND qualifier!=?4 AND version=?5)",params![ctx.account,ctx.region,name,qualifier,version],|r|r.get(0))?;
    if used {
        return Err(conflict(
            "The version already has a provisioned concurrency configuration through another qualifier",
        ));
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn provisioned(
    store: &Store,
    runtimes: &Runtimes,
    ctx: &Context,
    method: &Method,
    uri: &Uri,
    parts: &[String],
    body: &[u8],
) -> Result<Response, Error> {
    let query: BTreeMap<String, String> =
        url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
            .into_owned()
            .collect();
    let (name, qualifier) = resolve(ctx, &parts[2], query.get("Qualifier").map(String::as_str))?;
    let list = *method == Method::GET && query.get("List").is_some_and(|v| v == "ALL");
    let retry_generation = if *method == Method::PUT {
        let generation=store.lock()?.query_row("SELECT generation FROM lambda_provisioned_concurrency WHERE account=?1 AND region=?2 AND name=?3 AND qualifier=?4",params![ctx.account,ctx.region,name,qualifier],|r|r.get::<_,String>(0)).optional()?;
        if let Some(generation) = generation {
            if runtimes.provisioned_failed(&generation).await {
                Some(generation)
            } else {
                None
            }
        } else {
            None
        }
    } else {
        None
    };
    let (rows, status) = {
        let db = store.lock()?;
        if !exists(&db, ctx, &name, "$LATEST")? {
            return Err(not_found("Function not found"));
        }
        if list {
            if qualifier != "$LATEST" {
                return Err(invalid("List requires an unqualified function"));
            }
            let mut statement=db.prepare("SELECT qualifier,generation,document FROM lambda_provisioned_concurrency WHERE account=?1 AND region=?2 AND name=?3 ORDER BY qualifier")?;
            (
                statement
                    .query_map(params![ctx.account, ctx.region, name], |r| {
                        Ok((
                            r.get::<_, String>(0)?,
                            r.get::<_, String>(1)?,
                            r.get::<_, String>(2)?,
                        ))
                    })?
                    .collect::<Result<Vec<_>, _>>()?,
                StatusCode::OK,
            )
        } else {
            if qualifier == "$LATEST" {
                return Err(invalid(
                    "Provisioned concurrency requires a published version or alias",
                ));
            }
            let version = aliases::version(&db, ctx, &name, &qualifier, false)?;
            if !exists(&db, ctx, &name, &version)? {
                return Err(not_found("Function version not found"));
            }
            match *method {
                Method::DELETE => {
                    db.execute("DELETE FROM lambda_provisioned_concurrency WHERE account=?1 AND region=?2 AND name=?3 AND qualifier=?4",params![ctx.account,ctx.region,name,qualifier])?;
                    return Ok(StatusCode::NO_CONTENT.into_response());
                }
                Method::GET => {
                    let row=db.query_row("SELECT generation,document FROM lambda_provisioned_concurrency WHERE account=?1 AND region=?2 AND name=?3 AND qualifier=?4",params![ctx.account,ctx.region,name,qualifier],|r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?))).optional()?.ok_or_else(||{
                        let mut error=Error::new("ProvisionedConcurrencyConfigNotFoundException","No provisioned concurrency configuration found");error.status=StatusCode::NOT_FOUND;error
                    })?;
                    (vec![(qualifier.clone(), row.0, row.1)], StatusCode::OK)
                }
                Method::PUT => {
                    let input: Value = serde_json::from_slice(body)
                        .map_err(|_| invalid("Invalid JSON request"))?;
                    let raw = &input["ProvisionedConcurrentExecutions"];
                    let kind = match raw {
                        Value::String(_) => Some("STRING_VALUE"),
                        Value::Bool(true) => Some("TRUE_VALUE"),
                        Value::Bool(false) => Some("FALSE_VALUE"),
                        _ => None,
                    };
                    if let Some(kind) = kind {
                        return Err(Error::new(
                            "SerializationException",
                            format!("{kind} can not be converted to an Integer"),
                        ));
                    }
                    let count=input["ProvisionedConcurrentExecutions"].as_i64().filter(|n|*n>0 && *n<=900).ok_or_else(||invalid("ProvisionedConcurrentExecutions must be an integer between 1 and 900"))?;
                    if !qualifier.bytes().all(|b|b.is_ascii_digit()) && aliases::get(&db,ctx,&name,&qualifier)?["RoutingConfig"]["AdditionalVersionWeights"].as_object().is_some_and(|v|!v.is_empty()) {return Err(invalid("Weighted aliases are not supported for provisioned concurrency"));}
                    version_conflict(&db, ctx, &name, &qualifier, &version)?;
                    let total = count + requested(&db, ctx, &name, Some(&qualifier))?;
                    if let Some(reserved) = reservation(&db, ctx, &name)? {
                        if total > reserved {
                            return Err(invalid(
                                "Provisioned concurrency cannot exceed reserved concurrency",
                            ));
                        }
                    } else if total + committed_capacity(&db, ctx, Some(&name))? > 900 {
                        return Err(invalid(
                            "At least 100 unreserved concurrent executions must remain available",
                        ));
                    }
                    let previous=db.query_row("SELECT generation,document,version FROM lambda_provisioned_concurrency WHERE account=?1 AND region=?2 AND name=?3 AND qualifier=?4",params![ctx.account,ctx.region,name,qualifier],|r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,String>(2)?))).optional()?;
                    let previous = previous.filter(|(generation, document, old)| {
                        retry_generation.as_ref() != Some(generation)
                            && old == &version
                            && serde_json::from_str::<Value>(document).is_ok_and(|v| {
                                v["RequestedProvisionedConcurrentExecutions"] == count
                                    && v["Status"] != "FAILED"
                            })
                    });
                    let (generation, document) = if let Some((generation, document, _)) = previous {
                        (generation, document)
                    } else {
                        let generation = uuid::Uuid::new_v4().to_string();
                        let document=json!({"RequestedProvisionedConcurrentExecutions":count,"Status":"IN_PROGRESS","LastModified":chrono::Utc::now().to_rfc3339()}).to_string();
                        db.execute("INSERT INTO lambda_provisioned_concurrency(account,region,name,qualifier,version,generation,document) VALUES(?1,?2,?3,?4,?5,?6,?7) ON CONFLICT(account,region,name,qualifier) DO UPDATE SET version=excluded.version,generation=excluded.generation,document=excluded.document",params![ctx.account,ctx.region,name,qualifier,version,generation,document])?;
                        (generation, document)
                    };
                    (
                        vec![(qualifier.clone(), generation, document)],
                        StatusCode::ACCEPTED,
                    )
                }
                _ => return Err(Error::unsupported("Lambda provisioned concurrency method")),
            }
        }
    };
    let mut values = Vec::new();
    for (qualifier, generation, document) in rows {
        let mut value: Value = serde_json::from_str(&document)?;
        runtimes.provisioned_status(&generation, &mut value).await;
        if list {
            value["FunctionArn"] = json!(function_arn(ctx, &name, &qualifier));
        }
        values.push(value);
    }
    Ok((
        status,
        axum::Json(if list {
            page(values, "ProvisionedConcurrencyConfigs", &query)?
        } else {
            values.remove(0)
        }),
    )
        .into_response())
}

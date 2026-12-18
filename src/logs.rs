//! Persistent CloudWatch Logs groups, streams and event ingestion.
use crate::{Context, Error, Store};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
mod account_policies;
mod anomalies;
mod authorization;
mod definitions;
mod delivery;
#[cfg(any(feature="cloudfront",feature="eventbridge"))]
pub(crate) mod vended;
mod destinations;
#[cfg(feature = "discovery")]
mod discovered;
mod encryption;
mod events;
mod transformers;
mod indexes;
mod exports;
mod imports;
pub use exports::start_worker as start_export_worker;
#[cfg(feature="discovery")]
pub use exports::start_worker_bound as start_export_worker_discovered;
mod emf;
mod filter;
mod fields;
mod aggregate;
mod sources;
mod storage_tier;
mod syslog;
mod live;
pub mod otlp;
mod lookup;
pub use live::start as start_live_tail;
mod insights;
mod metrics;
mod policies;
mod scheduled;
pub use crate::native_logs::read_output;
#[cfg(any(feature = "ec2", feature = "rds", feature = "elasticache"))]
pub use crate::native_logs::reclaim_output;
pub use insights::start_worker as start_query_worker;
#[cfg(feature = "discovery")]
pub use insights::start_worker_discovered as start_query_worker_discovered;
mod subscriptions;
#[cfg(feature = "discovery")]
pub use metrics::publish_discovered as publish_metrics_discovered;
#[cfg(feature = "discovery")]
pub use subscriptions::deliver_discovered as deliver_subscriptions_discovered;
pub use subscriptions::tick as deliver_subscriptions;

/// Handle Logs requests with separately running destinations.
#[cfg(feature = "discovery")]
pub async fn handle_discovered(
    store: &Store,
    services: Option<&crate::discovery::Discovery>,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let caller = authorization::resolve(store, services, ctx).await?;
    let ctx = &caller;
    authorization::check(&*store.lock()?, ctx, action, input)?;
    if action == "CreateImportTask" && let Some(services) = services {
        match services.endpoint("cloudtrail") {
            Ok(_) => return imports::create_discovered(store,ctx,input,services).await,
            Err(e) if e.code=="ServiceDisabled" => (),
            Err(e) => return Err(e),
        }
    }
    if matches!(
        action,
        "CreateLogGroup"
            | "AssociateKmsKey"
            | "PutLogEvents"
            | "GetLogEvents"
            | "FilterLogEvents"
            | "GetLogRecord"
    ) {
        return discovered::handle(store, services, ctx, action, input).await;
    }
    if action == "PutAccountPolicy" && input["policyType"] == "SUBSCRIPTION_FILTER_POLICY" {
        return subscriptions::accounts::put_discovered(store, services, ctx, input).await;
    }
    if action == "PutDestination" {
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        authorization::check(&tx, ctx, action, input)?;
        let result = destinations::handle(&tx, ctx, action, input, services.is_some())?;
        tx.commit()?;
        return Ok(result);
    }
    if action == "PutMetricFilter" {
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        let value = metrics::handle_bound(&tx, ctx, action, input, services.is_some())?;
        tx.commit()?;
        return Ok(value);
    }
    subscriptions::handle_discovered(store, services, ctx, action, input).await
}

/// Open CloudWatch Logs without enabling other service modules.
pub fn router(
    data: impl AsRef<std::path::Path>,
) -> Result<axum::Router, Box<dyn std::error::Error>> {
    router_bound(
        data,
        #[cfg(feature = "discovery")]
        None,
    )
}

#[cfg(feature = "discovery")]
pub fn router_discovered(
    data: impl AsRef<std::path::Path>,
    services: crate::discovery::Discovery,
) -> Result<axum::Router, Box<dyn std::error::Error>> {
    router_bound(data, Some(services))
}

fn router_bound(
    data: impl AsRef<std::path::Path>,
    #[cfg(feature = "discovery")] services: Option<crate::discovery::Discovery>,
) -> Result<axum::Router, Box<dyn std::error::Error>> {
    use axum::{
        body::Bytes,
        extract::{DefaultBodyLimit, State},
        http::{HeaderMap, Method, Uri},
        response::IntoResponse,
    };
    let store = std::sync::Arc::new(Store::open(data.as_ref())?);
    let queries = std::sync::Arc::new(std::sync::Once::new());
    if tokio::runtime::Handle::try_current().is_ok() {
        queries.call_once(|| {
            exports::start_worker_bound(&store, #[cfg(feature="discovery")] services.clone());
            insights::start_worker_bound(
                &store,
                #[cfg(feature = "discovery")]
                services.clone(),
            );
        });
    }
    #[cfg(feature = "cloudwatch")]
    publish_metrics(&store)?;
    Ok(axum::Router::new()
        .fallback(
            move |State(store): State<std::sync::Arc<Store>>,
                  method: Method,
                  uri: Uri,
                  headers: HeaderMap,
                  body: Bytes| {
                let queries = queries.clone();
                #[cfg(feature = "discovery")]
                let services = services.clone();
                async move {
                    queries.call_once(|| {
                        exports::start_worker_bound(&store, #[cfg(feature="discovery")] services.clone());
                        insights::start_worker_bound(
                            &store,
                            #[cfg(feature = "discovery")]
                            services.clone(),
                        );
                    });
                    let result = async {
                        if method != Method::POST {
                            return Err(Error::unsupported("Logs HTTP method"));
                        }
                        #[cfg(feature = "discovery")]
                        if let Some(action) = headers.get("x-amz-target").and_then(|v|v.to_str().ok()).and_then(|v|v.strip_prefix("AwsEmulatedTagging.")) {
                            let input: Value = serde_json::from_slice(&body)?;
                            if input["Service"] != "logs" { return Err(Error::unsupported("Logs catalog request")); }
                            let mut ctx = Context::from_request(&headers, &uri, "");
                            ctx.resolve_credentials_discovered(&store, services.as_ref(), &headers, &uri).await?;
                            return crate::tagging_catalog::handle(&store, &ctx, action, &input, services.as_ref()).await.map(|value| axum::Json(value).into_response());
                        }
                        if uri.path() == "/v1/logs" {
                            let mut ctx = Context::from_request(&headers, &uri, "");
                            #[cfg(feature = "discovery")]
                            ctx.resolve_credentials_discovered(&store, services.as_ref(), &headers, &uri).await?;
                            #[cfg(not(feature = "discovery"))]
                            ctx.resolve_credentials(&store,&headers,&uri)?;
                            return otlp::ingest(&store,&ctx,&headers,&body,
                                #[cfg(feature = "discovery")] services.as_ref()).await;
                        }
                        let action = headers
                            .get("x-amz-target")
                            .and_then(|v| v.to_str().ok())
                            .and_then(|v| {
                                v.strip_prefix("Logs_20140328.")
                                    .or_else(|| v.strip_prefix("Logs."))
                                    .or_else(|| (v == "AwsEmulatedLogs.CreateLogStream").then_some("CreateLogStream"))
                            })
                            .ok_or_else(|| invalid("Missing Logs action"))?;
                        let input: Value = serde_json::from_slice(&body)?;
                        let mut ctx = Context::from_request(&headers, &uri, "");
                        #[cfg(feature = "discovery")]
                        {
                            ctx.resolve_credentials_discovered(
                                &store,
                                services.as_ref(),
                                &headers,
                                &uri,
                            )
                            .await?;
                            if action == "GetLogObject" { return otlp::get(&store, &ctx, &input, services.as_ref()).await; }
                            if action == "StartLiveTail" { return start_live_tail(store.clone(), &ctx, &input, services.as_ref()).await; }
                            handle_discovered(&store, services.as_ref(), &ctx, action, &input).await.map(|value| axum::Json(value).into_response())
                        }
                        #[cfg(not(feature = "discovery"))]
                        {
                            ctx.resolve_credentials(&store, &headers, &uri)?;
                            if action == "GetLogObject" { return otlp::get(&store, &ctx, &input).await; }
                            if action == "StartLiveTail" { return start_live_tail(store.clone(), &ctx, &input).await; }
                            handle(&store, &ctx, action, &input).map(|value| axum::Json(value).into_response())
                        }
                    }
                    .await;
                    let mut response = match result {
                        Ok(response) => response,
                        Err(error) => error.json_response(),
                    };
                    if uri.path() != "/v1/logs" && response.headers().get("content-type").is_none_or(|v| v != "application/vnd.amazon.eventstream") {
                    response.headers_mut().insert(
                        "content-type",
                        "application/x-amz-json-1.1".parse().expect("content type"),
                    );
                    }
                    response.headers_mut().insert(
                        "x-amzn-requestid",
                        crate::request_metadata::id()
                            .parse()
                            .expect("request ID"),
                    );
                    response
                }
            },
        )
        .layer(axum::middleware::from_fn(crate::request_metadata::capture))
        // JSON escaping can expand a 10 MiB lookup CSV body up to sixfold.
        .layer(DefaultBodyLimit::max(64 * 1024 * 1024))
        .with_state(store))
}

pub fn handle(store: &Store, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let result = dispatch(&tx, ctx, action, input)?;
    tx.commit()?;
    Ok(result)
}

/// Handle a Logs action within the caller's transaction.
pub fn dispatch(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    dispatch_prepared(db, ctx, action, input, None, None)
}

fn dispatch_prepared(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
    validated: Option<&encryption::ValidatedKey>,
    prepared: Option<&encryption::Decryption>,
) -> Result<Value, Error> {
    authorization::check(db, ctx, action, input)?;
    if !input.is_object() {
        return Err(invalid("Input must be an object"));
    }
    expire_events(db, ctx)?;
    let result = match action {
        "CreateLogAnomalyDetector"|"DeleteLogAnomalyDetector"|"GetLogAnomalyDetector"|"ListAnomalies"|"ListLogAnomalyDetectors"|"UpdateAnomaly"|"UpdateLogAnomalyDetector"=>anomalies::handle(db,ctx,action,input)?,
        "TagResource"|"UntagResource"|"ListTagsForResource" if input["resourceArn"].as_str().is_some_and(|arn|arn.contains(":anomaly-detector:"))=>anomalies::handle(db,ctx,action,input)?,
        "GetStorageTierPolicy" | "PutStorageTierPolicy" => storage_tier::handle(db,ctx,action,input)?,
        "PutSyslogConfiguration" | "DeleteSyslogConfiguration" | "ListSyslogConfigurations" => syslog::handle(db,ctx,action,input)?,
        "CreateLookupTable" | "UpdateLookupTable" | "DeleteLookupTable" | "GetLookupTable" | "DescribeLookupTables" => lookup::handle(db,ctx,action,input)?,
        "TagResource" | "UntagResource" | "ListTagsForResource"
            if input["resourceArn"].as_str().is_some_and(|arn|arn.contains(":lookup-table:")) => lookup::handle(db,ctx,action,input)?,
        "CreateScheduledQuery" | "UpdateScheduledQuery" | "DeleteScheduledQuery" | "GetScheduledQuery" | "ListScheduledQueries" | "GetScheduledQueryHistory" => scheduled::handle(db,ctx,action,input)?,
        "TagResource" | "UntagResource" | "ListTagsForResource"
            if input["resourceArn"].as_str().is_some_and(|arn|arn.contains(":scheduled-query:")) => scheduled::handle(db,ctx,action,input)?,
        "CreateImportTask" | "DescribeImportTasks" | "DescribeImportTaskBatches" | "CancelImportTask" => imports::handle(db,ctx,action,input)?,
        "CreateExportTask" | "DescribeExportTasks" | "CancelExportTask" => exports::handle(db,ctx,action,input)?,
        "CreateLogGroup" => {
            let name = required(input, "logGroupName")?;
            valid_group(name)?;
            let key = input
                .get("kmsKeyId")
                .filter(|v| !v.is_null())
                .map(|value| {
                    encryption::key(
                        db,
                        ctx,
                        value
                            .as_str()
                            .ok_or_else(|| invalid("kmsKeyId must be a string"))?,
                        validated,
                    )
                })
                .transpose()?;
            let class = log_group_class(input)?.unwrap_or("STANDARD");
            let protected = boolean(input, "deletionProtectionEnabled", false)?;
            let tags = input.get("tags").cloned().unwrap_or(json!({}));
            valid_tags(&tags)?;
            create_group(db, ctx, name, class, protected, key, &tags, validated.is_some_and(|v|v.remote))?;
            json!({})
        }
        "AssociateKmsKey" | "DisassociateKmsKey" => {
            encryption::associate(db, ctx, action, input, validated)?
        }
        "DescribeLogGroups" | "ListLogGroups" => describe_groups(db, ctx, action, input)?,
        "GetLogGroupFields" => fields::describe(db, ctx, input, prepared)?,
        "GetLogFields" => sources::describe(db, ctx, input)?,
        "ListAggregateLogGroupSummaries" => aggregate::list(db,ctx,input)?,
        "DeleteLogGroup" => {
            let (id, group) = group(db, ctx, required(input, "logGroupName")?)?;
            if group["deletionProtectionEnabled"] == true {
                return Err(Error::new(
                    "ValidationException",
                    "Log group has deletion protection enabled",
                ));
            }
            db.execute("DELETE FROM logs_groups WHERE id=?1", [id])?;
            json!({})
        }
        "PutRetentionPolicy" | "DeleteRetentionPolicy" | "PutLogGroupDeletionProtection" => {
            let name = required(
                input,
                if action == "PutLogGroupDeletionProtection" {
                    "logGroupIdentifier"
                } else {
                    "logGroupName"
                },
            )?;
            let (id, mut value) = group(db, ctx, name)?;
            match action {
                "PutRetentionPolicy" => {
                    let days = input["retentionInDays"]
                        .as_u64()
                        .ok_or_else(|| invalid("Invalid retentionInDays"))?;
                    if ![
                        1, 3, 5, 7, 14, 30, 60, 90, 120, 150, 180, 365, 400, 545, 731, 1096, 1827,
                        2192, 2557, 2922, 3288, 3653,
                    ]
                    .contains(&days)
                    {
                        return Err(invalid("Invalid retentionInDays"));
                    }
                    value["retentionInDays"] = json!(days);
                }
                "DeleteRetentionPolicy" => {
                    value
                        .as_object_mut()
                        .expect("group")
                        .remove("retentionInDays");
                }
                _ => {
                    if !input["deletionProtectionEnabled"].is_boolean() {
                        return Err(invalid("deletionProtectionEnabled is required"));
                    }
                    value["deletionProtectionEnabled"] = input["deletionProtectionEnabled"].clone();
                }
            }
            db.execute(
                "UPDATE logs_groups SET document=?2 WHERE id=?1",
                params![id, value.to_string()],
            )?;
            json!({})
        }
        "PutAccountPolicy" | "DescribeAccountPolicies" | "DeleteAccountPolicy" => {
            account_policies::handle(db, ctx, action, input)?
        }
        "PutDestination" | "PutDestinationPolicy" | "DeleteDestination" | "DescribeDestinations" => {
            destinations::handle(db, ctx, action, input, false)?
        }
        "TagResource" | "UntagResource" | "ListTagsForResource"
            if input["resourceArn"].as_str().is_some_and(destinations::is_resource) => {
                destinations::handle(db, ctx, action, input, false)?
            }
        "TagResource" | "UntagResource" | "ListTagsForResource"
            if input["resourceArn"].as_str().is_some_and(delivery::is_resource) => {
                delivery::handle(db, ctx, action, input)?
            }
        "TagLogGroup"
        | "UntagLogGroup"
        | "ListTagsLogGroup"
        | "TagResource"
        | "UntagResource"
        | "ListTagsForResource" => {
            let modern = matches!(
                action,
                "TagResource" | "UntagResource" | "ListTagsForResource"
            );
            let name = required(
                input,
                if modern {
                    "resourceArn"
                } else {
                    "logGroupName"
                },
            )?;
            if modern && !name.starts_with("arn:") {
                return Err(not_found());
            }
            let (id, _) = group(db, ctx, name)?;
            let tags: String =
                db.query_row("SELECT tags FROM logs_groups WHERE id=?1", [&id], |r| {
                    r.get(0)
                })?;
            let mut tags: Value = serde_json::from_str(&tags)?;
            if action.starts_with("List") {
                json!({"tags":tags})
            } else {
                if action.starts_with("Untag") {
                    let keys = input[if modern { "tagKeys" } else { "tags" }]
                        .as_array()
                        .ok_or_else(|| invalid("Tag keys are required"))?;
                    if keys.len() > 50 {
                        return Err(invalid("Too many tag keys"));
                    }
                    for key in keys {
                        tags.as_object_mut().expect("tags").remove(
                            key.as_str()
                                .ok_or_else(|| invalid("Tag keys must be strings"))?,
                        );
                    }
                } else {
                    valid_tags(&input["tags"])?;
                    for (key, value) in input["tags"].as_object().expect("tags") {
                        tags[key] = value.clone();
                    }
                    valid_tags(&tags)?;
                }
                db.execute(
                    "UPDATE logs_groups SET tags=?2 WHERE id=?1",
                    params![id, tags.to_string()],
                )?;
                json!({})
            }
        }
        "CreateLogStream" => {
            let (group_id, group) = group(db, ctx, required(input, "logGroupName")?)?;
            let name = required(input, "logStreamName")?;
            valid_stream(name)?;
            let document = json!({"logStreamName":name,"creationTime":now(),"arn":format!("{}:log-stream:{name}",required(&group,"logGroupArn")?),"storedBytes":0});
            if db.execute(
                "INSERT OR IGNORE INTO logs_streams(id,group_id,name,document) VALUES(?1,?2,?3,?4)",
                params![
                    uuid::Uuid::new_v4().to_string(),
                    group_id,
                    name,
                    document.to_string()
                ],
            )? == 0
            {
                return Err(Error::new(
                    "ResourceAlreadyExistsException",
                    "Log stream already exists",
                ));
            }
            json!({})
        }
        "DeleteLogStream" => {
            valid_stream(required(input, "logStreamName")?)?;
            let (group_id, _) = group(db, ctx, required(input, "logGroupName")?)?;
            let (id, _) = stream(db, &group_id, required(input, "logStreamName")?)?;
            db.execute("DELETE FROM logs_streams WHERE id=?1", [id])?;
            json!({})
        }
        "DescribeLogStreams" => describe_streams(db, ctx, input)?,
        "PutLogEvents" => events::put(db, ctx, input, Vec::new(), false)?,
        "PutIndexPolicy" | "DeleteIndexPolicy" | "DescribeIndexPolicies" | "DescribeFieldIndexes" => indexes::handle(db,ctx,action,input)?,
        "PutTransformer" | "GetTransformer" | "DeleteTransformer" | "TestTransformer" => transformers::handle(db,ctx,action,input)?,
        "TestMetricFilter" => filter::test(input)?,
        "PutMetricFilter" | "DescribeMetricFilters" | "DeleteMetricFilter" => {
            metrics::handle(db, ctx, action, input)?
        }
        "PutSubscriptionFilter" | "DescribeSubscriptionFilters" | "DeleteSubscriptionFilter" => {
            subscriptions::handle(db, ctx, action, input)?
        }
        "StartQuery" | "GetQueryResults" | "StopQuery" | "DescribeQueries" | "ListLogGroupsForQuery" => {
            insights::handle(db, ctx, action, input)?
        }
        "PutResourcePolicy" | "DescribeResourcePolicies" | "DeleteResourcePolicy" => {
            policies::handle(db, ctx, action, input)?
        }
        "PutQueryDefinition" | "DescribeQueryDefinitions" | "DeleteQueryDefinition" => {
            definitions::handle(db, ctx, action, input)?
        }
        "DescribeConfigurationTemplates" | "PutDeliverySource" | "GetDeliverySource" | "DeleteDeliverySource" | "DescribeDeliverySources"
        | "PutDeliveryDestination" | "GetDeliveryDestination" | "DeleteDeliveryDestination"
        | "PutDeliveryDestinationPolicy" | "GetDeliveryDestinationPolicy" | "DeleteDeliveryDestinationPolicy"
        | "DescribeDeliveryDestinations" | "CreateDelivery" | "GetDelivery"
        | "UpdateDeliveryConfiguration" | "DeleteDelivery" | "DescribeDeliveries" => {
            delivery::handle(db, ctx, action, input)?
        }
        "GetDataProtectionPolicy" => {
            // Floci deliberately reports no policy even for a missing group.
            // Account-level policies do not create a group-level policy here.
            let mut result = json!({});
            if let Some(identifier) = data_protection_identifier(input) {
                let name = identifier
                    .split_once(":log-group:")
                    .map(|(_, name)| name.strip_suffix(":*").unwrap_or(name))
                    .unwrap_or(&identifier);
                result["logGroupIdentifier"] = json!(name);
            }
            result
        }
        "GetLogRecord" => insights::record(db, ctx, input, prepared)?,
        "GetLogEvents" | "FilterLogEvents" => events::read(db, ctx, action, input, prepared)?,
        _ => return Err(Error::unsupported(action)),
    };
    Ok(result)
}

fn expire_events(db: &Connection, ctx: &Context) -> Result<(), Error> {
    // Expiration is immediate locally; AWS can retain expired storage for up to 72 hours.
    // Only streams whose oldest event crossed the cutoff need an indexed range delete.
    let mut expired = db.prepare(
        "SELECT s.id, ?3-json_extract(g.document,'$.retentionInDays')*86400000 AS cutoff
         FROM logs_groups g JOIN logs_streams s ON s.group_id=g.id
         WHERE g.account=?1 AND g.region=?2 AND json_extract(g.document,'$.retentionInDays') IS NOT NULL
           AND json_extract(s.document,'$.firstEventTimestamp') < cutoff",
    )?;
    let streams = expired.query_map(params![ctx.account, ctx.region, now()], |r| {
        Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?))
    })?.collect::<Result<Vec<_>, _>>()?;
    if streams.is_empty() { return Ok(()); }
    let mut delete = db.prepare("DELETE FROM logs_events WHERE stream_id=?1 AND timestamp < ?2")?;
    let mut refresh = db.prepare(
        "UPDATE logs_streams SET document=CASE WHEN first IS NULL
            THEN json_remove(document,'$.firstEventTimestamp','$.lastEventTimestamp')
            ELSE json_set(document,'$.firstEventTimestamp',first) END
         FROM (SELECT min(timestamp) AS first FROM logs_events WHERE stream_id=?1)
         WHERE id=?1",
    )?;
    for (stream, cutoff) in streams {
        delete.execute(params![stream, cutoff])?;
        refresh.execute([stream])?;
    }
    Ok(())
}

fn log_group_class(input: &Value) -> Result<Option<&str>, Error> {
    let Some(value) = input.get("logGroupClass").filter(|value| !value.is_null()) else {
        return Ok(None);
    };
    let class = value
        .as_str()
        .ok_or_else(|| invalid("logGroupClass must be a string."))?;
    if !matches!(class, "STANDARD" | "INFREQUENT_ACCESS" | "DELIVERY") {
        return Err(invalid(format!("1 validation error detected: Value '{class}' at 'logGroupClass' failed to satisfy constraint: Member must satisfy enum value set: [STANDARD, INFREQUENT_ACCESS, DELIVERY]")));
    }
    Ok(Some(class))
}

fn data_protection_identifier(input: &Value) -> Option<String> {
    // Match the pinned handler's JsonNode.asText(null) and name-first alias.
    let text = |value: &Value| match value {
        Value::Null => None,
        Value::String(value) => Some(value.clone()),
        Value::Bool(_) | Value::Number(_) => Some(value.to_string()),
        _ => Some(String::new()),
    };
    text(&input["logGroupName"])
        .filter(|name| !name.trim().is_empty())
        .or_else(|| text(&input["logGroupIdentifier"]))
}

fn describe_groups(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let listing = action == "ListLogGroups";
    if listing && input.get("fieldIndexNames").is_some() {
        return Err(Error::unsupported(
            "Log group field-index filters",
        ));
    }
    if input["includeLinkedAccounts"] == true || input.get("accountIdentifiers").is_some() {
        return Err(Error::unsupported("Linked-account log groups"));
    }
    let prefix = optional(input, "logGroupNamePrefix")?;
    let pattern = optional(input, "logGroupNamePattern")?;
    if prefix.is_some() && pattern.is_some() {
        return Err(invalid("Specify a name prefix or pattern, not both"));
    }
    let expression = if listing {fields::name_pattern(pattern)?} else {None};
    let data_sources = if listing {aggregate::patterns(input)?} else {(vec![],vec![])};
    let tags = if listing {
        fields::tag_filters(input)?
    } else {
        Vec::new()
    };
    let class = if listing && input["logGroupClass"] == "ESSENTIALS" {
        Some("ESSENTIALS")
    } else {
        log_group_class(input)?
    };
    let identifiers = input
        .get("logGroupIdentifiers")
        .map(|v| {
            v.as_array()
                .ok_or_else(|| invalid("Invalid logGroupIdentifiers"))
        })
        .transpose()?;
    if identifiers.is_some_and(|v| v.is_empty() || v.len() > 50 || v.iter().any(|v| !v.is_string()))
    {
        return Err(invalid("Invalid logGroupIdentifiers"));
    }
    let mut statement = db.prepare(
        "SELECT name,document,tags FROM logs_groups WHERE account=?1 AND region=?2 ORDER BY name",
    )?;
    let rows = statement
        .query_map(params![ctx.account, ctx.region], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    let mut values = Vec::new();
    for (name, document, saved_tags) in rows {
        let mut value: Value = serde_json::from_str(&document)?;
        if value["logGroupClass"].is_null() {
            value["logGroupClass"] = json!("STANDARD");
        }
        if prefix.is_some_and(|p| !name.starts_with(p))
            || if listing {
                expression.as_ref().is_some_and(|p| !p.is_match(&name))
            } else {
                pattern.is_some_and(|p| !name.contains(p))
            }
            || class.is_some_and(|c| value["logGroupClass"] != c)
        {
            continue;
        }
        if !tags.is_empty() || !data_sources.0.is_empty() || !data_sources.1.is_empty() {
            let saved_tags:Value=serde_json::from_str(&saved_tags)?;
            if !fields::matches_tags(&tags,&saved_tags) || !aggregate::matches(&data_sources,&saved_tags) {continue;}
        }
        if identifiers.is_some_and(|ids| {
            !ids.iter()
                .any(|v| v == &name || v == &value["logGroupArn"] || v == &value["arn"])
        }) {
            continue;
        }
        if listing {
            value = json!({"logGroupName":value["logGroupName"],"logGroupArn":value["logGroupArn"],"logGroupClass":value["logGroupClass"]});
        } else if pattern.is_some() {
            value = json!({"logGroupName":value["logGroupName"],"creationTime":value["creationTime"],"arn":value["arn"]});
        }
        values.push((name, value));
    }
    let mut result = page(ctx, action, input, "", values, "logGroups", false)?;
    // Count payload bytes only for the returned page. Pattern searches omit these
    // fields, so skip their aggregates entirely.
    if !listing && pattern.is_none() {
        for value in result["logGroups"].as_array_mut().expect("log groups") {
            let (id, _) = group(db, ctx, required(value, "logGroupName")?)?;
            let size:i64=db.query_row("SELECT COALESCE(SUM(COALESCE(message_bytes,length(CAST(message AS BLOB)))),0) FROM logs_events e JOIN logs_streams s ON s.id=e.stream_id WHERE s.group_id=?1",[&id],|r|r.get(0))?;
            value["storedBytes"] = json!(size);
            value["metricFilterCount"] = json!(db.query_row(
                "SELECT count(*) FROM logs_metric_filters WHERE group_id=?1",
                [&id],
                |r| r.get::<_, i64>(0)
            )?);
        }
    }
    Ok(result)
}
fn describe_streams(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let (id, _) = selected_group(db, ctx, input)?;
    let prefix = optional(input, "logStreamNamePrefix")?;
    let order = optional(input, "orderBy")?.unwrap_or("LogStreamName");
    if !matches!(order, "LogStreamName" | "LastEventTime")
        || (prefix.is_some() && order == "LastEventTime")
    {
        return Err(invalid("Invalid stream ordering with prefix"));
    }
    let descending = boolean(input, "descending", false)?;
    let mut statement =
        db.prepare("SELECT name,document FROM logs_streams WHERE group_id=?1 ORDER BY name")?;
    let rows = statement
        .query_map([&id], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    let mut values = Vec::new();
    for (name, document) in rows {
        if prefix.is_some_and(|prefix| !name.starts_with(prefix)) {
            continue;
        }
        let value: Value = serde_json::from_str(&document)?;
        let key = if order == "LogStreamName" {
            name
        } else {
            format!(
                "{:020}:{name}",
                value["lastEventTimestamp"].as_i64().unwrap_or(0)
            )
        };
        values.push((key, value));
    }
    page(
        ctx,
        "DescribeLogStreams",
        input,
        &id,
        values,
        "logStreams",
        descending,
    )
}
fn page(
    ctx: &Context,
    action: &str,
    input: &Value,
    id: &str,
    mut values: Vec<(String, Value)>,
    field: &str,
    descending: bool,
) -> Result<Value, Error> {
    let limit = if action == "ListLogGroups" && input.get("limit").is_some() {
        limit(input, 1000)?
    } else {
        limit(input, 50)?
    };
    let scope = scope(ctx, action, input, id);
    let marker = token(input, &scope)?
        .map(|value| required(&value, "key").map(str::to_owned))
        .transpose()?;
    values.sort_by(|a, b| {
        if descending {
            b.0.cmp(&a.0)
        } else {
            a.0.cmp(&b.0)
        }
    });
    values.retain(|(key, _)| {
        marker.as_ref().is_none_or(|marker| {
            if descending {
                key < marker
            } else {
                key > marker
            }
        })
    });
    let next = if values.len() > limit {
        Some(encode(&scope, json!({"key":values[limit-1].0})))
    } else {
        None
    };
    let mut result =
        json!({field:values.into_iter().take(limit).map(|(_,value)|value).collect::<Vec<_>>()});
    if let Some(next) = next {
        result["nextToken"] = json!(next);
    }
    Ok(result)
}
fn group(db: &Connection, ctx: &Context, name: &str) -> Result<(String, Value), Error> {
    let prefix = format!(
        "arn:{}:logs:{}:{}:log-group:",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    let name = if name.starts_with("arn:") {
        name.strip_prefix(&prefix)
            .ok_or_else(group_not_found)?
            .strip_suffix(":*")
            .unwrap_or_else(|| name.strip_prefix(&prefix).expect("prefix"))
    } else {
        name
    };
    let row: Option<(String, String)> = db
        .query_row(
            "SELECT id,document FROM logs_groups WHERE account=?1 AND region=?2 AND name=?3",
            params![ctx.account, ctx.region, name],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let (id, document) = row.ok_or_else(group_not_found)?;
    Ok((id, serde_json::from_str(&document)?))
}
fn selected_group(db: &Connection, ctx: &Context, input: &Value) -> Result<(String, Value), Error> {
    match (
        optional(input, "logGroupName")?,
        optional(input, "logGroupIdentifier")?,
    ) {
        (Some(name), None) | (None, Some(name)) => group(db, ctx, name),
        (None, None) => Err(invalid("logGroupName or logGroupIdentifier is required.")),
        _ => Err(invalid("Specify exactly one log group name or identifier")),
    }
}
fn stream(db: &Connection, group: &str, name: &str) -> Result<(String, Value), Error> {
    let row: Option<(String, String)> = db
        .query_row(
            "SELECT id,document FROM logs_streams WHERE group_id=?1 AND name=?2",
            params![group, name],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let (id, document) = row.ok_or_else(|| {
        Error::new("ResourceNotFoundException", "The specified log stream does not exist.")
    })?;
    Ok((id, serde_json::from_str(&document)?))
}
fn arn(ctx: &Context, name: &str) -> String {
    format!(
        "arn:{}:logs:{}:{}:log-group:{name}",
        ctx.partition(),
        ctx.region,
        ctx.account
    )
}
fn now() -> i64 {
    chrono::Utc::now().timestamp_millis()
}
fn required<'a>(input: &'a Value, key: &str) -> Result<&'a str, Error> {
    optional(input, key)?
        .filter(|v| !v.is_empty())
        .ok_or_else(|| invalid(format!("{key} is required")))
}
fn optional<'a>(input: &'a Value, key: &str) -> Result<Option<&'a str>, Error> {
    input
        .get(key)
        .map(|v| {
            v.as_str()
                .ok_or_else(|| invalid(format!("{key} must be a string")))
        })
        .transpose()
}
fn boolean(input: &Value, key: &str, default: bool) -> Result<bool, Error> {
    input
        .get(key)
        .map(|v| {
            v.as_bool()
                .ok_or_else(|| invalid(format!("{key} must be Boolean")))
        })
        .transpose()
        .map(|v| v.unwrap_or(default))
}
fn create_group(
    db: &Connection,
    ctx: &Context,
    name: &str,
    class: &str,
    protected: bool,
    key: Option<String>,
    tags: &Value,
    remote: bool,
) -> Result<(), Error> {
    let arn = arn(ctx, name);
    let mut document = json!({"logGroupName":name,"creationTime":now(),"arn":format!("{arn}:*"),"logGroupArn":arn,"metricFilterCount":0,"storedBytes":0,"logGroupClass":class,"deletionProtectionEnabled":protected});
    if let Some(key) = key {
        document["kmsKeyId"] = json!(key);
    }
    if db.execute("INSERT OR IGNORE INTO logs_groups(id,account,region,name,document,tags,kms_remote) VALUES(?1,?2,?3,?4,?5,?6,?7)",params![uuid::Uuid::new_v4().to_string(),ctx.account,ctx.region,name,document.to_string(),tags.to_string(),remote])?==0 {return Err(Error::new("ResourceAlreadyExistsException","Log group already exists"));}
    Ok(())
}

#[cfg(feature = "xray")]
pub(crate) fn ensure_spans(db: &Connection, ctx: &Context) -> Result<(), Error> {
    let name = "aws/spans";
    if !db.query_row(
        "SELECT EXISTS(SELECT 1 FROM logs_groups WHERE account=?1 AND region=?2 AND name=?3)",
        params![ctx.account, ctx.region, name],
        |r| r.get::<_, bool>(0),
    )? {
        create_group(db, ctx, name, "STANDARD", false, None, &json!({}), false)?;
    }
    let (id, group) = group(db, ctx, name)?;
    if group.get("kmsKeyId").is_some() {
        return Err(Error::unsupported(
            "Encrypted transaction search log groups",
        ));
    }
    if !db.query_row(
        "SELECT EXISTS(SELECT 1 FROM logs_streams WHERE group_id=?1 AND name='xray')",
        [id],
        |r| r.get::<_, bool>(0),
    )? {
        dispatch(
            db,
            ctx,
            "CreateLogStream",
            &json!({"logGroupName":name,"logStreamName":"xray"}),
        )?;
    }
    Ok(())
}

fn valid_group(name: &str) -> Result<(), Error> {
    if name.is_empty()
        || name.len() > 512
        || name.starts_with("aws/")
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b".-_/#".contains(&b))
    {
        Err(invalid("Invalid log group name"))
    } else {
        Ok(())
    }
}
fn valid_stream(name: &str) -> Result<(), Error> {
    if name.is_empty() || name.chars().count() > 512 || name.contains([':', '*']) {
        Err(invalid("Invalid log stream name"))
    } else {
        Ok(())
    }
}
fn valid_tags(tags: &Value) -> Result<(), Error> {
    let tags = tags
        .as_object()
        .ok_or_else(|| invalid("Tags must be an object"))?;
    if tags.len() > 50 {
        return Err(Error::new(
            "TooManyTagsException",
            "At most 50 tags are allowed",
        ));
    }
    for (key, value) in tags {
        if key.is_empty()
            || key.chars().count() > 128
            || key.to_ascii_lowercase().starts_with("aws:")
            || value.as_str().is_none_or(|v| v.chars().count() > 256)
        {
            return Err(invalid("Invalid tag"));
        }
        sources::validate_tag(key,value.as_str().expect("validated tag"))?;
    }
    Ok(())
}
fn limit(input: &Value, max: usize) -> Result<usize, Error> {
    let Some(value) = input.get("limit").filter(|value| !value.is_null()) else {
        return Ok(max);
    };
    let value = value
        .as_i64()
        .and_then(|value| i32::try_from(value).ok())
        .ok_or_else(|| invalid("limit must be an integer."))?;
    if value < 1 || value as usize > max {
        let constraint = if value < 1 {
            "greater than or equal to 1".into()
        } else {
            format!("less than or equal to {max}")
        };
        return Err(invalid(format!("1 validation error detected: Value '{value}' at 'limit' failed to satisfy constraint: Member must have value {constraint}")));
    }
    Ok(value as usize)
}
fn scope(ctx: &Context, action: &str, input: &Value, id: &str) -> Value {
    let mut input = input.clone();
    let fields = input.as_object_mut().expect("input");
    fields.remove("nextToken");
    fields.remove("limit");
    if action == "DescribeLogGroups" && fields.get("logGroupClass").is_some_and(Value::is_null) {
        fields.remove("logGroupClass");
    }
    if matches!(action, "GetLogEvents" | "FilterLogEvents") {
        fields.remove("startFromHead");
    }
    json!([ctx.account, ctx.region, action, id, input])
}
fn encode(scope: &Value, mut cursor: Value) -> String {
    cursor["scope"] = scope.clone();
    cursor["expires"] = json!(now() + 86400000);
    URL_SAFE_NO_PAD.encode(cursor.to_string())
}
fn token(input: &Value, scope: &Value) -> Result<Option<Value>, Error> {
    let Some(value) = input.get("nextToken").filter(|value| !value.is_null()) else {
        return Ok(None);
    };
    let value = value.as_str().ok_or_else(invalid_next_token)?;
    let value: Value = serde_json::from_slice(
        &URL_SAFE_NO_PAD.decode(value).map_err(|_| invalid_next_token())?,
    )
    .map_err(|_| invalid_next_token())?;
    if value["scope"] != *scope || value["expires"].as_i64().is_none_or(|v| v < now()) {
        return Err(invalid_next_token());
    }
    Ok(Some(value))
}
fn invalid_next_token() -> Error {
    invalid("The specified nextToken is invalid.")
}
fn group_not_found() -> Error {
    Error::new("ResourceNotFoundException", "The specified log group does not exist.")
}
fn invalid(message: impl Into<String>) -> Error {
    Error::new("InvalidParameterException", message)
}
fn not_found() -> Error {
    Error::new(
        "ResourceNotFoundException",
        "The specified log group or stream does not exist",
    )
}

/// Publish samples accepted by Logs-only builds after enabling CloudWatch Metrics.
#[cfg(feature = "cloudwatch")]
pub fn publish_metrics(store: &Store) -> Result<(), Error> {
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    metrics::publish(&tx)?;
    tx.commit()?;
    Ok(())
}

#[cfg(feature = "cloudwatch")]
pub(crate) use scheduled::managed::{upsert_log_alarm_query, delete_log_alarm_query};

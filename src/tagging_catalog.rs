//! Authoritative resource tags, read and changed in the owning service process.
use crate::{Context, Error, Store, discovery::Discovery};
#[cfg(feature = "s3")]
use axum::http::HeaderMap;
#[cfg(any(feature = "s3", feature = "lambda", feature = "apigateway"))]
use axum::http::Method;
use axum::http::Uri;
use rusqlite::params;
use serde_json::{Value, json};

// The table remains evidence of local ownership when a module is removed.
pub(crate) const OWNERS: &[(&str, &str, bool)] = &[
    ("s3", "s3_buckets", cfg!(feature = "s3")),
    ("ec2", "ec2_resources", cfg!(feature = "ec2")),
    ("kafka", "msk_clusters", cfg!(feature = "msk")),
    ("sqs", "queues", cfg!(feature = "sqs")),
    ("logs", "logs_groups", cfg!(feature = "logs")),
    ("lambda", "lambda_functions", cfg!(feature = "lambda")),
    (
        "apigateway",
        "rest_gateway_apis",
        cfg!(feature = "apigateway"),
    ),
];
fn unavailable() -> Error {
    Error::new(
        "ServiceDisabled",
        "The resource's owning service is unavailable",
    )
}
#[cfg(feature = "resourcegroupstaggingapi")]
pub(crate) fn retained(store: &Store, service: &str) -> Result<bool, Error> {
    let table = OWNERS
        .iter()
        .find(|(s, _, _)| *s == service)
        .ok_or_else(unavailable)?
        .1;
    Ok(store.lock()?.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name=?1)",
        [table],
        |r| r.get(0),
    )?)
}
fn enabled(service: &str) -> bool {
    OWNERS
        .iter()
        .any(|(s, _, enabled)| *s == service && *enabled)
}
fn required<'a>(input: &'a Value, key: &str) -> Result<&'a str, Error> {
    input[key]
        .as_str()
        .ok_or_else(|| Error::new("InvalidParameterException", format!("{key} is required")))
}
fn record(ctx: &Context, service: &str, resource: &str, kind: &str, tags: Value) -> Value {
    let arn = if service == "kafka" {
        resource.to_owned()
    } else if service == "s3" {
        format!("arn:{}:s3:::{resource}", ctx.partition())
    } else if service == "apigateway" {
        format!(
            "arn:{}:apigateway:{}::{resource}",
            ctx.partition(),
            ctx.region
        )
    } else {
        format!(
            "arn:{}:{service}:{}:{}:{resource}",
            ctx.partition(),
            ctx.region,
            ctx.account
        )
    };
    json!({"ResourceARN":arn,"ResourceType":format!("{service}:{kind}"),"Tags":tags})
}
pub(crate) fn catalog(
    db: &rusqlite::Connection,
    ctx: &Context,
    service: &str,
) -> Result<Vec<Value>, Error> {
    if !enabled(service) {
        return Err(unavailable());
    }
    let mut result = Vec::new();
    let query = match service {
        "sqs" => "SELECT name,tags FROM queues WHERE account=?1 AND region=?2",
        "ec2" => {
            "SELECT kind||'/'||id,document FROM ec2_resources WHERE account=?1 AND region=?2 AND (kind!='image' OR COALESCE(json_extract(document,'$.imageState'),'')!='deregistered')"
        }
        "kafka" => {
            "SELECT arn,json_extract(info,'$.tags') FROM msk_clusters WHERE account=?1 AND region=?2 UNION ALL SELECT arn,tags FROM msk_configurations WHERE account=?1 AND region=?2"
        }
        "logs" => "SELECT name,tags FROM logs_groups WHERE account=?1 AND region=?2",
        "lambda" => {
            "SELECT name,tags FROM lambda_functions WHERE account=?1 AND region=?2 AND version='$LATEST'"
        }
        "s3" => "SELECT name,configuration FROM s3_buckets WHERE account=?1 AND region=?2",
        "apigateway" => {
            "SELECT '/restapis/'||id,json_extract(document,'$.tags') FROM rest_gateway_apis WHERE account=?1 AND region=?2 UNION ALL SELECT '/'||kind||'/'||id,json_extract(document,'$.tags') FROM rest_gateway_usage_resources WHERE account=?1 AND region=?2 UNION ALL SELECT '/restapis/'||r.api||'/stages/'||r.id,json_extract(r.document,'$.tags') FROM rest_gateway_resources r JOIN rest_gateway_apis a ON a.id=r.api WHERE a.account=?1 AND a.region=?2 AND r.kind='stages'"
        }
        _ => return Err(unavailable()),
    };
    let mut statement = db.prepare(query)?;
    for row in statement.query_map(params![ctx.account, ctx.region], |r| {
        Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?))
    })? {
        let (name, raw) = row?;
        let mut tags: Value = serde_json::from_str(raw.as_deref().unwrap_or("{}"))?;
        if tags.is_null() {
            tags = json!({});
        }
        let (resource, kind) = match service {
            #[cfg(feature = "ec2")]
            "ec2" => {
                let (kind, id) = name
                    .split_once('/')
                    .ok_or_else(|| Error::internal("Invalid EC2 catalog identifier"))?;
                if crate::ec2_catalog::kind_for_id(id).ok() != Some(kind) {
                    continue;
                }
                let mut converted = serde_json::Map::new();
                for tag in tags["tagSet"].as_array().into_iter().flatten() {
                    let key = tag["key"]
                        .as_str()
                        .ok_or_else(|| Error::internal("Invalid stored EC2 tag"))?;
                    converted.insert(key.into(), tag.get("value").cloned().unwrap_or(json!("")));
                }
                tags = Value::Object(converted);
                (name.clone(), kind)
            }
            "kafka" => {
                let kind = name
                    .splitn(6, ':')
                    .nth(5)
                    .and_then(|v| v.split_once('/'))
                    .map(|(kind, _)| kind)
                    .ok_or_else(|| Error::internal("Invalid MSK catalog ARN"))?;
                (name.clone(), kind)
            }
            "sqs" => (name, "queue"),
            "logs" => (format!("log-group:{name}"), "log-group"),
            "lambda" => (format!("function:{name}"), "function"),
            "s3" => {
                let mut parsed = serde_json::Map::new();
                if let Some(xml) = tags["tagging"].as_str() {
                    let doc = roxmltree::Document::parse(xml)
                        .map_err(|_| Error::internal("Invalid stored bucket tags"))?;
                    for tag in doc.descendants().filter(|n| n.has_tag_name("Tag")) {
                        let field = |key| {
                            tag.children()
                                .find(|n| n.has_tag_name(key))
                                .and_then(|n| n.text())
                                .unwrap_or_default()
                        };
                        parsed.insert(field("Key").into(), json!(field("Value")));
                    }
                }
                tags = Value::Object(parsed);
                (name, "bucket")
            }
            "apigateway" => {
                let kind = if name.contains("/stages/") {
                    "restapis/stages"
                } else if name.starts_with("/restapis/") {
                    "restapis"
                } else if name.starts_with("/apikeys/") {
                    "apikeys"
                } else {
                    "usageplans"
                };
                (name, kind)
            }
            _ => unreachable!(),
        };
        result.push(record(ctx, service, &resource, kind, tags));
    }
    result.sort_by(|a, b| a["ResourceARN"].as_str().cmp(&b["ResourceARN"].as_str()));
    Ok(result)
}

/// Private discovery RPC. The CLI resolves caller credentials before dispatch.
/// Embeddings can route `AwsEmulatedTagging.*` to this same handler.
pub async fn handle(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
    services: Option<&Discovery>,
) -> Result<Value, Error> {
    let service = required(input, "Service")?;
    if !enabled(service) {
        return Err(unavailable());
    }
    if action == "Catalog" {
        let after = input["After"].as_str().unwrap_or_default();
        let mut entries: Vec<_> = catalog(&*store.lock()?, ctx, service)?
            .into_iter()
            .filter(|v| v["ResourceARN"].as_str().is_some_and(|a| a > after))
            .take(101)
            .collect();
        let more = entries.len() > 100;
        entries.truncate(100);
        return Ok(
            json!({"Resources":entries,"Next":if more {entries.last().unwrap()["ResourceARN"].clone()} else {json!("")}}),
        );
    }
    if !matches!(action, "Tag" | "Untag") {
        return Err(Error::unsupported(action));
    }
    let arn = required(input, "ResourceARN")?;
    // Existence, account, partition, region and resource type are checked against the
    // owner's catalog before invoking its normal handler. Never create ghost tags.
    if !catalog(&*store.lock()?, ctx, service)?
        .iter()
        .any(|v| v["ResourceARN"] == arn)
    {
        return Err(Error::new(
            "ResourceNotFoundException",
            "Resource not found in this account and region",
        ));
    }
    let remove = action == "Untag";
    let encoded: String = url::form_urlencoded::byte_serialize(arn.as_bytes()).collect();
    let query = {
        let mut query = url::form_urlencoded::Serializer::new(String::new());
        if remove {
            for key in input["TagKeys"]
                .as_array()
                .ok_or_else(|| Error::new("InvalidParameterException", "TagKeys is required"))?
            {
                query.append_pair(
                    "tagKeys",
                    key.as_str().ok_or_else(|| {
                        Error::new("InvalidParameterException", "Tag keys must be strings")
                    })?,
                );
            }
        }
        query.finish()
    };
    #[allow(unused_variables)]
    let uri = |prefix: &str| -> Uri {
        format!("{prefix}{encoded}?{query}")
            .parse()
            .expect("encoded tag URI")
    };
    #[allow(unused_variables)]
    let _ = (services, ctx, input, remove);
    match service {
        #[cfg(feature = "ec2")]
        "ec2" => {
            let id = arn.rsplit('/').next().expect("catalog ARN");
            let mut change = json!({"ResourceId.1":id});
            if remove {
                if input["TagKeys"]
                    .as_array()
                    .is_none_or(|v| v.is_empty() || v.len() > 50)
                {
                    return Err(Error::new(
                        "InvalidParameterException",
                        "Supply one to fifty tag keys",
                    ));
                }
                for (i, key) in input["TagKeys"]
                    .as_array()
                    .expect("validated keys")
                    .iter()
                    .enumerate()
                {
                    change[format!("Tag.{}.Key", i + 1)] = key.clone();
                }
            } else {
                for (i, (key, value)) in input["Tags"]
                    .as_object()
                    .ok_or_else(|| Error::new("InvalidParameterException", "Tags are required"))?
                    .iter()
                    .enumerate()
                {
                    change[format!("Tag.{}.Key", i + 1)] = json!(key);
                    change[format!("Tag.{}.Value", i + 1)] =
                        json!(value.as_str().ok_or_else(|| {
                            Error::new("InvalidParameterException", "Tag values must be strings")
                        })?);
                }
            }
            let _operation = store.ec2_operations.lock().await;
            let mut db = store.lock()?;
            let tx = db.transaction()?;
            crate::ec2_catalog::change_tags(
                &tx,
                ctx,
                if remove { "DeleteTags" } else { "CreateTags" },
                &change,
            )?;
            tx.commit()?;
        }
        #[cfg(feature = "msk")]
        "kafka" => {
            let mut db = store.lock()?;
            let tx = db.transaction()?;
            crate::msk_storage::tags(
                &tx,
                ctx,
                if remove {
                    "UntagResource"
                } else {
                    "TagResource"
                },
                &json!({"resourceArn":arn,"tags":input["Tags"],"tagKeys":input["TagKeys"]}),
            )?;
            tx.commit()?;
        }
        #[cfg(feature = "sqs")]
        "sqs" => {
            let name = arn.splitn(6, ':').nth(5).expect("catalog ARN");
            crate::sqs::handle_discovered(store, &tokio::sync::Notify::new(), ctx, if remove {"UntagQueue"} else {"TagQueue"}, json!({"QueueUrl":format!("{}/{}/{}",ctx.endpoint,ctx.account,name),"Tags":input["Tags"],"TagKeys":input["TagKeys"]}), services).await?;
        }
        #[cfg(feature = "logs")]
        "logs" => {
            crate::logs::handle_discovered(
                store,
                services,
                ctx,
                if remove {
                    "UntagResource"
                } else {
                    "TagResource"
                },
                &json!({"resourceArn":arn,"tags":input["Tags"],"tagKeys":input["TagKeys"]}),
            )
            .await?;
        }
        #[cfg(feature = "lambda")]
        "lambda" => {
            let mut db = store.lock()?;
            let tx = db.transaction()?;
            crate::lambda::tag_function(
                &tx,
                ctx,
                arn,
                if remove {
                    &Method::DELETE
                } else {
                    &Method::POST
                },
                &uri("/2017-03-31/tags/"),
                &json!({"Tags":input["Tags"]}),
            )?;
            tx.commit()?;
        }
        #[cfg(feature = "apigateway")]
        "apigateway" => {
            let mut db = store.lock()?;
            let tx = db.transaction()?;
            crate::apigateway::control::dispatch(
                &tx,
                ctx,
                if remove {
                    &Method::DELETE
                } else {
                    &Method::PUT
                },
                &uri("/tags/"),
                &json!({"tags":input["Tags"]}),
            )?;
            tx.commit()?;
        }
        #[cfg(feature = "s3")]
        "s3" => {
            let mut headers = HeaderMap::new();
            headers.insert(
                "x-amz-account-id",
                ctx.account
                    .parse()
                    .map_err(|_| Error::internal("Invalid account"))?,
            );
            let escape = |value: &str| {
                value
                    .replace('&', "&amp;")
                    .replace('<', "&lt;")
                    .replace('>', "&gt;")
                    .replace('\r', "&#13;")
            };
            let mut body = String::from("<TagResourceRequest><Tags>");
            if !remove {
                for (key, value) in input["Tags"]
                    .as_object()
                    .ok_or_else(|| Error::new("InvalidParameterException", "Tags are required"))?
                {
                    body.push_str(&format!(
                        "<Tag><Key>{}</Key><Value>{}</Value></Tag>",
                        escape(key),
                        escape(value.as_str().ok_or_else(|| Error::new(
                            "InvalidParameterException",
                            "Tag values must be strings"
                        ))?)
                    ));
                }
            }
            body.push_str("</Tags></TagResourceRequest>");
            crate::s3::control::dispatch(
                store,
                ctx,
                if remove {
                    &Method::DELETE
                } else {
                    &Method::POST
                },
                &uri("/v20180820/tags/"),
                &headers,
                body.as_bytes(),
            )?;
        }
        _ => return Err(unavailable()),
    }
    #[allow(unreachable_code)]
    Ok(json!({}))
}

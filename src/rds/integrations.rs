//! Zero-ETL metadata only: no data is transferred to Redshift.
use super::*;
const KIND: &str = "integration";

fn view(mut doc: Value) -> Value {
    doc["Tags"] = json!(doc["Tags"]
        .as_object()
        .unwrap()
        .iter()
        .map(|(key, value)| json!({"Key":key,"Value":value}))
        .collect::<Vec<_>>());
    doc
}

fn integration_name(input: &Value) -> Result<&str, Error> {
    let value = required(input, "IntegrationName")?;
    if value.len() > 63
        || !value.as_bytes()[0].is_ascii_alphabetic()
        || !value
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || c == b'-')
        || value.ends_with('-')
        || value.contains("--")
    {
        return Err(invalid("Invalid IntegrationName"));
    }
    Ok(value)
}

fn identifier<'a>(ctx: &Context, value: &'a str) -> Result<&'a str, Error> {
    if value.is_empty()
        || value.len() > 255
        || !value
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"_:-/".contains(&c))
    {
        return Err(invalid("Invalid IntegrationIdentifier"));
    }
    if value.starts_with("arn:") {
        value
            .strip_prefix(&arn(ctx, KIND, ""))
            .ok_or_else(|| Error::new("IntegrationNotFoundFault", "Integration not found"))
    } else {
        Ok(value)
    }
}

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let mut docs = list(db, ctx, KIND)?;
    if action == "DescribeIntegrations" {
        if let Some(value) = text(input, "IntegrationIdentifier") {
            let id = identifier(ctx, value)?;
            docs.retain(|d| d["IntegrationArn"] == arn(ctx, KIND, id));
            if docs.is_empty() {
                return Err(Error::new(
                    "IntegrationNotFoundFault",
                    "Integration not found",
                ));
            }
        }
        // AWS exposes Filters without documenting names; these are local exact-match filters.
        for filter in members(input, "Filters")?.into_values() {
            let field = match required(&filter, "Name")? {
                "integration-name" => "IntegrationName",
                "source-arn" => "SourceArn",
                "target-arn" => "TargetArn",
                "status" => "Status",
                _ => return Err(invalid("Unsupported integration filter")),
            };
            let values = members(&filter, "Values")?
                .into_values()
                .map(|v| required(&v, "Value").map(str::to_owned))
                .collect::<Result<Vec<_>, _>>()?;
            if values.is_empty() {
                return Err(invalid("Filter Values cannot be empty"));
            }
            docs.retain(|d| values.iter().any(|v| d[field] == *v));
        }
        return page(
            ctx,
            action,
            input,
            "Integrations",
            docs.into_iter().map(view).collect(),
        );
    }
    let create = action == "CreateIntegration";
    let id = if create {
        uuid::Uuid::new_v4().to_string()
    } else {
        identifier(ctx, required(input, "IntegrationIdentifier")?)?.to_owned()
    };
    let mut doc = if create {
        let source_arn = required(input, "SourceArn")?;
        if source_arn.len() > 255 {
            return Err(invalid("SourceArn exceeds 255 characters"));
        }
        let (kind, source_id) = resource(ctx, source_arn)?;
        if !matches!(kind, "db" | "cluster") {
            return Err(invalid(
                "SourceArn must identify a local DB instance or cluster",
            ));
        }
        let source = load(db, ctx, kind, source_id)?;
        let available = if kind == "db" {
            source["DBInstanceStatus"] == "available"
        } else {
            source["Status"] == "available"
        };
        let supported = if kind == "db" {
            source["Engine"] == "mysql"
        } else {
            matches!(
                text(&source, "Engine"),
                Some("aurora-mysql" | "aurora-postgresql")
            )
        };
        if !available || !supported {
            return Err(Error::new(
                "IntegrationConflictOperationFault",
                "Source must be an available MySQL DB instance or Aurora MySQL/PostgreSQL cluster",
            ));
        }
        let target = required(input, "TargetArn")?;
        let parts = target.splitn(6, ':').collect::<Vec<_>>();
        if !(20..=2048).contains(&target.len())
            || parts.len() != 6
            || parts[0] != "arn"
            || parts[1] != ctx.partition()
            || parts[3] != ctx.region
            || parts[4].len() != 12
            || !parts[4].bytes().all(|c| c.is_ascii_digit())
            || !match parts[2] {
                "redshift" => parts[5]
                    .strip_prefix("namespace:")
                    .is_some_and(|v| !v.is_empty()),
                "redshift-serverless" => parts[5]
                    .strip_prefix("namespace/")
                    .is_some_and(|v| !v.is_empty()),
                _ => false,
            }
        {
            return Err(invalid(
                "TargetArn must identify a Redshift namespace in this partition and region",
            ));
        }
        let mut doc = json!({"SourceArn":source_arn,"TargetArn":target,"IntegrationArn":arn(ctx,KIND,&id),
            "Status":"needs_attention","Tags":tags(input)?,"CreateTime":chrono::Utc::now().to_rfc3339(),
            "Errors":[{"ErrorCode":"LocalReplicationUnavailable","ErrorMessage":"Local RDS stores integration metadata only. Zero-ETL replication and Redshift transfer are unavailable; no data was transferred. Target access, IAM and KMS permissions were not evaluated."}]});
        if let Some(kms) = text(input, "KMSKeyId") {
            doc["KMSKeyId"] = json!(kms);
        }
        let mut context = BTreeMap::new();
        let mut entries = BTreeMap::<usize, Value>::new();
        for (key, value) in input.as_object().unwrap() {
            if let Some(tail) = key.strip_prefix("AdditionalEncryptionContext.entry.") {
                let (index, field) = tail
                    .split_once('.')
                    .ok_or_else(|| invalid("Invalid encryption context entry"))?;
                let index = index
                    .parse::<usize>()
                    .ok()
                    .filter(|i| *i > 0)
                    .ok_or_else(|| invalid("Invalid encryption context index"))?;
                if !matches!(field, "key" | "value") {
                    return Err(invalid("Invalid encryption context field"));
                }
                entries.entry(index).or_insert_with(|| json!({}))[field] = value.clone();
            }
        }
        for entry in entries.into_values() {
            let key =
                text(&entry, "key").ok_or_else(|| invalid("Encryption context key is required"))?;
            let value = text(&entry, "value")
                .ok_or_else(|| invalid("Encryption context value is required"))?;
            if context.insert(key.to_owned(), value.to_owned()).is_some() {
                return Err(invalid("Duplicate encryption context key"));
            }
        }
        if !context.is_empty() {
            required(input, "KMSKeyId")?;
            doc["AdditionalEncryptionContext"] = json!(context);
        }
        doc
    } else {
        docs.iter()
            .find(|d| d["IntegrationArn"] == arn(ctx, KIND, &id))
            .cloned()
            .ok_or_else(|| Error::new("IntegrationNotFoundFault", "Integration not found"))?
    };
    if create || action == "ModifyIntegration" {
        if create || text(input, "IntegrationName").is_some() {
            let name = integration_name(input)?;
            if docs.iter().any(|d| {
                d["IntegrationName"] == name && d["IntegrationArn"] != doc["IntegrationArn"]
            }) {
                return Err(Error::new(
                    if create {
                        "IntegrationAlreadyExistsFault"
                    } else {
                        "IntegrationConflictOperationFault"
                    },
                    "Integration name already exists",
                ));
            }
            doc["IntegrationName"] = json!(name);
        }
        if let Some(filter) = text(input, "DataFilter") {
            if filter.is_empty()
                || filter.len() > 25600
                || !filter
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || b"_ \"\\-$,*.:?+/".contains(&c))
            {
                return Err(invalid("Invalid DataFilter"));
            }
            doc["DataFilter"] = json!(filter);
        }
        if let Some(description) = text(input, "Description") {
            if description.chars().count() > 1000 {
                return Err(invalid("Description exceeds 1000 characters"));
            }
            doc["Description"] = json!(description);
        }
        save(db, ctx, KIND, &id, &doc)?;
    } else if action == "DeleteIntegration" {
        db.execute(
            "DELETE FROM rds_resources WHERE account=?1 AND region=?2 AND kind=?3 AND name=?4",
            params![ctx.account, ctx.region, KIND, id],
        )?;
        doc["Status"] = json!("deleting");
    }
    Ok(view(doc))
}

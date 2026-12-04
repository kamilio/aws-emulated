//! Validate explicit key metadata before admitting a source mutation.
//! Secrets Manager chooses the KMS owner; EventBridge never caches its catalog.
use super::*;

type Binding = (String, String, i64, String);
fn binding(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Option<Binding>, Error> {
    let (field, value) = if action == "CreateEventSource" {
        ("s.token", required(input, "ClientToken")?)
    } else {
        ("s.arn", required(input, "EventSourceArn")?)
    };
    Ok(db.query_row(&format!("SELECT s.document,s.owner,s.revision,w.token FROM eventbridgev2_sources s JOIN eventbridgev2_webhooks w USING(arn) WHERE s.account=?1 AND s.region=?2 AND {field}=?3"),params![ctx.account,ctx.region,value],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).optional()?)
}
pub(super) struct Check {
    binding: Option<Binding>,
    identifier: String,
    metadata: Value,
}
impl Check {
    pub(super) fn current(
        &self,
        db: &Connection,
        ctx: &Context,
        action: &str,
        input: &Value,
    ) -> Result<(), Error> {
        if binding(db, ctx, action, input)? != self.binding {
            return Err(error(
                "ConcurrentModificationException",
                "EventSource changed during KMS key validation; retry the request",
                StatusCode::CONFLICT,
            ));
        }
        Ok(())
    }
    pub(super) fn customer_managed(&self, ctx: &Context) -> Result<(), Error> {
        if self.metadata["KeyManager"] == "AWS" {
            let shown = if self.identifier.starts_with("alias/") {
                format!(
                    "arn:{}:kms:{}:{}:{}",
                    ctx.partition(),
                    ctx.region,
                    ctx.account,
                    self.identifier
                )
            } else if self.identifier.contains(":alias/") {
                self.identifier.clone()
            } else {
                required(&self.metadata, "Arn")?.to_owned()
            };
            return Err(invalid(format!(
                "The KMS key {shown} can't be used for a webhook EventSource because it is an AWS managed key. Supply a customer managed key, or omit KmsKeyIdentifier to use the AWS managed key aws/secretsmanager"
            )));
        }
        Ok(())
    }
}
pub(super) async fn check(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
    services: Option<&Discovery>,
) -> Result<Option<Check>, Error> {
    if !matches!(action, "CreateEventSource" | "UpdateEventSource") {
        return Ok(None);
    }
    let Some(key) =
        text(&input["Configuration"][WEBHOOK], "KmsKeyIdentifier")?.filter(|s| !s.is_empty())
    else {
        return Ok(None);
    };
    let saved = {
        let db = store.lock()?;
        if action == "CreateEventSource" {
            config::validate(ctx, &input["Configuration"], None)?;
            sources::require_bus(&db, ctx, required(input, "EventBusArn")?)?;
        } else {
            let doc = sources::read(&db, ctx, required(input, "EventSourceArn")?)?;
            config::validate(
                ctx,
                &input["Configuration"],
                Some(&doc["Configuration"][WEBHOOK]),
            )?;
            if doc["Revoked"] == true {
                return Err(error(
                    "InvalidStateException",
                    "EventSource is revoked and cannot be updated",
                    StatusCode::CONFLICT,
                ));
            }
            sources::not_busy(&db, required(input, "EventSourceArn")?)?;
        }
        binding(&db, ctx, action, input)?
    };
    let owner = saved
        .as_ref()
        .map(|(_, owner, _, _)| owner.as_str())
        .unwrap_or(if cfg!(feature = "secretsmanager") {
            "local"
        } else {
            "remote"
        });
    let mut request = json!({"KmsKeyIdentifier":key});
    if let Some((_, _, _, token)) = &saved {
        request["Token"] = json!(token);
    }
    let result = secret(store, ctx, owner, "DescribeWebhookKey", &request, services)
        .await
        .map_err(|e| {
            if e.code == "NotFoundException" {
                error(
                    "AccessDeniedException",
                    "KMS_KEY_NOT_FOUND: The event bus's KMS key does not exist.",
                    StatusCode::FORBIDDEN,
                )
            } else {
                e
            }
        })?;
    let metadata = &result["KeyMetadata"];
    if !metadata["Arn"].as_str().is_some_and(|arn| {
        arn.starts_with(&format!(
            "arn:{}:kms:{}:{}:key/",
            ctx.partition(),
            ctx.region,
            ctx.account
        ))
    }) || !matches!(metadata["KeyManager"].as_str(), Some("AWS" | "CUSTOMER"))
    {
        return Err(Error::internal("Invalid webhook KMS key metadata"));
    }
    Ok(Some(Check {
        binding: saved,
        identifier: key.to_owned(),
        metadata: metadata.clone(),
    }))
}

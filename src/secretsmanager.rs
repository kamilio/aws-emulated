//! Persistent local Secrets Manager values, versions, and staging labels.
mod authorization;
mod batch;
mod encryption;
#[cfg(feature = "discovery")]
mod webhook;
#[cfg(feature = "discovery")]
pub use webhook::handle as handle_webhook;
#[cfg(feature = "discovery")]
fn managed_key_source(db: &Connection, ctx: &Context, arn: &str) -> Result<Option<bool>, Error> {
    let owned = rds::key_source(db, ctx, arn)?.or(webhook::key_source(db, ctx, arn)?);
    if owned.is_some() {
        return Ok(owned);
    }
    Ok(db.query_row(
        "SELECT json_extract(document,'$.KmsRemote') FROM secrets WHERE arn=?1 AND account=?2 AND region=?3",
        params![arn,ctx.account,ctx.region], |row| row.get::<_,Option<bool>>(0),
    ).optional()?.flatten())
}
#[cfg(feature = "discovery")]
mod rds;
#[cfg(feature = "discovery")]
pub use rds::handle as handle_rds;
#[cfg(feature = "discovery")]
mod discovered;
#[cfg(feature = "discovery")]
pub use discovered::handle as handle_discovered;
#[cfg(feature = "discovery")]
pub use discovered::reference as handle_reference;
#[cfg(feature = "discovery")]
pub use discovered::replication::deliver as deliver_replication;
mod password;
mod policy;
mod replication;
use crate::{Context, Error, Store};
use base64::{Engine, engine::general_purpose::STANDARD};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

/// Open a persistent Secrets Manager service as an Axum router without other AWS services.
pub fn router(
    data: impl AsRef<std::path::Path>,
) -> Result<axum::Router, Box<dyn std::error::Error>> {
    use axum::{
        body::Bytes,
        extract::State,
        http::{HeaderMap, Method, Uri},
        response::IntoResponse,
    };
    let store = std::sync::Arc::new(Store::open(data.as_ref())?);
    Ok(axum::Router::new()
        .fallback(
            |State(store): State<std::sync::Arc<Store>>,
             method: Method,
             uri: Uri,
             headers: HeaderMap,
             body: Bytes| async move {
                let result = (|| {
                    if method != Method::POST {
                        return Err(Error::unsupported("Secrets Manager HTTP method"));
                    }
                    let action = headers
                        .get("x-amz-target")
                        .and_then(|h| h.to_str().ok())
                        .and_then(|target| target.strip_prefix("secretsmanager."))
                        .ok_or_else(|| {
                            Error::new("InvalidAction", "Missing Secrets Manager action")
                        })?;
                    let input: Value = serde_json::from_slice(&body)?;
                    let mut context = Context::from_request(&headers, &uri, "");
                    context.resolve_credentials(&store, &headers, &uri)?;
                    handle(&store, &context, action, &input)
                })();
                let mut response = match result {
                    Ok(value) => axum::Json(value).into_response(),
                    Err(error) => error.json_response(),
                };
                response.headers_mut().insert(
                    "content-type",
                    "application/x-amz-json-1.1".parse().expect("content type"),
                );
                response
            },
        )
        .layer(axum::middleware::from_fn(crate::request_metadata::capture))
        .with_state(store))
}

/// Handle a Secrets Manager JSON action within the selected local account and region.
pub fn handle(store: &Store, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    handle_inner(store, ctx, action, input, false)
}

fn handle_inner(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
    deferred: bool,
) -> Result<Value, Error> {
    if action == "GetRandomPassword" {
        authorization::check(&*store.lock()?,ctx,action,input)?;
        return password::generate(input);
    }
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    authorization::check(&tx,ctx,action,input)?;
    tx.execute(
        "DELETE FROM secrets INDEXED BY secrets_deletion_date WHERE json_extract(document,'$.DeletedDate')<=?1",
        [now()],
    )?;
    let mut result = match action {
        "GetSecretValue" => get_secret_value(&tx, ctx, input)?,
        "BatchGetSecretValue" => batch::get(&tx, ctx, input)?,
        "CreateSecret" => {
            let name = required(input, "Name")?;
            validate_name(name)?;
            if tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM secrets WHERE account=?1 AND region=?2 AND name=?3)",
                params![ctx.account, ctx.region, name],
                |row| row.get::<_, bool>(0),
            )? {
                let mut secret = load(&tx, ctx, name)?;
                authorization::check_secret(&tx,ctx,action,input,&secret)?;
                active(&secret)?;
                if let Some(token) = input["ClientRequestToken"].as_str()
                    && load_version(&tx, required(&secret, "ARN")?, token)?.is_some()
                {
                    return put_version(&tx, ctx, &mut secret, input);
                }
                return Err(Error::new(
                    "ResourceExistsException",
                    "A secret with this name already exists",
                ));
            }
            let mut secret = new_secret(ctx, input)?;
            authorization::check_secret(&tx,ctx,action,input,&secret)?;
            let arn = required(&secret, "ARN")?.to_owned();
            let key = resolve_key(&tx, ctx, key_input(input)?)?;
            encryption::set_key(&mut secret, &key);
            #[cfg(feature="kms")]
            encryption::validate(&tx,ctx,&secret)?;
            tx.execute(
                "INSERT INTO secrets(arn,account,region,name,document) VALUES(?1,?2,?3,?4,?5)",
                params![arn, ctx.account, ctx.region, name, secret.to_string()],
            )?;
            let mut result =
                if input.get("SecretString").is_some() || input.get("SecretBinary").is_some() {
                    put_version(&tx, ctx, &mut secret, input)?
                } else {
                    identity(&secret)
                };
            if input.get("AddReplicaRegions").is_some() {
                let replication = replication::add(&tx, ctx, &mut secret, input, deferred)?;
                result["ReplicationStatus"] = replication["ReplicationStatus"].clone();
            }
            result
        }
        "ListSecrets" => {
            let sort = match input["SortBy"].as_str().unwrap_or("created-date") {
                "created-date" => "$.CreatedDate",
                "last-changed-date" => "$.LastChangedDate",
                "last-accessed-date" => "$.LastAccessedDate",
                "name" => "$.Name",
                _ => return Err(invalid("Invalid sort field")),
            };
            let mut statement = tx.prepare(
                "SELECT document FROM secrets WHERE account=?1 AND region=?2 ORDER BY json_extract(document,?3),name",
            )?;
            let rows = statement
                .query_map(params![ctx.account, ctx.region, sort], |row| {
                    row.get::<_, String>(0)
                })?
                .collect::<Result<Vec<_>, _>>()?;
            let filters = input
                .get("Filters")
                .map(validate_filters)
                .transpose()?;
            let mut values = Vec::new();
            for row in rows {
                let secret: Value = serde_json::from_str(&row)?;
                if secret.get("DeletedDate").is_some() && input["IncludePlannedDeletion"] != true {
                    continue;
                }
                if let Some(filters) = filters {
                    let mut matches = true;
                    for filter in filters {
                        matches &= matches_filter(&secret, filter)?;
                    }
                    if !matches {
                        continue;
                    }
                }
                values.push(secret);
            }
            match input["SortOrder"].as_str().unwrap_or("asc") {
                "asc" => {}
                "desc" => values.reverse(),
                _ => return Err(invalid("Invalid sort order")),
            }
            let mut result = page("SecretList", values, input)?;
            for secret in result["SecretList"].as_array_mut().expect("secret list") {
                describe(&tx, secret)?;
                let fields = secret.as_object_mut().expect("secret");
                fields.remove("ResourcePolicy");
                let stages = fields.remove("VersionIdsToStages").expect("stages");
                secret["SecretVersionsToStages"] = stages;
            }
            result
        }
        "ValidateResourcePolicy" => {
            if input.get("SecretId").is_some() {
                load(&tx, ctx, required(input, "SecretId")?)?;
            }
            let policy = policy::parse(required(input, "ResourcePolicy")?)?;
            let findings = policy::findings(&policy);
            json!({"PolicyValidationPassed":findings.is_empty(),"ValidationErrors":findings})
        }
        _ => {
            let mut secret = load(&tx, ctx, required(input, "SecretId")?)?;
            let arn = required(&secret, "ARN")?.to_owned();
            if let Some(owner) = secret["OwningService"].as_str()
                && !(owner == "events-webhook" && matches!(action, "PutSecretValue" | "UpdateSecretVersionStage" | "DeleteSecret" | "RestoreSecret"))
                && matches!(
                    action,
                    "PutSecretValue"
                        | "UpdateSecret"
                        | "UpdateSecretVersionStage"
                        | "DeleteSecret"
                        | "RestoreSecret"
                        | "RotateSecret"
                        | "CancelRotateSecret"
                        | "ReplicateSecretToRegions"
                        | "RemoveRegionsFromReplication"
                        | "StopReplicationToReplica"
                )
            {
                return Err(Error::new(
                    "InvalidRequestException",
                    format!(
                        "This secret is managed by {owner}; use the owning service to modify or delete it"
                    ),
                ));
            }
            if matches!(
                action,
                "PutSecretValue"
                    | "UpdateSecret"
                    | "UpdateSecretVersionStage"
                    | "DeleteSecret"
                    | "RestoreSecret"
                    | "TagResource"
                    | "UntagResource"
                    | "PutResourcePolicy"
                    | "DeleteResourcePolicy"
                    | "RotateSecret"
                    | "CancelRotateSecret"
            ) {
                replication::writable(&secret)?;
            }
            let result = match action {
                "ReplicateSecretToRegions" => replication::add(&tx, ctx, &mut secret, input, deferred)?,
                "RemoveRegionsFromReplication" => {
                    replication::remove(&tx, ctx, &mut secret, input)?
                }
                "StopReplicationToReplica" => replication::promote(&tx, ctx, &mut secret)?,
                "DescribeSecret" => {
                    describe(&tx, &mut secret)?;
                    secret
                        .as_object_mut()
                        .expect("secret")
                        .remove("ResourcePolicy");
                    secret.clone()
                }
                "PutSecretValue" => {
                    active(&secret)?;
                    put_version(&tx, ctx, &mut secret, input)?
                }
                "UpdateSecret" => {
                    active(&secret)?;
                    if input.get("KmsKeyId").is_some() {
                        let key = resolve_key(&tx, ctx, key_input(input)?)?;
                        if secret["KmsKeyId"] != key["Arn"] {
                            let mut values = labeled_versions(&tx, &arn)?;
                            encryption::set_key(&mut secret, &key);
                            #[cfg(feature="kms")]
                            encryption::validate(&tx,ctx,&secret)?;
                            for (id, version) in &mut values {
                                if stages(version).iter().any(|stage| {
                                    matches!(
                                        stage.as_str(),
                                        "AWSCURRENT" | "AWSPREVIOUS" | "AWSPENDING"
                                    )
                                }) {
                                    #[cfg(feature="kms")]
                                    if let Some(payload)=encryption::rekey(&tx,ctx,&secret,id,version)? {
                                        encryption::replace(version,&payload);
                                    }
                                    #[cfg(not(feature="kms"))]
                                    return Err(Error::unsupported("Changing this secret key requires KMS"));
                                }
                            }
                            save_versions(&tx, &arn, &values)?;
                        }
                        encryption::set_key(&mut secret, &key);
                    }
                    if let Some(description) = input.get("Description") {
                        validate_description(description)?;
                        secret["Description"] = description.clone();
                    }
                    secret["LastChangedDate"] = json!(now());
                    save(&tx, &secret)?;
                    if input.get("SecretString").is_some() || input.get("SecretBinary").is_some() {
                        put_version(&tx, ctx, &mut secret, input)?
                    } else {
                        identity(&secret)
                    }
                }
                "DeleteSecret" => {
                    if secret["ReplicationStatus"]
                        .as_array()
                        .is_some_and(|statuses| !statuses.is_empty())
                    {
                        return Err(Error::new(
                            "InvalidRequestException",
                            "Remove replica regions before deleting the primary secret",
                        ));
                    }
                    if input["ForceDeleteWithoutRecovery"] == true
                        && input.get("RecoveryWindowInDays").is_some()
                    {
                        return Err(invalid(
                            "Force deletion and a recovery window cannot be combined",
                        ));
                    }
                    let days = input["RecoveryWindowInDays"].as_i64().unwrap_or(30);
                    if !(7..=30).contains(&days) {
                        return Err(invalid("RecoveryWindowInDays must be 7 to 30"));
                    }
                    let deletion = if input["ForceDeleteWithoutRecovery"] == true {
                        tx.execute("DELETE FROM secrets WHERE arn=?1", [&arn])?;
                        now()
                    } else {
                        let deadline = secret["DeletedDate"]
                            .as_f64()
                            .unwrap_or_else(|| now() + days as f64 * 86400.0);
                        secret["DeletedDate"] = json!(deadline);
                        save(&tx, &secret)?;
                        deadline
                    };
                    let mut result = identity(&secret);
                    result["DeletionDate"] = json!(deletion);
                    result
                }
                "RestoreSecret" => {
                    secret
                        .as_object_mut()
                        .expect("secret")
                        .remove("DeletedDate");
                    save(&tx, &secret)?;
                    identity(&secret)
                }
                "ListSecretVersionIds" => {
                    active(&secret)?;
                    let (limit, offset) = page_bounds(input)?;
                    let labeled = if input["IncludeDeprecated"] == true {
                        ""
                    } else {
                        " AND json_array_length(document,'$.VersionStages')>0"
                    };
                    let index = if input["IncludeDeprecated"] == true {
                        ""
                    } else {
                        " INDEXED BY secret_versions_labeled"
                    };
                    let mut statement = tx.prepare(&format!(
                        "SELECT id,json_extract(document,'$.VersionStages'),
                         json_extract(document,'$.CreatedDate'),json_extract(document,'$.LastAccessedDate')
                         FROM secret_versions{index} WHERE arn=?1{labeled} ORDER BY id LIMIT ?2 OFFSET ?3"
                    ))?;
                    let rows = statement.query_map(params![arn, (limit + 1) as i64, offset as i64], |row| {
                        Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?,
                            row.get::<_, f64>(2)?, row.get::<_, Option<f64>>(3)?))
                    })?;
                    let mut values = Vec::new();
                    for row in rows {
                        let (id, labels, created, accessed) = row?;
                        let mut value = json!({"VersionId":id,"VersionStages":serde_json::from_str::<Value>(&labels)?,"CreatedDate":created});
                        if let Some(accessed) = accessed {
                            value["LastAccessedDate"] = json!(accessed);
                        }
                        values.push(value);
                    }
                    if values.is_empty() && offset > 0 {
                        let count: i64 = tx.query_row(
                            &format!("SELECT count(*) FROM secret_versions{index} WHERE arn=?1{labeled}"),
                            [&arn], |row| row.get(0),
                        )?;
                        if offset as i64 > count {
                            return Err(invalid("Invalid next token"));
                        }
                    }
                    let more = values.len() > limit;
                    values.truncate(limit);
                    let mut result = json!({"Versions":values});
                    if more {
                        result["NextToken"] = json!((offset + limit).to_string());
                    }
                    result["ARN"] = secret["ARN"].clone();
                    result["Name"] = secret["Name"].clone();
                    result
                }
                "UpdateSecretVersionStage" => {
                    active(&secret)?;
                    let stage = required(input, "VersionStage")?;
                    validate_stage(stage)?;
                    let to = input["MoveToVersionId"].as_str();
                    let from = input["RemoveFromVersionId"].as_str();
                    if to.is_none() && from.is_none() {
                        return Err(invalid("Supply MoveToVersionId or RemoveFromVersionId"));
                    }
                    let mut values = labeled_versions(&tx, &arn)?;
                    for id in [to, from].into_iter().flatten() {
                        if !values.contains_key(id) {
                            let version = load_version(&tx, &arn, id)?
                                .ok_or_else(|| not_found("The requested secret version does not exist"))?;
                            values.insert(id.to_owned(), version);
                        }
                    }
                    let owner = values
                        .iter()
                        .find(|(_, value)| stages(value).contains(&stage.to_owned()))
                        .map(|(id, _)| id.clone());
                    if from.is_some_and(|id| owner.as_deref() != Some(id))
                        || owner
                            .as_deref()
                            .is_some_and(|id| Some(id) != to && Some(id) != from)
                    {
                        return Err(Error::new(
                            "InvalidParameterException",
                            "RemoveFromVersionId does not identify the stage's current version",
                        ));
                    }
                    move_stage(&mut values, stage, to);
                    save_versions(&tx, &arn, &values)?;
                    secret["LastChangedDate"] = json!(now());
                    save(&tx, &secret)?;
                    identity(&secret)
                }
                "TagResource" | "UntagResource" => {
                    active(&secret)?;
                    let mut tags: BTreeMap<String, String> = secret["Tags"]
                        .as_array()
                        .expect("tags")
                        .iter()
                        .map(|tag| {
                            (
                                tag["Key"].as_str().expect("tag key").to_owned(),
                                tag["Value"].as_str().expect("tag value").to_owned(),
                            )
                        })
                        .collect();
                    if action == "TagResource" {
                        for tag in parse_tags(&input["Tags"])?.as_array().expect("tags") {
                            tags.insert(
                                tag["Key"].as_str().expect("tag key").into(),
                                tag["Value"].as_str().expect("tag value").into(),
                            );
                        }
                    } else {
                        for key in input["TagKeys"]
                            .as_array()
                            .ok_or_else(|| invalid("TagKeys must be an array"))?
                        {
                            tags.remove(
                                key.as_str()
                                    .ok_or_else(|| invalid("TagKeys must contain strings"))?,
                            );
                        }
                    }
                    if tags.len() > 50 {
                        return Err(invalid("At most 50 tags are allowed"));
                    }
                    secret["Tags"] = json!(
                        tags.into_iter()
                            .map(|(key, value)| json!({"Key":key,"Value":value}))
                            .collect::<Vec<_>>()
                    );
                    authorization::check_secret(&tx,ctx,action,input,&secret)?;
                    save(&tx, &secret)?;
                    json!({})
                }
                "GetResourcePolicy" => {
                    let mut result = identity(&secret);
                    if let Some(policy) = secret.get("ResourcePolicy") {
                        result["ResourcePolicy"] = policy.clone();
                    }
                    result
                }
                "PutResourcePolicy" => {
                    active(&secret)?;
                    let policy = required(input, "ResourcePolicy")?;
                    let parsed = policy::parse(policy)?;
                    let block = match input.get("BlockPublicPolicy") {
                        None => false,
                        Some(value) => value.as_bool().ok_or_else(|| invalid("BlockPublicPolicy must be a boolean"))?,
                    };
                    if block && !policy::findings(&parsed).is_empty() {
                        return Err(Error::new("PublicPolicyException", "The resource policy grants broad access to the secret"));
                    }
                    secret["ResourcePolicy"] = json!(policy);
                    save(&tx, &secret)?;
                    identity(&secret)
                }
                "DeleteResourcePolicy" => {
                    active(&secret)?;
                    secret
                        .as_object_mut()
                        .expect("secret")
                        .remove("ResourcePolicy");
                    save(&tx, &secret)?;
                    identity(&secret)
                }
                _ => return Err(Error::unsupported(action)),
            };
            if matches!(
                action,
                "PutSecretValue"
                    | "UpdateSecret"
                    | "UpdateSecretVersionStage"
                    | "TagResource"
                    | "UntagResource"
                    | "PutResourcePolicy"
                    | "DeleteResourcePolicy"
            ) {
                replication::synchronize(&tx, ctx, &mut secret, deferred)?;
            }
            result
        }
    };
    tx.commit()?;
    if let Some(fields) = result.as_object_mut() {
        fields.remove("KmsKeyManager");
        fields.remove("KmsRemote");
    }
    Ok(result)
}

// Shared with SSM references so value reads and access metadata use one transaction.
pub(crate) fn get_secret_value(
    db: &Connection,
    ctx: &Context,
    input: &Value,
) -> Result<Value, Error> {
    authorization::check(db,ctx,"GetSecretValue",input)?;
    let (mut secret, id, version) = select_value(db, ctx, input)?;
    let value = read_value(db, ctx, required(&secret, "ARN")?, &id, &version)?;
    finish_read(db, &mut secret, &id, &version, &value)
}

fn select_value(
    db: &Connection,
    ctx: &Context,
    input: &Value,
) -> Result<(Value, String, Value), Error> {
    let secret = load(db, ctx, required(input, "SecretId")?)?;
    if secret["DeletedDate"]
        .as_f64()
        .is_some_and(|date| date <= now())
    {
        return Err(not_found("The requested secret does not exist"));
    }
    let arn = required(&secret, "ARN")?.to_owned();
    active(&secret)?;
    let id = input["VersionId"].as_str();
    let stage = input["VersionStage"].as_str().or(if id.is_none() {
        Some("AWSCURRENT")
    } else {
        None
    });
    // Pin the partial index: without statistics SQLite can prefer the primary key
    // and parse every deprecated payload just to test its labels.
    let row: Option<(String, String)> = if let Some(id) = id {
        db.query_row(
            "SELECT id,document FROM secret_versions WHERE arn=?1 AND id=?2",
            params![arn, id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        ).optional()?
    } else {
        db.query_row(
            "SELECT id,document FROM secret_versions INDEXED BY secret_versions_labeled
             WHERE arn=?1 AND json_array_length(document,'$.VersionStages')>0
             AND EXISTS(SELECT 1 FROM json_each(json_extract(document,'$.VersionStages')) WHERE value=?2)
             ORDER BY id LIMIT 1",
            params![arn, stage],
            |row| Ok((row.get(0)?, row.get(1)?)),
        ).optional()?
    };
    let (id, document) = row
        .ok_or_else(|| not_found("The requested secret version does not exist"))?;
    let version: Value = serde_json::from_str(&document)?;
    if stage.is_some_and(|stage| !stages(&version).iter().any(|label| label == stage)) {
        return Err(not_found("The requested secret version does not exist"));
    }
    Ok((secret, id, version))
}

fn finish_read(
    db: &Connection,
    secret: &mut Value,
    id: &str,
    version: &Value,
    value: &Value,
) -> Result<Value, Error> {
    let arn = required(secret, "ARN")?.to_owned();
    let mut result = identity(secret);
    result["VersionId"] = json!(id);
    for field in ["SecretString", "SecretBinary"] {
        if let Some(value) = value.get(field) {
            result[field] = value.clone();
        }
    }
    for field in ["VersionStages", "CreatedDate"] {
        result[field] = version[field].clone();
    }
    let accessed = (now() / 86400.0).floor() * 86400.0;
    db.execute(
        "UPDATE secret_versions SET document=json_set(document,'$.LastAccessedDate',?3) WHERE arn=?1 AND id=?2",
        params![arn, id, accessed],
    )?;
    secret["LastAccessedDate"] = json!(accessed);
    save(db, secret)?;
    Ok(result)
}

/// Create encrypted credentials within the RDS instance creation transaction.
#[cfg(all(feature = "rds", feature = "kms"))]
pub(crate) fn create_rds_secret(
    db: &Connection,
    ctx: &Context,
    instance: &Value,
    key_id: Option<&str>,
) -> Result<(Value, String), Error> {
    let metadata = resolve_key(db, ctx, key_id.unwrap_or("alias/aws/secretsmanager"))?;
    let key = required(&metadata, "Arn")?;
    let cluster = instance.get("DBClusterArn").is_some();
    let name = format!("rds!{}", required(instance, if cluster { "DbClusterResourceId" } else { "DbiResourceId" })?);
    let arn = format!(
        "arn:{}:secretsmanager:{}:{}:secret:{}-{}",
        ctx.partition(),
        ctx.region,
        ctx.account,
        name,
        &uuid::Uuid::new_v4().simple().to_string()[..6]
    );
    let mut secret = json!({"ARN":arn,"Name":name,"CreatedDate":now(),"LastChangedDate":now(),"RotationEnabled":true,"RotationRules":{"AutomaticallyAfterDays":7},"NextRotationDate":now()+604800.0,"OwningService":"rds","KmsKeyId":key,"KmsKeyManager":metadata["KeyManager"],"Description":format!("Managed RDS master user secret for {}",required(instance,if cluster {"DBClusterIdentifier"} else {"DBInstanceIdentifier"})?),"Tags":[{"Key":if cluster {"aws:rds:primaryDBClusterArn"} else {"aws:rds:primaryDBInstanceArn"},"Value":instance[if cluster {"DBClusterArn"} else {"DBInstanceArn"}]},{"Key":"aws:secretsmanager:owningService","Value":"rds"}]});
    db.execute(
        "INSERT INTO secrets(arn,account,region,name,document) VALUES(?1,?2,?3,?4,?5)",
        params![arn, ctx.account, ctx.region, name, secret.to_string()],
    )?;
    let password = format!(
        "{}{}",
        uuid::Uuid::new_v4().simple(),
        uuid::Uuid::new_v4().simple()
    );
    let mut credentials = crate::rds::secret_connection(instance);
    credentials["username"] = instance["MasterUsername"].clone();
    credentials["password"] = json!(password);
    put_version(
        db,
        ctx,
        &mut secret,
        &json!({"SecretString":credentials.to_string()}),
    )?;
    Ok((
        json!({"SecretArn":arn,"SecretStatus":"creating","KmsKeyId":key}),
        password,
    ))
}

/// Stage a newly managed credential without publishing it before PostgreSQL accepts it.
#[cfg(all(feature = "rds", feature = "kms"))]
pub(crate) fn prepare_rds_management(
    db: &Connection,
    ctx: &Context,
    instance: &Value,
    key_id: Option<&str>,
) -> Result<(Value, String), Error> {
    let (secret, _) = create_rds_secret(db, ctx, instance, key_id)?;
    let arn = required(&secret, "SecretArn")?;
    let mut values = versions(db, arn)?;
    let (id, version) = values
        .iter_mut()
        .next()
        .ok_or_else(|| Error::internal("New RDS secret has no version"))?;
    let id = id.clone();
    version["VersionStages"] = json!(["AWSPENDING"]);
    save_versions(db, arn, &values)?;
    Ok((secret, id))
}

#[cfg(all(feature = "rds", feature = "kms"))]
pub(crate) fn prepare_rds_rotation(
    db: &Connection,
    ctx: &Context,
    arn: &str,
    instance: &Value,
    pending: Option<&str>,
    supplied_password: Option<&str>,
) -> Result<(String, String), Error> {
    let mut secret = load(db, ctx, arn)?;
    if secret["OwningService"] != "rds" {
        return Err(Error::new(
            "InvalidRequestException",
            "The secret is not owned by RDS",
        ));
    }
    active(&secret)?;
    if let Some(id) = pending {
        let version = load_version(db, arn, id)?
            .ok_or_else(|| not_found("Pending RDS secret version is missing"))?;
        let value = read_value(db, ctx, arn, id, &version)?;
        let credentials: Value = serde_json::from_str(required(&value, "SecretString")?)?;
        if credentials["username"] != instance["MasterUsername"] {
            return Err(Error::internal(
                "Pending RDS secret username does not match the database",
            ));
        }
        return Ok((id.into(), required(&credentials, "password")?.into()));
    }
    let password = supplied_password.map(str::to_owned).unwrap_or_else(|| {
        format!(
            "{}{}",
            uuid::Uuid::new_v4().simple(),
            uuid::Uuid::new_v4().simple()
        )
    });
    let mut credentials = crate::rds::secret_connection(instance);
    credentials["username"] = instance["MasterUsername"].clone();
    credentials["password"] = json!(password);
    let result = put_version(
        db,
        ctx,
        &mut secret,
        &json!({"SecretString":credentials.to_string(),"VersionStages":["AWSPENDING"]}),
    )?;
    Ok((required(&result, "VersionId")?.into(), password))
}

#[cfg(all(feature = "rds", feature = "kms"))]
pub(crate) fn finish_rds_rotation(
    db: &Connection,
    ctx: &Context,
    arn: &str,
    id: &str,
) -> Result<(), Error> {
    let mut secret = load(db, ctx, arn)?;
    if secret["OwningService"] != "rds" {
        return Err(Error::new(
            "InvalidRequestException",
            "The secret is not owned by RDS",
        ));
    }
    let mut values = labeled_versions(db, arn)?;
    if !values
        .get(id)
        .is_some_and(|v| stages(v).iter().any(|s| s == "AWSPENDING"))
    {
        return Err(Error::internal("Pending RDS secret version is missing"));
    }
    move_stage(&mut values, "AWSCURRENT", Some(id));
    move_stage(&mut values, "AWSPENDING", None);
    save_versions(db, arn, &values)?;
    secret["LastRotatedDate"] = json!(now());
    secret["LastChangedDate"] = secret["LastRotatedDate"].clone();
    secret["RotationEnabled"] = json!(true);
    secret["RotationRules"] = json!({"AutomaticallyAfterDays":7});
    secret["NextRotationDate"] = json!(now() + 604800.0);
    save(db, &secret)
}

#[cfg(all(feature = "rds", feature = "kms"))]
pub(crate) fn schedule_rds_rotation(
    db: &Connection,
    ctx: &Context,
    arn: &str,
) -> Result<(), Error> {
    let mut secret = load(db, ctx, arn)?;
    if secret["OwningService"] != "rds" {
        return Err(Error::new(
            "InvalidRequestException",
            "The secret is not owned by RDS",
        ));
    }
    if secret.get("NextRotationDate").is_none() {
        secret["RotationEnabled"] = json!(true);
        secret["RotationRules"] = json!({"AutomaticallyAfterDays":7});
        secret["NextRotationDate"] =
            json!(secret["CreatedDate"].as_f64().unwrap_or_else(now) + 604800.0);
        save(db, &secret)?;
    }
    Ok(())
}

fn load(db: &Connection, ctx: &Context, id: &str) -> Result<Value, Error> {
    let query = if id.starts_with("arn:") {
        "SELECT document FROM secrets WHERE account=?1 AND region=?2 AND arn=?3"
    } else {
        "SELECT document FROM secrets WHERE account=?1 AND region=?2 AND name=?3"
    };
    let mut value: Option<String> = db
        .query_row(query, params![ctx.account, ctx.region, id], |row| row.get(0))
        .optional()?;
    if value.is_none()
        && let Some(name) = id.strip_prefix(&format!(
            "arn:{}:secretsmanager:{}:{}:secret:", ctx.partition(), ctx.region, ctx.account
        ))
    {
        // Exact full ARNs win when another secret's name includes that ARN's
        // random suffix. Partial ARNs omit only the suffix, never account scope.
        value = db.query_row(
            "SELECT document FROM secrets WHERE account=?1 AND region=?2 AND name=?3",
            params![ctx.account, ctx.region, name], |row| row.get(0),
        ).optional()?;
    }
    serde_json::from_str(&value.ok_or_else(|| not_found("The requested secret does not exist"))?)
        .map_err(Into::into)
}
fn save(db: &Connection, secret: &Value) -> Result<(), Error> {
    db.execute(
        "UPDATE secrets SET document=?2 WHERE arn=?1",
        params![required(secret, "ARN")?, secret.to_string()],
    )?;
    Ok(())
}
fn identity(secret: &Value) -> Value {
    json!({"ARN":secret["ARN"],"Name":secret["Name"]})
}
fn load_version(db: &Connection, arn: &str, id: &str) -> Result<Option<Value>, Error> {
    let document: Option<String> = db.query_row(
        "SELECT document FROM secret_versions WHERE arn=?1 AND id=?2",
        params![arn, id], |row| row.get(0),
    ).optional()?;
    document.map(|document| serde_json::from_str(&document).map_err(Into::into)).transpose()
}
fn labeled_versions(db: &Connection, arn: &str) -> Result<BTreeMap<String, Value>, Error> {
    let mut statement = db.prepare(
        "SELECT id,document FROM secret_versions INDEXED BY secret_versions_labeled
         WHERE arn=?1 AND json_array_length(document,'$.VersionStages')>0 ORDER BY id",
    )?;
    let rows = statement.query_map([arn], |row| {
        Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
    })?;
    let mut versions = BTreeMap::new();
    for row in rows {
        let (id, document) = row?;
        versions.insert(id, serde_json::from_str(&document)?);
    }
    Ok(versions)
}
fn versions(db: &Connection, arn: &str) -> Result<BTreeMap<String, Value>, Error> {
    let mut statement =
        db.prepare("SELECT id,document FROM secret_versions WHERE arn=?1 ORDER BY id")?;
    let rows = statement
        .query_map([arn], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    rows.into_iter()
        .map(|(id, value)| Ok((id, serde_json::from_str(&value)?)))
        .collect()
}
fn stages(version: &Value) -> Vec<String> {
    version["VersionStages"]
        .as_array()
        .expect("version stages")
        .iter()
        .map(|stage| stage.as_str().expect("stage").to_owned())
        .collect()
}
fn save_versions(
    db: &Connection,
    arn: &str,
    values: &BTreeMap<String, Value>,
) -> Result<(), Error> {
    for (id, value) in values {
        db.execute("INSERT INTO secret_versions(arn,id,document) VALUES(?1,?2,?3) ON CONFLICT(arn,id) DO UPDATE SET document=excluded.document", params![arn,id,value.to_string()])?;
    }
    Ok(())
}
fn move_stage(values: &mut BTreeMap<String, Value>, stage: &str, to: Option<&str>) {
    let previous = values
        .iter()
        .find(|(_, value)| stages(value).contains(&stage.to_owned()))
        .map(|(id, _)| id.clone());
    if previous.as_deref() == to {
        return;
    }
    if stage == "AWSCURRENT"
        && let Some(previous) = &previous
    {
        move_stage(values, "AWSPREVIOUS", Some(previous));
    }
    for (id, value) in values.iter_mut() {
        let mut labels = stages(value);
        labels.retain(|label| label != stage);
        if to == Some(id.as_str()) {
            labels.push(stage.to_owned());
        }
        value["VersionStages"] = json!(labels);
    }
}
fn validate_name(name: &str) -> Result<(), Error> {
    if name.len() > 512
        || !name
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"/_+=.@-".contains(&c))
    {
        return Err(invalid("Invalid secret name"));
    }
    Ok(())
}

fn new_secret(ctx: &Context, input: &Value) -> Result<Value, Error> {
    let name = required(input, "Name")?;
    validate_name(name)?;
    let arn = format!(
        "arn:{}:secretsmanager:{}:{}:secret:{}-{}",
        ctx.partition(),
        ctx.region,
        ctx.account,
        name,
        &uuid::Uuid::new_v4().simple().to_string()[..6]
    );
    let mut secret =
        json!({"ARN":arn,"Name":name,"CreatedDate":now(),"LastChangedDate":now(),"Tags":[]});
    if let Some(description) = input.get("Description") {
        validate_description(description)?;
        secret["Description"] = description.clone();
    }
    if let Some(tags) = input.get("Tags") {
        secret["Tags"] = parse_tags(tags)?;
    }
    Ok(secret)
}

fn version_input(input: &Value) -> Result<(String, Value), Error> {
    let string = input.get("SecretString");
    let binary = input.get("SecretBinary");
    if string.is_some() == binary.is_some() {
        return Err(invalid(
            "Supply exactly one of SecretString and SecretBinary",
        ));
    }
    if let Some(value) = string {
        let value = value
            .as_str()
            .ok_or_else(|| invalid("SecretString must be a string"))?;
        if value.is_empty() || value.len() > 65536 {
            return Err(invalid("SecretString must contain 1 to 65536 bytes"));
        }
    }
    if let Some(value) = binary {
        let data = STANDARD
            .decode(
                value
                    .as_str()
                    .ok_or_else(|| invalid("SecretBinary must be base64"))?,
            )
            .map_err(|_| invalid("SecretBinary must be base64"))?;
        if data.is_empty() || data.len() > 65536 {
            return Err(invalid("SecretBinary must contain 1 to 65536 bytes"));
        }
    }
    let id = input["ClientRequestToken"]
        .as_str()
        .map(str::to_owned)
        .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
    if !(32..=64).contains(&id.len()) {
        return Err(invalid(
            "ClientRequestToken must contain 32 to 64 characters",
        ));
    }
    let mut value = json!({});
    for field in ["SecretString", "SecretBinary"] {
        if let Some(data) = input.get(field) {
            value[field] = data.clone();
        }
    }
    Ok((id, value))
}

fn version_labels(input: &Value) -> Result<BTreeSet<String>, Error> {
    if let Some(labels) = input.get("VersionStages") {
        let labels = labels
            .as_array()
            .ok_or_else(|| invalid("VersionStages must be an array"))?;
        if labels.is_empty() || labels.len() > 20 {
            return Err(invalid("VersionStages requires 1 to 20 stages"));
        }
        labels
            .iter()
            .map(|stage| {
                let stage = stage
                    .as_str()
                    .ok_or_else(|| invalid("Version stages must be strings"))?;
                validate_stage(stage)?;
                Ok(stage.to_owned())
            })
            .collect()
    } else {
        Ok(BTreeSet::from(["AWSCURRENT".into()]))
    }
}

fn put_version(
    db: &Connection,
    ctx: &Context,
    secret: &mut Value,
    input: &Value,
) -> Result<Value, Error> {
    let (id, value) = version_input(input)?;
    let arn = required(secret, "ARN")?;
    let mut values = labeled_versions(db, arn)?;
    if !values.contains_key(&id)
        && let Some(existing) = load_version(db, arn, &id)?
    {
        values.insert(id.clone(), existing);
    }
    if let Some(existing) = values.get(&id) {
        let existing = read_value(db, ctx, arn, &id, existing)?;
        if existing != value {
            return Err(Error::new(
                "ResourceExistsException",
                "The version already exists with different secret data",
            ));
        }
    } else {
        let labels = version_labels(input)?;
        let mut version = value;
        version["CreatedDate"] = json!(now());
        version["VersionStages"] = json!([]);
        encrypt_value(db, ctx, secret, &id, &mut version)?;
        values.insert(id.clone(), version);
        for stage in labels {
            move_stage(&mut values, &stage, Some(&id));
        }
        save_versions(db, arn, &values)?;
        secret["LastChangedDate"] = json!(now());
        save(db, secret)?;
    }
    let mut result = identity(secret);
    result["VersionId"] = json!(id);
    result["VersionStages"] = values[&id]["VersionStages"].clone();
    Ok(result)
}
fn describe(db: &Connection, secret: &mut Value) -> Result<(), Error> {
    if secret["KmsKeyManager"] == "AWS" {
        secret.as_object_mut().expect("secret").remove("KmsKeyId");
    }
    secret.as_object_mut().expect("secret").remove("KmsKeyManager");
    secret.as_object_mut().expect("secret").remove("KmsRemote");
    if secret["ReplicationStatus"]
        .as_array()
        .is_some_and(|statuses| !statuses.is_empty())
    {
        secret["PrimaryRegion"] = json!(required(secret, "ARN")?.split(':').nth(3));
    }
    // Older state wrote a false flag even when rotation had never been configured.
    if secret["RotationEnabled"] == false
        && ["RotationRules", "RotationLambdaARN", "LastRotatedDate"]
            .iter()
            .all(|field| secret.get(*field).is_none())
    {
        secret
            .as_object_mut()
            .expect("secret")
            .remove("RotationEnabled");
    }
    if let Some(accessed) = secret["LastAccessedDate"].as_f64() {
        secret["LastAccessedDate"] = json!((accessed / 86400.0).floor() * 86400.0);
    }
    let mut statement = db.prepare(
        "SELECT id,json_extract(document,'$.VersionStages') FROM secret_versions INDEXED BY secret_versions_labeled
         WHERE arn=?1 AND json_array_length(document,'$.VersionStages')>0 ORDER BY id",
    )?;
    let rows = statement.query_map([required(secret, "ARN")?], |row| {
        Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
    })?;
    let mut labels = BTreeMap::new();
    for row in rows {
        let (id, stages) = row?;
        labels.insert(id, serde_json::from_str::<Value>(&stages)?);
    }
    secret["VersionIdsToStages"] = json!(labels);
    Ok(())
}
fn validate_filters(value: &Value) -> Result<&Vec<Value>, Error> {
    let filters = value.as_array().filter(|filters| filters.len() <= 10)
        .ok_or_else(|| invalid("Filters must contain at most 10 filters"))?;
    for filter in filters {
        if !matches!(required(filter, "Key")?, "name" | "description" | "owning-service" | "primary-region" | "tag-key" | "tag-value" | "all") {
            return Err(invalid("Invalid filter key"));
        }
        let values = filter["Values"].as_array().filter(|values| (1..=10).contains(&values.len()))
            .ok_or_else(|| invalid("Filters require 1 to 10 values"))?;
        if values.iter().any(|value| value.as_str().is_none_or(|value| value.len() > 512)) {
            return Err(invalid("Filter values must be strings of at most 512 bytes"));
        }
    }
    Ok(filters)
}
fn filter_words(value: &str) -> Vec<String> {
    let mut words = Vec::new();
    let mut word = String::new();
    let mut previous = ' ';
    for c in value.chars() {
        if !c.is_alphanumeric()
            || (previous.is_lowercase() && c.is_uppercase())
            || (previous.is_alphabetic() && c.is_numeric())
        {
            if !word.is_empty() {
                words.push(std::mem::take(&mut word));
            }
        }
        if c.is_alphanumeric() {
            word.extend(c.to_lowercase());
        }
        previous = c;
    }
    if !word.is_empty() {
        words.push(word);
    }
    words
}
fn matches_filter(secret: &Value, filter: &Value) -> Result<bool, Error> {
    let key = required(filter, "Key")?;
    let values = filter["Values"]
        .as_array()
        .ok_or_else(|| invalid("Filter values must be an array"))?;
    let candidates = match key {
        "all" => {
            let mut attributes = vec![secret["Name"].as_str().unwrap_or_default(), secret["Description"].as_str().unwrap_or_default()];
            for tag in secret["Tags"].as_array().expect("tags") {
                attributes.push(tag["Key"].as_str().unwrap_or_default());
                attributes.push(tag["Value"].as_str().unwrap_or_default());
            }
            attributes
        }
        "name" => vec![secret["Name"].as_str().unwrap_or_default()],
        "description" => vec![secret["Description"].as_str().unwrap_or_default()],
        "owning-service" => vec![secret["OwningService"].as_str().unwrap_or_default()],
        "primary-region" => vec![secret["PrimaryRegion"].as_str().unwrap_or_else(|| {
            secret["ARN"]
                .as_str()
                .and_then(|arn| arn.split(':').nth(3))
                .unwrap_or_default()
        })],
        "tag-key" | "tag-value" => secret["Tags"]
            .as_array()
            .expect("tags")
            .iter()
            .map(|tag| {
                tag[if key == "tag-key" { "Key" } else { "Value" }]
                    .as_str()
                    .unwrap_or_default()
            })
            .collect(),
        _ => return Err(Error::unsupported("Secrets Manager filter")),
    };
    let mut matched = false;
    for value in values {
        let value = value
            .as_str()
            .ok_or_else(|| invalid("Filter values must be strings"))?;
        let negative = value.starts_with('!');
        let value = value.strip_prefix('!').unwrap_or(value);
        let found = candidates.iter().any(|candidate| {
            if key == "all" {
                let words = filter_words(value);
                words.is_empty() || filter_words(candidate).iter().any(|word| words.iter().any(|prefix| word.starts_with(prefix)))
            } else if key == "description" {
                candidate.to_lowercase().starts_with(&value.to_lowercase())
            } else {
                candidate.starts_with(value)
            }
        });
        matched |= if negative { !found } else { found };
    }
    Ok(matched)
}
fn page_bounds(input: &Value) -> Result<(usize, usize), Error> {
    let limit = input["MaxResults"].as_u64().unwrap_or(100);
    if !(1..=100).contains(&limit) {
        return Err(invalid("MaxResults must be 1 to 100"));
    }
    let offset = input["NextToken"]
        .as_str()
        .map(|token| {
            token
                .parse::<usize>()
                .map_err(|_| invalid("Invalid next token"))
        })
        .transpose()?
        .unwrap_or(0);
    if offset > i64::MAX as usize {
        return Err(invalid("Invalid next token"));
    }
    Ok((limit as usize, offset))
}
fn page(field: &str, values: Vec<Value>, input: &Value) -> Result<Value, Error> {
    let (limit, offset) = page_bounds(input)?;
    if offset > values.len() {
        return Err(invalid("Invalid next token"));
    }
    let next = offset.saturating_add(limit);
    let more = next < values.len();
    let mut result =
        json!({field:values.into_iter().skip(offset).take(limit).collect::<Vec<_>>()});
    if more {
        result["NextToken"] = json!(next.to_string());
    }
    Ok(result)
}
fn parse_tags(value: &Value) -> Result<Value, Error> {
    let mut tags = BTreeMap::new();
    for tag in value
        .as_array()
        .ok_or_else(|| invalid("Tags must be an array"))?
    {
        let key = required(tag, "Key")?;
        let value = tag["Value"].as_str().unwrap_or_default();
        if key.len() > 128 || value.len() > 256 {
            return Err(invalid("Invalid tag length"));
        }
        tags.insert(key.to_owned(), value.to_owned());
    }
    if tags.len() > 50 {
        return Err(invalid("At most 50 tags are allowed"));
    }
    Ok(json!(
        tags.into_iter()
            .map(|(key, value)| json!({"Key":key,"Value":value}))
            .collect::<Vec<_>>()
    ))
}
fn validate_description(value: &Value) -> Result<(), Error> {
    if value.as_str().is_none_or(|value| value.len() > 2048) {
        return Err(invalid("Description must be at most 2048 bytes"));
    }
    Ok(())
}
fn validate_stage(stage: &str) -> Result<(), Error> {
    if stage.is_empty() || stage.len() > 256 {
        return Err(invalid("Version stage must contain 1 to 256 characters"));
    }
    Ok(())
}
fn required<'a>(input: &'a Value, key: &str) -> Result<&'a str, Error> {
    input[key]
        .as_str()
        .filter(|value| !value.is_empty())
        .ok_or_else(|| invalid(format!("Missing {key}")))
}
fn active(secret: &Value) -> Result<(), Error> {
    if secret.get("DeletedDate").is_some() {
        return Err(Error::new(
            "InvalidRequestException",
            "The secret is scheduled for deletion",
        ));
    }
    Ok(())
}
fn invalid(message: impl Into<String>) -> Error {
    Error::new("InvalidParameterException", message)
}
fn not_found(message: &str) -> Error {
    Error::new("ResourceNotFoundException", message)
}
fn now() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("system clock")
        .as_secs_f64()
}

#[cfg_attr(not(feature = "kms"), allow(unused_variables))]
fn resolve_key(db: &Connection, ctx: &Context, id: &str) -> Result<Value, Error> {
    #[cfg(feature = "kms")]
    {
        crate::kms::key_metadata(db, ctx, id)
            .map_err(|error| Error::new("EncryptionFailure", error.message))
    }
    #[cfg(not(feature = "kms"))]
    Err(Error::unsupported(
        "Secret encryption requires KMS; enable the kms feature or configure a kms service endpoint",
    ))
}

fn key_input(input: &Value) -> Result<&str, Error> {
    match input.get("KmsKeyId") {
        None => Ok("alias/aws/secretsmanager"),
        Some(Value::String(id)) if id.is_empty() => Ok("alias/aws/secretsmanager"),
        Some(Value::String(id)) => Ok(id),
        _ => Err(invalid("KmsKeyId must be a string")),
    }
}

#[cfg_attr(not(feature = "kms"), allow(unused_variables))]
fn read_value(
    db: &Connection,
    ctx: &Context,
    arn: &str,
    id: &str,
    version: &Value,
) -> Result<Value, Error> {
    if version.get("KmsCiphertext").is_some() {
        #[cfg(feature = "discovery")]
        if managed_key_source(db, ctx, arn)? == Some(true) {
            return Err(Error::new("ServiceDisabled", "Managed secret requires its independent KMS owner"));
        }
        #[cfg(feature = "kms")]
        {
            let mut first_error = None;
            for candidate in encryption::candidates(version) {
                match crate::kms::secret_key_operation(db, ctx, "Decrypt", &encryption::decrypt_input(candidate,arn,id)?) {
                    Ok(result) => return encryption::open(version,candidate,&result,arn,id),
                    Err(error) => {first_error.get_or_insert(error);}
                }
            }
            return Err(encryption::error(first_error.expect("ciphertext candidate"),false));
        }
        #[cfg(not(feature = "kms"))]
        return Err(Error::unsupported("Reading this secret requires the kms feature"));
    }
    let mut value = json!({});
    for field in ["SecretString", "SecretBinary"] {
        if let Some(data) = version.get(field) {
            value[field] = data.clone();
        }
    }
    Ok(value)
}

#[cfg_attr(not(feature = "kms"), allow(unused_variables))]
fn encrypt_value(
    db: &Connection,
    ctx: &Context,
    secret: &Value,
    id: &str,
    version: &mut Value,
) -> Result<(), Error> {
    let key = secret["KmsKeyId"].as_str().unwrap_or("alias/aws/secretsmanager");
    #[cfg(feature = "kms")]
    {
        let arn = required(secret, "ARN")?;
        #[cfg(feature = "discovery")]
        if managed_key_source(db, ctx, arn)? == Some(true) {
            return Err(Error::new("ServiceDisabled", "Managed secret requires its independent KMS owner"));
        }
        let value = read_value(db, ctx, arn, id, version)?;
        let generated = crate::kms::secret_key_operation(db, ctx, "GenerateDataKey", &json!({"KeyId":key,"EncryptionContext":encryption::context(arn,id)}))
            .map_err(|error| encryption::error(error,true))?;
        let payload=encryption::seal(arn,id,&value,&generated)?;
        encryption::replace(version,&payload);
        Ok(())
    }
    #[cfg(not(feature = "kms"))]
    Err(Error::unsupported(
        "Writing this secret requires the kms feature",
    ))
}

// SSM resolves IDs before stage names and pins the secret identity at its owner.
#[cfg(any(feature = "ssm", feature = "discovery"))]
pub(crate) fn reference_request(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let secret = load(db,ctx,required(input,"SecretId")?)?;
    let arn = required(&secret,"ARN")?;
    let mut request = json!({"SecretId":arn});
    if let Some(selector) = input["Selector"].as_str() {
        let field = if load_version(db,arn,selector)?.is_some() { "VersionId" } else { "VersionStage" };
        request[field] = json!(selector);
    }
    Ok(request)
}

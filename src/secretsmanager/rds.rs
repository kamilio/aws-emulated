//! Durable credentials owned by an independently running RDS service.
use super::*;
use crate::discovery::Discovery;

fn receipt(
    db: &Connection,
    ctx: &Context,
    token: &str,
) -> Result<Option<(String, String, bool, bool)>, Error> {
    Ok(db.query_row("SELECT request,arn,remote_kms,released FROM secret_rds_owners WHERE account=?1 AND region=?2 AND token=?3",params![ctx.account,ctx.region,token],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).optional()?)
}
fn owned(db: &Connection, ctx: &Context, token: &str) -> Result<(Value, bool), Error> {
    let (_, arn, remote, released) =
        receipt(db, ctx, token)?.ok_or_else(|| not_found("RDS secret ownership does not exist"))?;
    if released {
        return Err(not_found("RDS secret ownership was released"));
    }
    let secret = load(db, ctx, &arn)?;
    if secret["OwningService"] != "rds" {
        return Err(Error::internal("RDS secret ownership changed"));
    }
    Ok((secret, remote))
}
pub(super) fn key_source(db: &Connection, ctx: &Context, arn: &str) -> Result<Option<bool>, Error> {
    Ok(db.query_row("SELECT remote_kms FROM secret_rds_owners WHERE account=?1 AND region=?2 AND arn=?3 AND released=0",params![ctx.account,ctx.region,arn],|r|r.get(0)).optional()?)
}
fn services(value: Option<&Discovery>) -> Result<&Discovery, Error> {
    value.ok_or_else(|| Error::new("ServiceDisabled", "RDS-owned secret requires KMS discovery"))
}
fn metadata(secret: &Value, token: &str, version: &str) -> Value {
    json!({"Token":token,"VersionId":version,"MasterUserSecret":{"SecretArn":secret["ARN"],"KmsKeyId":secret["KmsKeyId"],"SecretStatus":"rotating"},"NextRotationDate":secret["NextRotationDate"]})
}
async fn read(
    store: &Store,
    ctx: &Context,
    token: &str,
    id: &str,
    discovery: Option<&Discovery>,
) -> Result<Value, Error> {
    let (secret, remote, version) = {
        let db = store.lock()?;
        let (secret, remote) = owned(&db, ctx, token)?;
        let version = load_version(&db, required(&secret, "ARN")?, id)?
            .ok_or_else(|| not_found("RDS secret version does not exist"))?;
        (secret, remote, version)
    };
    if !stages(&version)
        .iter()
        .any(|s| matches!(s.as_str(), "AWSPENDING" | "AWSCURRENT"))
    {
        return Err(Error::new(
            "InvalidRequestException",
            "RDS credential version is no longer current or pending",
        ));
    }
    let value = if remote {
        discovered::read_value(
            ctx,
            required(&secret, "ARN")?,
            id,
            &version,
            services(discovery)?,
        )
        .await?
    } else {
        read_value(
            &*store.lock()?,
            ctx,
            required(&secret, "ARN")?,
            id,
            &version,
        )?
    };
    let db = store.lock()?;
    let (current, _) = owned(&db, ctx, token)?;
    let current_version = load_version(&db, required(&current, "ARN")?, id)?
        .ok_or_else(|| not_found("RDS secret version disappeared"))?;
    if current["ARN"] != secret["ARN"] || current_version != version {
        return Err(Error::new(
            "InvalidRequestException",
            "RDS secret changed during decryption; retry",
        ));
    }
    let credentials: Value = serde_json::from_str(required(&value, "SecretString")?)?;
    let mut result = metadata(&current, token, id);
    result["Password"] = json!(required(&credentials, "password")?);
    Ok(result)
}
// Older owners omitted connection metadata; keep their immutable versions readable.
fn connection(input: &Value, owner: &str) -> Result<Value, Error> {
    let Some(value) = input.get("Connection") else {
        return Ok(json!({}));
    };
    let name = owner.rsplit(':').next().expect("owner");
    let cluster = owner.split(':').nth(5) == Some("cluster");
    if !matches!(value["engine"].as_str(), Some("aurora-postgresql" | "aurora-mysql") if cluster)
        && !matches!(value["engine"].as_str(), Some("postgres" | "mysql") if !cluster)
        || value[if cluster {
            "dbClusterIdentifier"
        } else {
            "dbInstanceIdentifier"
        }] != name
        || value["host"].as_str().is_none_or(str::is_empty)
        || value["port"]
            .as_u64()
            .is_none_or(|port| !(1150..=65535).contains(&port))
        || value["dbname"].as_str().is_none()
        || value.as_object().is_none_or(|fields| fields.len() != 5)
    {
        return Err(invalid("Invalid RDS secret connection metadata"));
    }
    Ok(value.clone())
}

async fn encrypt(
    store: &Store,
    ctx: &Context,
    secret: &Value,
    id: &str,
    remote: bool,
    discovery: Option<&Discovery>,
    username: &str,
    connection: &Value,
) -> Result<Value, Error> {
    let password = format!(
        "{}{}",
        uuid::Uuid::new_v4().simple(),
        uuid::Uuid::new_v4().simple()
    );
    let mut credentials = connection.clone();
    credentials["username"] = json!(username);
    credentials["password"] = json!(password);
    let mut value = json!({"SecretString":credentials.to_string()});
    if remote {
        value = discovered::encrypted_value(ctx, secret, id, &value, services(discovery)?).await?;
    } else {
        encrypt_value(&*store.lock()?, ctx, secret, id, &mut value)?;
    }
    value["CreatedDate"] = json!(now());
    value["VersionStages"] = json!(["AWSPENDING"]);
    Ok(value)
}

/// Private ownership protocol. Public callers continue to use ordinary Secrets Manager APIs.
pub async fn handle(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
    discovery: Option<&Discovery>,
) -> Result<Value, Error> {
    let token = required(input, "Token")?;
    uuid::Uuid::parse_str(token).map_err(|_| invalid("Invalid RDS secret ownership token"))?;
    if action == "ReleaseRdsSecret" {
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        if let Some((_, arn, _, false)) = receipt(&tx, ctx, token)? {
            tx.execute("DELETE FROM secrets WHERE arn=?1 AND account=?2 AND region=?3 AND json_extract(document,'$.OwningService')='rds'",params![arn,ctx.account,ctx.region])?;
        }
        tx.execute("INSERT INTO secret_rds_owners(account,region,token,request,arn,remote_kms,released) VALUES(?1,?2,?3,'{}','',0,1) ON CONFLICT(account,region,token) DO UPDATE SET released=1",params![ctx.account,ctx.region,token])?;
        tx.commit()?;
        return Ok(json!({"Token":token,"Released":true}));
    }
    let id = required(input, "VersionId")?;
    uuid::Uuid::parse_str(id).map_err(|_| invalid("Invalid RDS credential version"))?;
    match action {
        "AcquireRdsSecret" => {
            let resource = required(input, "ResourceId")?;
            let cluster = resource.starts_with("cluster-");
            let resource_prefix = if cluster { "cluster-" } else { "db-" };
            if !resource.starts_with(resource_prefix)
                || resource.len() != resource_prefix.len() + 32
                || !resource[resource_prefix.len()..]
                    .bytes()
                    .all(|b| b.is_ascii_hexdigit())
            {
                return Err(invalid("Invalid RDS resource ID"));
            }
            let owner = required(input, "Owner")?;
            let prefix = format!(
                "arn:{}:rds:{}:{}:{}:",
                ctx.partition(),
                ctx.region,
                ctx.account,
                if cluster { "cluster" } else { "db" }
            );
            if owner.strip_prefix(&prefix).is_none_or(|name| {
                name.is_empty()
                    || name.len() > 63
                    || !name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
            }) {
                return Err(invalid("RDS owner must belong to this account and region"));
            }
            let username = required(input, "Username")?;
            if username.len() > if cluster { 63 } else { 16 }
                || !username
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'_')
            {
                return Err(invalid("Invalid RDS username"));
            }
            let connection = connection(input, owner)?;
            let previous = receipt(&*store.lock()?, ctx, token)?;
            if let Some((request, _, _, released)) = previous {
                if released {
                    return Err(not_found("RDS secret ownership was released"));
                }
                if serde_json::from_str::<Value>(&request)? != *input {
                    return Err(Error::new(
                        "IdempotentParameterMismatch",
                        "RDS ownership token was reused",
                    ));
                }
                return read(store, ctx, token, id, discovery).await;
            }
            let remote = !cfg!(feature = "kms");
            let key = if remote {
                discovered::resolve_key(
                    ctx,
                    &json!(
                        input["KmsKeyId"]
                            .as_str()
                            .unwrap_or("alias/aws/secretsmanager")
                    ),
                    services(discovery)?,
                )
                .await?
            } else {
                #[cfg(feature = "kms")]
                {
                    let db = store.lock()?;
                    match input["KmsKeyId"].as_str() {
                        Some(key) => resolve_key(&db, ctx, key)?,
                        None => crate::kms::default_service_key(&db, ctx, "secretsmanager")?,
                    }
                }
                #[cfg(not(feature = "kms"))]
                unreachable!()
            };
            let name = format!("rds!{resource}");
            let arn = format!(
                "arn:{}:secretsmanager:{}:{}:secret:{}-{}",
                ctx.partition(),
                ctx.region,
                ctx.account,
                name,
                &token.replace('-', "")[..6]
            );
            let secret = json!({"ARN":arn,"Name":name,"CreatedDate":now(),"LastChangedDate":now(),"RotationEnabled":true,"RotationRules":{"AutomaticallyAfterDays":7},"NextRotationDate":now()+604800.0,"OwningService":"rds","KmsKeyId":key,"Description":format!("Managed RDS master user secret for {}",owner.strip_prefix(&prefix).expect("validated owner")),"Tags":[{"Key":if cluster {"aws:rds:primaryDBClusterArn"} else {"aws:rds:primaryDBInstanceArn"},"Value":owner},{"Key":"aws:secretsmanager:owningService","Value":"rds"}]});
            let version = encrypt(
                store,
                ctx,
                &secret,
                id,
                remote,
                discovery,
                username,
                &connection,
            )
            .await?;
            {
                let mut db = store.lock()?;
                let tx = db.transaction()?;
                if let Some((request, _, _, released)) = receipt(&tx, ctx, token)? {
                    if released {
                        return Err(not_found("RDS secret ownership was released"));
                    }
                    if serde_json::from_str::<Value>(&request)? != *input {
                        return Err(Error::new(
                            "IdempotentParameterMismatch",
                            "RDS ownership token was reused",
                        ));
                    }
                } else {
                    tx.execute("INSERT INTO secrets(arn,account,region,name,document) VALUES(?1,?2,?3,?4,?5)",params![arn,ctx.account,ctx.region,name,secret.to_string()])?;
                    tx.execute(
                        "INSERT INTO secret_versions(arn,id,document) VALUES(?1,?2,?3)",
                        params![arn, id, version.to_string()],
                    )?;
                    tx.execute("INSERT INTO secret_rds_owners(account,region,token,request,arn,remote_kms,released) VALUES(?1,?2,?3,?4,?5,?6,0)",params![ctx.account,ctx.region,token,input.to_string(),arn,remote])?;
                }
                tx.commit()?;
            }
            read(store, ctx, token, id, discovery).await
        }
        "PrepareRdsRotation" => {
            let (secret, remote, existing, username, connection) = {
                let db = store.lock()?;
                let (secret, remote) = owned(&db, ctx, token)?;
                let existing = load_version(&db, required(&secret, "ARN")?, id)?.is_some();
                let request: Value =
                    serde_json::from_str(&receipt(&db, ctx, token)?.expect("owned").0)?;
                (
                    secret,
                    remote,
                    existing,
                    required(&request, "Username")?.to_owned(),
                    connection(
                        if input.get("Connection").is_some() {
                            input
                        } else {
                            &request
                        },
                        required(&request, "Owner")?,
                    )?,
                )
            };
            if !existing {
                let version = encrypt(
                    store,
                    ctx,
                    &secret,
                    id,
                    remote,
                    discovery,
                    &username,
                    &connection,
                )
                .await?;
                let mut db = store.lock()?;
                let tx = db.transaction()?;
                let (current, _) = owned(&tx, ctx, token)?;
                let arn = required(&current, "ARN")?;
                if load_version(&tx, arn, id)?.is_none() {
                    let values = labeled_versions(&tx, arn)?;
                    if values
                        .values()
                        .any(|v| stages(v).iter().any(|s| s == "AWSPENDING"))
                    {
                        return Err(Error::new(
                            "InvalidRequestException",
                            "Another RDS rotation is pending",
                        ));
                    }
                    tx.execute(
                        "INSERT INTO secret_versions(arn,id,document) VALUES(?1,?2,?3)",
                        params![arn, id, version.to_string()],
                    )?;
                }
                tx.commit()?;
            }
            read(store, ctx, token, id, discovery).await
        }
        "ReadRdsSecret" => read(store, ctx, token, id, discovery).await,
        "FinishRdsRotation" => {
            let mut db = store.lock()?;
            let tx = db.transaction()?;
            let (mut secret, _) = owned(&tx, ctx, token)?;
            let arn = required(&secret, "ARN")?;
            let mut values = labeled_versions(&tx, arn)?;
            let labels = values.get(id).map(stages).unwrap_or_default();
            if !labels.iter().any(|s| s == "AWSCURRENT") {
                if !labels.iter().any(|s| s == "AWSPENDING") {
                    return Err(Error::new(
                        "InvalidRequestException",
                        "RDS rotation is no longer pending",
                    ));
                }
                move_stage(&mut values, "AWSCURRENT", Some(id));
                move_stage(&mut values, "AWSPENDING", None);
                save_versions(&tx, arn, &values)?;
                secret["LastRotatedDate"] = json!(now());
                secret["LastChangedDate"] = secret["LastRotatedDate"].clone();
                secret["NextRotationDate"] = json!(now() + 604800.0);
                save(&tx, &secret)?;
            }
            let result = metadata(&secret, token, id);
            tx.commit()?;
            Ok(result)
        }
        _ => Err(Error::unsupported(action)),
    }
}

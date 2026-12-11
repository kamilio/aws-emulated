//! RDS Data API backed by native PostgreSQL and MySQL connections and independently owned catalogs.
mod connection;
mod mysql;
mod parameters;
mod records;
use crate::{Context, Error, Store, discovery::Discovery};
use axum::{
    body::Bytes,
    http::{HeaderMap, Method, StatusCode, Uri},
    response::{IntoResponse, Response},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use connection::{Connection, database_error};
use futures_util::TryStreamExt;
use rusqlite::{OptionalExtension, params};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

fn invalid(message: impl Into<String>) -> Error {
    Error::new("BadRequestException", message)
}
fn required<'a>(input: &'a Value, name: &str) -> Result<&'a str, Error> {
    input[name]
        .as_str()
        .filter(|v| !v.trim().is_empty())
        .ok_or_else(|| invalid(format!("{name} is required")))
}
fn disabled() -> Error {
    Error::new(
        "ServiceDisabled",
        "The database or secret retains an unavailable service owner",
    )
}
fn missing() -> Error {
    let mut e = Error::new(
        "TransactionNotFoundException",
        "Transaction was not found or has expired",
    );
    e.status = StatusCode::NOT_FOUND;
    e
}
fn scoped(ctx: &Context, arn: &str, service: &str, resource: &str) -> Result<(), Error> {
    let prefix = format!(
        "arn:{}:{service}:{}:{}:{resource}:",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    if !arn.strip_prefix(&prefix).is_some_and(|id| !id.is_empty()) {
        return Err(invalid(format!(
            "The {service} ARN must belong to this account and region"
        )));
    }
    Ok(())
}
fn owner(
    store: &Store,
    ctx: &Context,
    service: &str,
    arn: &str,
    discover: bool,
) -> Result<bool, Error> {
    let db = store.lock()?;
    if let Some(local)=db.query_row("SELECT local FROM rdsdata_owners WHERE account=?1 AND region=?2 AND service=?3 AND arn=?4",params![ctx.account,ctx.region,service,arn],|r|r.get(0)).optional()?{return Ok(local);}
    if discover {
        return Ok(false);
    }
    let table = if service == "rds" {
        "rds_resources"
    } else {
        "secrets"
    };
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name=?1)",
        [table],
        |r| r.get(0),
    )?)
}
fn bind(store: &Store, ctx: &Context, service: &str, arn: &str, local: bool) -> Result<(), Error> {
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    tx.execute("INSERT OR IGNORE INTO rdsdata_owners(account,region,service,arn,local) VALUES(?1,?2,?3,?4,?5)",params![ctx.account,ctx.region,service,arn,local])?;
    let current: bool = tx.query_row(
        "SELECT local FROM rdsdata_owners WHERE account=?1 AND region=?2 AND service=?3 AND arn=?4",
        params![ctx.account, ctx.region, service, arn],
        |r| r.get(0),
    )?;
    if current != local {
        return Err(disabled());
    }
    tx.commit()?;
    Ok(())
}
async fn target(
    store: &Store,
    ctx: &Context,
    services: Option<&Discovery>,
    arn: &str,
    discover: bool,
    #[cfg(feature = "rds")] databases: Option<&crate::rds::Databases>,
) -> Result<Value, Error> {
    if scoped(ctx, arn, "rds", "db").is_err() {
        scoped(ctx, arn, "rds", "cluster")?;
    }
    let local = owner(store, ctx, "rds", arn, discover)?;
    let request = json!({"ResourceArn":arn});
    let result = if local {
        #[cfg(feature = "rds")]
        {
            databases
                .ok_or_else(disabled)?
                .data_api_target(store, ctx, &request)
        }
        #[cfg(not(feature = "rds"))]
        {
            Err(disabled())
        }
    } else {
        services
            .ok_or_else(disabled)?
            .json(ctx, "rds", "AwsEmulatedRds.DataApiTarget", &request)
            .await
    };
    let result = result.map_err(|e| {
        if matches!(
            e.code.as_str(),
            "DBInstanceNotFound" | "DBInstanceNotFoundFault" | "DBClusterNotFoundFault"
        ) {
            invalid("resourceArn does not resolve to a local RDS resource")
        } else {
            e
        }
    })?;
    if result["ResourceArn"] != arn || result["ResourceId"].as_str().is_none_or(str::is_empty) {
        return Err(disabled());
    }
    bind(store, ctx, "rds", arn, local)?;
    Ok(result)
}
async fn credentials(
    store: &Store,
    ctx: &Context,
    services: Option<&Discovery>,
    arn: &str,
    discover: bool,
) -> Result<Value, Error> {
    scoped(ctx, arn, "secretsmanager", "secret")?;
    let local = owner(store, ctx, "secretsmanager", arn, discover)?;
    let request = json!({"SecretId":arn});
    let result = if local {
        #[cfg(feature = "secretsmanager")]
        {
            crate::secretsmanager::handle_discovered(
                store,
                ctx,
                "GetSecretValue",
                &request,
                services,
            )
            .await
        }
        #[cfg(not(feature = "secretsmanager"))]
        {
            Err(disabled())
        }
    } else {
        services
            .ok_or_else(disabled)?
            .json(
                ctx,
                "secretsmanager",
                "secretsmanager.GetSecretValue",
                &request,
            )
            .await
    };
    let result = result.map_err(|_| {
        Error::new(
            "SecretsErrorException",
            "The database secret could not be read",
        )
    })?;
    let result = result["SecretString"]
        .as_str()
        .and_then(|s| serde_json::from_str::<Value>(s).ok())
        .map(|mut value| {
            if value.is_object() && value["username"].is_null() {
                value["username"] = value["user"].clone();
            }
            value
        })
        .filter(|v| {
            v["username"].as_str().is_some_and(|s| !s.is_empty())
                && v["password"].as_str().is_some_and(|s| !s.is_empty())
        })
        .ok_or_else(|| {
            Error::new(
                "InvalidSecretException",
                "The secret must contain JSON username and password strings",
            )
        })?;
    bind(store, ctx, "secretsmanager", arn, local)?;
    Ok(result)
}
struct Transaction {
    connection: Connection,
    resource: String,
    database: String,
    started: Instant,
    touched: Instant,
    active: bool,
}
impl Transaction {
    fn expired(&self) -> bool {
        !self.active
            || self.touched.elapsed() >= Duration::from_secs(180)
            || self.started.elapsed() >= Duration::from_secs(8 * 3600)
            || self.connection.is_closed()
    }
}
/// Owns open database transactions. Dropping the service closes uncommitted sessions.
#[derive(Default)]
pub struct DataApi {
    // An embedded router owns only the Data API even if its application enables other modules.
    discover_owners: bool,
    #[allow(clippy::type_complexity)]
    transactions: Mutex<HashMap<(String, String, String), Arc<tokio::sync::Mutex<Transaction>>>>,
}
impl DataApi {
    /// Expire idle/closed sessions without waiting for executing statements.
    pub fn cleanup(&self) {
        if let Ok(mut sessions) = self.transactions.lock() {
            sessions.retain(|_, session| {
                session
                    .try_lock()
                    .map_or(true, |session| !session.expired())
            });
        }
    }
    fn insert(&self, ctx: &Context, transaction: Transaction) -> Result<String, Error> {
        let id = uuid::Uuid::new_v4().to_string();
        self.transactions
            .lock()
            .map_err(|_| Error::internal("Transaction store is unavailable"))?
            .insert(
                (ctx.account.clone(), ctx.region.clone(), id.clone()),
                Arc::new(tokio::sync::Mutex::new(transaction)),
            );
        Ok(id)
    }
    fn lease(
        &self,
        ctx: &Context,
        input: &Value,
    ) -> Result<tokio::sync::OwnedMutexGuard<Transaction>, Error> {
        let sessions = self
            .transactions
            .lock()
            .map_err(|_| Error::internal("Transaction store is unavailable"))?;
        let session = sessions
            .get(&(
                ctx.account.clone(),
                ctx.region.clone(),
                required(input, "transactionId")?.to_owned(),
            ))
            .ok_or_else(missing)?
            .clone();
        drop(sessions);
        let session = session.try_lock_owned().map_err(|_| {
            Error::new(
                "DatabaseErrorException",
                "Transaction is still running a query",
            )
        })?;
        if session.expired()
            || session.resource != required(input, "resourceArn")?
            || input["database"]
                .as_str()
                .is_some_and(|d| !d.is_empty() && d != session.database)
        {
            return Err(missing());
        }
        Ok(session)
    }
    #[allow(clippy::too_many_arguments)]
    pub async fn dispatch(
        self: &Arc<Self>,
        store: &Store,
        ctx: &Context,
        action: &str,
        input: &Value,
        services: Option<&Discovery>,
        #[cfg(feature = "rds")] databases: Option<&crate::rds::Databases>,
    ) -> Result<Value, Error> {
        self.cleanup();
        validate(action, input)?;
        let arn = required(input, "resourceArn")?;
        let secret = required(input, "secretArn")?;
        // Resolve a session's identity before reading another account's secret.
        if input["transactionId"]
            .as_str()
            .is_some_and(|id| !id.is_empty())
        {
            let mut session = self.lease(ctx, input)?;
            target(store, ctx, services, arn, self.discover_owners,
                #[cfg(feature = "rds")] databases,
            ).await?;
            let login = credentials(store, ctx, services, secret, self.discover_owners).await?;
            if let Connection::Mysql(connection) = &mut session.connection {
                connection.refresh_credentials(&login);
            }
            if session.expired() {
                return Err(missing());
            }
            let key = (
                ctx.account.clone(),
                ctx.region.clone(),
                required(input, "transactionId")?.to_owned(),
            );
            let api = self.clone();
            let input = input.clone();
            let action = action.to_owned();
            return tokio::spawn(async move {
                let result=if matches!(action.as_str(),"CommitTransaction"|"RollbackTransaction"){
                    let sql=if action=="CommitTransaction"{"COMMIT"}else{"ROLLBACK"};
                    let result = tokio::time::timeout(Duration::from_secs(45), async {
                        // PostgreSQL treats COMMIT in an aborted transaction as ROLLBACK.
                        // Detect that state instead of reporting that its writes committed.
                        if action == "CommitTransaction" {
                            session.connection.command("SELECT 1").await?;
                        }
                        session.connection.command(sql).await
                    }).await.unwrap_or_else(|_| Err(Error::new("StatementTimeoutException", "Transaction completion exceeded 45 seconds")));
                    session.active=false;
                    if let Ok(mut sessions)=api.transactions.lock(){sessions.remove(&key);}
                    result.map(|_|json!({"transactionStatus":if action=="CommitTransaction"{"Transaction Committed"}else{"Rollback Complete"}}))
                }else{run(&mut session.connection,&action,&input).await};
                session.touched=Instant::now();result
            }).await.map_err(|_|Error::internal("Database operation task failed"))?;
        }
        if matches!(action, "CommitTransaction" | "RollbackTransaction") {
            return Err(invalid("transactionId is required"));
        }
        let selected = target(
            store,
            ctx,
            services,
            arn,
            self.discover_owners,
            #[cfg(feature = "rds")]
            databases,
        )
        .await?;
        let credentials = credentials(store, ctx, services, secret, self.discover_owners).await?;
        let database = input["database"]
            .as_str()
            .filter(|v| !v.is_empty())
            .unwrap_or_else(|| selected["Database"].as_str().unwrap_or_default())
            .to_owned();
        if database.is_empty() {
            return Err(invalid("database is required"));
        }
        let mut connection = Connection::open(selected.clone(), &credentials, &database).await?;
        // A resource replaced during connection/secret acquisition is never queried.
        let current = target(
            store,
            ctx,
            services,
            arn,
            self.discover_owners,
            #[cfg(feature = "rds")]
            databases,
        )
        .await?;
        if current["ResourceId"] != selected["ResourceId"] {
            return Err(Error::new(
                "DatabaseUnavailableException",
                "The database was replaced during connection",
            ));
        }
        if action == "BeginTransaction" {
            connection.command("BEGIN").await?;
            let id = self.insert(
                ctx,
                Transaction {
                    connection,
                    resource: arn.to_owned(),
                    database,
                    started: Instant::now(),
                    touched: Instant::now(),
                    active: true,
                },
            )?;
            return Ok(json!({"transactionId":id}));
        }
        let action = action.to_owned();
        let input = input.clone();
        tokio::spawn(async move { run(&mut connection, &action, &input).await })
            .await
            .map_err(|_| Error::internal("Database operation task failed"))?
    }
    #[allow(clippy::too_many_arguments)]
    pub async fn http(
        self: &Arc<Self>,
        store: &Store,
        ctx: &Context,
        method: &Method,
        uri: &Uri,
        headers: &HeaderMap,
        body: Bytes,
        services: Option<&Discovery>,
        #[cfg(feature = "rds")] databases: Option<&crate::rds::Databases>,
    ) -> Response {
        let result = async {
            if method != Method::POST {
                return Err(invalid("RDS Data API requires POST"));
            }
            if body.len() > 4 * 1024 * 1024 {
                return Err(invalid("Request exceeds the 4 MiB limit"));
            }
            let action = match uri.path() {
                "/Execute" => "ExecuteStatement",
                "/BatchExecute" => "BatchExecuteStatement",
                "/BeginTransaction" => "BeginTransaction",
                "/CommitTransaction" => "CommitTransaction",
                "/RollbackTransaction" => "RollbackTransaction",
                "/ExecuteSql" => return Err(invalid("ExecuteSql is not supported")),
                _ => return Err(invalid("Unknown RDS Data API operation")),
            };
            let input: Value =
                serde_json::from_slice(&body).map_err(|_| invalid("Malformed JSON request"))?;
            let mut ctx = ctx.clone();
            ctx.resolve_credentials_discovered(store, services, headers, uri)
                .await?;
            self.dispatch(
                store,
                &ctx,
                action,
                &input,
                services,
                #[cfg(feature = "rds")]
                databases,
            )
            .await
        }
        .await;
        let mut response = match result {
            Ok(v) => axum::Json(v).into_response(),
            Err(e) => e.json_response(),
        };
        response.headers_mut().insert(
            "x-amzn-requestid",
            uuid::Uuid::new_v4().to_string().parse().unwrap(),
        );
        response
    }
}
fn validate(action: &str, input: &Value) -> Result<(), Error> {
    if !input.is_object() {
        return Err(invalid("Expected a JSON object"));
    }
    if !matches!(
        action,
        "ExecuteStatement"
            | "BatchExecuteStatement"
            | "BeginTransaction"
            | "CommitTransaction"
            | "RollbackTransaction"
    ) {
        return Err(invalid("Unsupported Data API operation"));
    }
    if let Some(database) = input.get("database")
        && database.as_str().is_none_or(|s| s.chars().count() > 64)
    {
        return Err(invalid(
            "database must be a string of at most 64 characters",
        ));
    }
    if let Some(schema) = input.get("schema")
        && schema.as_str() != Some("")
    {
        return Err(invalid("schema is not supported"));
    }
    if matches!(action, "ExecuteStatement" | "BatchExecuteStatement")
        && required(input, "sql")?.chars().count() > 65536
    {
        return Err(invalid("SQL exceeds 65536 characters"));
    }
    if action == "ExecuteStatement" {
        if input.get("formatRecordsAs").is_some_and(|v| v != "NONE") {
            return Err(invalid("formattedRecords is not supported"));
        }
        if input
            .get("resultSetOptions")
            .is_some_and(|v| v.as_object().is_none_or(|v| !v.is_empty()))
        {
            return Err(invalid("resultSetOptions is not supported"));
        }
        if input["continueAfterTimeout"] == true {
            return Err(invalid("continueAfterTimeout is not supported"));
        }
        if let Some(metadata) = input.get("includeResultMetadata")
            && !metadata.is_boolean()
        {
            return Err(invalid("includeResultMetadata must be boolean"));
        }
    }
    Ok(())
}
async fn run(connection: &mut Connection, action: &str, input: &Value) -> Result<Value, Error> {
    let result = tokio::time::timeout(
        Duration::from_secs(45),
        statement(connection, action, input),
    )
    .await;
    match result {
        Ok(result) => {
            let result = result.and_then(|value| {
                if serde_json::to_vec(&value)?.len() > 1024 * 1024 {
                    Err(Error::new("UnsupportedResultException", "Database response exceeded size limit"))
                } else { Ok(value) }
            });
            if result
                .as_ref()
                .is_err_and(|e| e.code == "UnsupportedResultException")
            {
                connection.cancel().await;
            }
            result
        }
        Err(_) => {
            connection.cancel().await;
            Err(Error::new(
                "StatementTimeoutException",
                "Statement exceeded 45 seconds",
            ))
        }
    }
}
async fn statement(connection: &mut Connection, action: &str, input: &Value) -> Result<Value, Error> {
    let connection = match connection {
        Connection::Mysql(connection) => return connection.statement(action, input).await,
        Connection::Postgres(connection) => connection,
    };
    let client = &connection.client;
    let sql = required(input, "sql")?;
    client
        .batch_execute("SET statement_timeout='45s'; SET standard_conforming_strings=on;")
        .await
        .map_err(database_error)?;
    if action == "BatchExecuteStatement" {
        let empty = Vec::new();
        let sets = if input["parameterSets"].is_null() {
            &empty
        } else {
            input["parameterSets"]
                .as_array()
                .ok_or_else(|| invalid("parameterSets must be an array"))?
        };
        // Validate and prepare every set before any write, including mismatched values.
        let mut prepared = Vec::with_capacity(sets.len());
        for set in sets {
            let (sql, parameters, modifying) = parameters::bind(sql, set)?;
            let kinds = parameters
                .iter()
                .map(|p| p.kind.clone())
                .collect::<Vec<_>>();
            let statement = client
                .prepare_typed(&sql, &kinds)
                .await
                .map_err(database_error)?;
            if !statement.columns().is_empty() && !modifying {
                return Err(invalid("BatchExecuteStatement cannot return rows"));
            }
            prepared.push((statement, parameters));
        }
        let local = input["transactionId"].as_str().is_none_or(str::is_empty);
        if !prepared.is_empty() && local {
            client
                .batch_execute("BEGIN")
                .await
                .map_err(database_error)?;
        }
        let mut results = Vec::with_capacity(prepared.len());
        for (statement, parameters) in prepared {
            let values = parameters
                .iter()
                .map(|v| v as &(dyn tokio_postgres::types::ToSql + Sync))
                .collect::<Vec<_>>();
            let result = if statement.columns().is_empty() {
                client.execute(&statement, &values).await.map(|_| ())
            } else {
                // DML RETURNING is accepted by Floci; PostgreSQL generatedFields remain empty.
                async {
                    let stream = client.query_raw(&statement, values).await?;
                    tokio::pin!(stream);
                    while stream.try_next().await?.is_some() {}
                    Ok(())
                }
                .await
            };
            if let Err(error) = result {
                if local {
                    let _ = client.batch_execute("ROLLBACK").await;
                }
                return Err(database_error(error));
            }
            results.push(json!({"generatedFields":[]}));
        }
        if !results.is_empty() && local {
            client
                .batch_execute("COMMIT")
                .await
                .map_err(database_error)?;
        }
        return Ok(json!({"updateResults":results}));
    }
    let (sql, parameters, _) = parameters::bind(sql, &input["parameters"])?;
    let kinds = parameters
        .iter()
        .map(|p| p.kind.clone())
        .collect::<Vec<_>>();
    let prepared = client
        .prepare_typed(&sql, &kinds)
        .await
        .map_err(database_error)?;
    for column in prepared.columns() {
        records::validate(column.type_())?;
    }
    let mut metadata = if input["includeResultMetadata"] == true && !prepared.columns().is_empty() {
        Some(records::metadata(client, prepared.columns()).await?)
    } else {
        None
    };
    let stream = client
        .query_raw(&prepared, parameters.iter())
        .await
        .map_err(database_error)?;
    tokio::pin!(stream);
    let mut rows = Vec::new();
    let mut size = 2;
    while let Some(row) = stream.try_next().await.map_err(database_error)? {
        let row = records::row(&row)?;
        if let Some(metadata) = metadata.as_mut() {
            for (index, field) in row.as_array().unwrap().iter().enumerate() {
                if field.get("arrayValue").is_some()
                    && let tokio_postgres::types::Kind::Array(base) =
                        prepared.columns()[index].type_().kind()
                {
                    metadata[index]["arrayBaseColumnType"] = json!(records::sql_type(base));
                }
            }
        }
        size += serde_json::to_vec(&row)?.len() + usize::from(!rows.is_empty());
        if size > 1024 * 1024 {
            return Err(Error::new(
                "UnsupportedResultException",
                "Database response exceeded size limit",
            ));
        }
        rows.push(row);
    }
    if prepared.columns().is_empty() {
        return Ok(
            json!({"numberOfRecordsUpdated":stream.rows_affected().unwrap_or(0),"generatedFields":[]}),
        );
    }
    let mut response = json!({"records":rows,"numberOfRecordsUpdated":0});
    if let Some(metadata) = metadata {
        response["columnMetadata"] = metadata;
    }
    Ok(response)
}
pub fn is_request(uri: &Uri, headers: &HeaderMap) -> bool {
    let service = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.split("Credential=").nth(1))
        .and_then(|v| v.split('/').nth(3));
    service == Some("rds-data")
        || service.is_none()
            && matches!(
                uri.path(),
                "/Execute"
                    | "/ExecuteSql"
                    | "/BatchExecute"
                    | "/BeginTransaction"
                    | "/CommitTransaction"
                    | "/RollbackTransaction"
            )
}
/// Embed a Data API endpoint using independently discovered RDS and Secrets Manager owners.
pub fn router(
    data: impl AsRef<std::path::Path>,
    services: Option<Discovery>,
) -> Result<axum::Router, Box<dyn std::error::Error>> {
    use axum::extract::State;
    let store = Arc::new(Store::open(data.as_ref())?);
    let api = Arc::new(DataApi {
        discover_owners: true,
        ..DataApi::default()
    });
    Ok(axum::Router::new()
        .fallback(
            |State((store, api, services)): State<(
                Arc<Store>,
                Arc<DataApi>,
                Option<Discovery>,
            )>,
             method: Method,
             uri: Uri,
             headers: HeaderMap,
             body: Bytes| async move {
                let ctx = Context::from_request(&headers, &uri, "");
                api.http(
                    &store,
                    &ctx,
                    &method,
                    &uri,
                    &headers,
                    body,
                    services.as_ref(),
                    #[cfg(feature = "rds")]
                    None,
                )
                .await
            },
        )
        .layer(axum::extract::DefaultBodyLimit::max(4 * 1024 * 1024))
        .with_state((store, api, services)))
}

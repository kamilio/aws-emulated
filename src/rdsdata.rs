//! RDS Data API backed by native PostgreSQL and MySQL connections and independently owned catalogs.
mod authorization;
mod connection;
mod legacy;
mod mysql;
mod output;
mod parameters;
mod records;
use crate::{Context, Error, Store, discovery::Discovery};
use axum::{
    body::Bytes,
    http::{HeaderMap, Method, StatusCode, Uri},
    response::{IntoResponse, Response},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use connection::{Connection, database_error, unavailable};
use futures_util::TryStreamExt;
use rusqlite::{OptionalExtension, params};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use tokio::time::Instant;

const TRANSACTION_LIFETIME: Duration = Duration::from_secs(24 * 60 * 60);

fn transaction_expired(started: Instant, touched: Instant, now: Instant) -> bool {
    now.duration_since(touched) >= Duration::from_secs(180)
        || now.duration_since(started) >= TRANSACTION_LIFETIME
}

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
    Error {
        status: StatusCode::SERVICE_UNAVAILABLE,
        ..Error::new("ServiceUnavailableError", "The database or secret retains an unavailable service owner")
    }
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
    tags_only: bool,
    #[cfg(feature = "rds")] databases: Option<&crate::rds::Databases>,
) -> Result<Value, Error> {
    if scoped(ctx, arn, "rds", "db").is_err() {
        scoped(ctx, arn, "rds", "cluster")?;
    }
    let local = owner(store, ctx, "rds", arn, discover)?;
    let request = json!({"ResourceArn":arn,"TagsOnly":tags_only});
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
            Error::new("HttpEndpointNotEnabledException", format!("HttpEndpoint is not enabled for resource {arn}."))
        } else if e.code == "DatabaseUnavailableException" {
            unavailable(e.message)
        } else if matches!(e.code.as_str(), "ServiceDisabled" | "InternalError") {
            disabled()
        } else { e }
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
            .json_with_headers(
                ctx,
                "secretsmanager",
                if ctx.identity.is_some() { "AwsEmulatedSecretsManager.GetSecretValue" } else { "secretsmanager.GetSecretValue" },
                &request,
                Some(&crate::request_metadata::caller_headers()),
            )
            .await
    };
    let result = result.map_err(|error| {
        if matches!(error.code.as_str(), "AccessDenied" | "AccessDeniedException") {
            authorization::denied(ctx,"secretsmanager:GetSecretValue",arn)
        } else { Error::new("SecretsErrorException", "The database secret could not be read") }
    })?;
    bind(store, ctx, "secretsmanager", arn, local)?;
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
            || transaction_expired(self.started, self.touched, Instant::now())
            || self.connection.unusable()
    }
}
/// Owns open database transactions. Dropping the service closes uncommitted sessions.
#[derive(Default)]
pub struct DataApi {
    // An embedded router owns only the Data API even if its application enables other modules.
    discover_owners: bool,
    // Closing the owner wakes admitted work, including detached continuation tasks.
    shutdown: tokio::sync::watch::Sender<()>,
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
        let legacy;
        let input = if action == "ExecuteSql" {
            legacy = legacy::request(input)?;
            &legacy
        } else {
            input
        };
        validate(action, input)?;
        let arn = required(input, "resourceArn")?;
        let secret = required(input, "secretArn")?;
        if let Some(snapshot) = crate::iam_identity::resolve(store,ctx,services,"rdsdata_iam_sources").await? {
            // Read tags without requiring an available SQL endpoint. Denials take precedence
            // over resource errors, and no secret value or SQL connection is acquired here.
            let metadata = target(store,ctx,services,arn,self.discover_owners,true,
                #[cfg(feature = "rds")] databases,
            ).await;
            authorization::check(&snapshot,ctx,&format!("rds-data:{action}"),arn,
                metadata.as_ref().map(|v|&v["Tags"]).unwrap_or(&Value::Null),&Value::Null)?;
            metadata?;
        }
        // Resolve a session's identity before reading another account's secret.
        if input["transactionId"]
            .as_str()
            .is_some_and(|id| !id.is_empty())
        {
            let mut session = self.lease(ctx, input)?;
            target(store, ctx, services, arn, self.discover_owners, false,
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
            let api = Arc::downgrade(self);
            let mut shutdown = self.shutdown.subscribe();
            let (reply, response) = tokio::sync::oneshot::channel();
            let input = input.clone();
            let action = action.to_owned();
            tokio::spawn(async move {
                let mut reply = Some(reply);
                let result = if matches!(action.as_str(),"CommitTransaction"|"RollbackTransaction"){
                    let sql=if action=="CommitTransaction"{"COMMIT"}else{"ROLLBACK"};
                    let expires = session.started + TRANSACTION_LIFETIME;
                    let deadline = (Instant::now() + Duration::from_secs(45)).min(expires);
                    let result = tokio::select! {
                        result = tokio::time::timeout_at(deadline, async {
                            // PostgreSQL treats COMMIT in an aborted transaction as ROLLBACK.
                            // Detect that state instead of reporting that its writes committed.
                            if action == "CommitTransaction" {
                                session.connection.command("SELECT 1").await?;
                            }
                            session.connection.command(sql).await
                        }) => result.unwrap_or_else(|_| Err(if Instant::now() >= expires { missing() } else { timeout(session.connection.id()) })),
                        _ = shutdown.changed() => Err(Error { status: StatusCode::SERVICE_UNAVAILABLE, ..Error::new("ServiceUnavailableError", "Data API stopped") }),
                    };
                    let result = result.map_err(|mut error| {
                        if error.code == "StatementTimeoutException" {
                            error.details.insert("dbConnectionId".into(), json!(session.connection.id()));
                        }
                        error
                    });
                    if result.is_err() { session.connection.cancel().await; }
                    session.active=false;
                    if let Some(api) = api.upgrade() && let Ok(mut sessions)=api.transactions.lock(){sessions.remove(&key);}
                    result.map(|_|json!({"transactionStatus":if action=="CommitTransaction"{"Transaction Committed"}else{"Rollback Complete"}}))
                } else {
                    let expires = session.started + TRANSACTION_LIFETIME;
                    run(&mut session.connection, &action, &input, &mut reply, shutdown, Some(expires)).await
                };
                session.touched=Instant::now();
                // Successful responses must release the lease before the caller can reuse it.
                drop(session);
                if let Some(reply) = reply { let _ = reply.send(result); }
            });
            return response.await.map_err(|_|Error::internal("Database operation task failed"))?;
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
            false,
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
            false,
            #[cfg(feature = "rds")]
            databases,
        )
        .await?;
        if current["ResourceId"] != selected["ResourceId"] {
            return Err(unavailable("The database was replaced during connection"));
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
        let shutdown = self.shutdown.subscribe();
        let (reply, response) = tokio::sync::oneshot::channel();
        tokio::spawn(async move {
            let mut reply = Some(reply);
            let result = run(&mut connection, &action, &input, &mut reply, shutdown, None).await;
            if let Some(reply) = reply { let _ = reply.send(result); }
        });
        response.await.map_err(|_| Error::internal("Database operation task failed"))?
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
                "/ExecuteSql" => "ExecuteSql",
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
            Err(mut error) => {
                if error.code == "InternalError" { error.code = "InternalServerErrorException".into(); }
                error.json_response()
            },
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
            | "ExecuteSql"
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
    if matches!(
        action,
        "ExecuteStatement" | "BatchExecuteStatement" | "BeginTransaction"
    ) && input.get("schema").is_some()
    {
        return Err(Error::new(
            "ValidationException",
            "The schema parameter isn't supported.",
        ));
    }
    if matches!(
        action,
        "ExecuteStatement" | "BatchExecuteStatement" | "ExecuteSql"
    ) {
        let sql = input["sql"]
            .as_str()
            .ok_or_else(|| invalid("sql is required"))?;
        if sql.trim().is_empty() {
            return Err(Error::new("ValidationException", "SQL is empty"));
        }
        if sql.chars().count() > 65536 {
            return Err(invalid("SQL exceeds 65536 characters"));
        }
    }
    if action == "ExecuteStatement" {
        output::Options::read(input)?;
        if let Some(continuation) = input.get("continueAfterTimeout") && !continuation.is_boolean() {
            return Err(invalid("continueAfterTimeout must be boolean"));
        }
        if let Some(metadata) = input.get("includeResultMetadata")
            && !metadata.is_boolean()
        {
            return Err(invalid("includeResultMetadata must be boolean"));
        }
    }
    Ok(())
}
fn continued(action: &str, input: &Value) -> bool {
    action == "ExecuteStatement" && input["continueAfterTimeout"] == true
}
fn timeout(connection_id: u64) -> Error {
    let mut error = Error::new("StatementTimeoutException", "Statement exceeded 45 seconds");
    error.details.insert("dbConnectionId".into(), json!(connection_id));
    error
}
async fn run(
    connection: &mut Connection,
    action: &str,
    input: &Value,
    reply: &mut Option<tokio::sync::oneshot::Sender<Result<Value, Error>>>,
    mut shutdown: tokio::sync::watch::Receiver<()>,
    expires: Option<Instant>,
) -> Result<Value, Error> {
    let connection_id = connection.id();
    let result = {
        let operation = async {
            let statement = statement(connection, action, input);
            tokio::pin!(statement);
            tokio::select! {
                result = &mut statement => result,
                _ = tokio::time::sleep(Duration::from_secs(45)) => {
                    if continued(action, input) {
                        // Only the response ends here. Keep polling the same SQL future
                        // and retain the session lock until execution actually finishes.
                        let _ = reply.take().unwrap().send(Err(timeout(connection_id)));
                        statement.await
                    } else { Err(timeout(connection_id)) }
                }
            }
        };
        tokio::select! {
            result = operation => result,
            _ = shutdown.changed() => Err(Error { status: StatusCode::SERVICE_UNAVAILABLE, ..Error::new("ServiceUnavailableError", "Data API stopped") }),
            _ = async {
                if let Some(expires) = expires {
                    tokio::time::sleep_until(expires).await;
                } else { std::future::pending::<()>().await; }
            } => Err(missing()),
        }
    };
    let result = result.and_then(|value| {
        if value.get("formattedRecords").is_none() && serde_json::to_vec(&value)?.len() > 1024 * 1024 {
            Err(Error::new("UnsupportedResultException", "Database response exceeded size limit"))
        } else { Ok(value) }
    });
    match result {
        Err(mut error) => {
            if matches!(error.code.as_str(), "StatementTimeoutException" | "UnsupportedResultException" | "JsonResultError" | "ServiceUnavailableError" | "TransactionNotFoundException") {
                connection.cancel().await;
            }
            if error.code == "JsonResultError" { error.code = "BadRequestException".into(); }
            if error.code == "StatementTimeoutException" {
                error.details.insert("dbConnectionId".into(), json!(connection_id));
            }
            Err(error)
        }
        result => result,
    }
}
async fn statement(connection: &mut Connection, action: &str, input: &Value) -> Result<Value, Error> {
    let connection = match connection {
        Connection::Mysql(connection) => return connection.statement(action, input).await,
        Connection::Postgres(connection) => connection,
    };
    let client = &connection.client;
    let sql = required(input, "sql")?;
    let bound = if action == "ExecuteStatement" {
        Some(parameters::bind(sql, &input["parameters"])?)
    } else {
        None
    };
    if let Some((sql, _, _, true)) = &bound {
        // SET fails in an aborted transaction; native savepoint rollback recovers it.
        client.batch_execute(sql).await.map_err(database_error)?;
        return Ok(json!({"numberOfRecordsUpdated":0,"generatedFields":[]}));
    }
    client
        .batch_execute(if continued(action, input) {
            "SET statement_timeout=0; SET standard_conforming_strings=on;"
        } else { "SET statement_timeout='45s'; SET standard_conforming_strings=on;" })
        .await
        .map_err(database_error)?;
    if action == "ExecuteSql" {
        return legacy::postgres(client, input).await;
    }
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
            let (sql, parameters, modifying, _) = parameters::bind(sql, set)?;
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
    let (sql, parameters, _, _) = bound.ok_or_else(|| invalid("Unsupported statement action"))?;
    postgres_statement(client, &sql, &parameters, input).await
}
async fn postgres_statement(
    client: &tokio_postgres::Client,
    sql: &str,
    parameters: &[parameters::Parameter],
    input: &Value,
) -> Result<Value, Error> {
    let options = output::Options::read(input)?;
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
    let mut metadata = if !options.json && input["includeResultMetadata"] == true && !prepared.columns().is_empty() {
        Some(records::metadata(client, prepared.columns()).await?)
    } else {
        None
    };
    let mut rows = output::Records::new(options, prepared.columns().iter().map(|c| c.name().to_owned()))?;
    let stream = client
        .query_raw(&prepared, parameters.iter())
        .await
        .map_err(database_error)?;
    tokio::pin!(stream);
    while let Some(row) = stream.try_next().await.map_err(database_error)? {
        let row = records::row(&row, options)?;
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
        rows.push(row)?;
    }
    if prepared.columns().is_empty() {
        return Ok(
            json!({"numberOfRecordsUpdated":stream.rows_affected().unwrap_or(0),"generatedFields":[]}),
        );
    }
    let mut response = rows.finish();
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
        .layer(axum::middleware::from_fn(crate::request_metadata::capture))
        .with_state((store, api, services)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn transaction_lifetime_is_twenty_four_hours_even_with_recent_activity() {
        let started = Instant::now();
        let hour = started + Duration::from_secs(3600);
        assert!(!transaction_expired(started, hour, hour));
        let deadline = started + Duration::from_secs(24 * 60 * 60);
        let before = deadline - Duration::from_nanos(1);
        assert!(!transaction_expired(started, before, before));
        assert!(transaction_expired(started, deadline, deadline));
        let after = deadline + Duration::from_nanos(1);
        assert!(transaction_expired(started, after, after));
    }

    #[test]
    fn transaction_idle_timeout_remains_three_minutes_and_activity_refreshes_it() {
        let started = Instant::now();
        let deadline = started + Duration::from_secs(180);
        assert!(!transaction_expired(started, started, deadline - Duration::from_nanos(1)));
        assert!(transaction_expired(started, started, deadline));
        assert!(transaction_expired(started, started, deadline + Duration::from_nanos(1)));
        let touched = started + Duration::from_secs(179);
        assert!(!transaction_expired(started, touched, deadline));
        assert!(transaction_expired(started, touched, touched + Duration::from_secs(180)));
    }
}

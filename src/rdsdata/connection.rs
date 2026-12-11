use super::*;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};
use tokio_postgres::{Client, Config, NoTls, config::SslMode};
use tokio_rustls::{
    TlsConnector,
    rustls::{
        ClientConfig, RootCertStore,
        pki_types::{CertificateDer, ServerName, pem::PemObject},
    },
};

pub(super) struct Postgres {
    pub client: Client,
    target: Value,
    id: u64,
    driver: tokio::task::JoinHandle<()>,
}
impl Drop for Postgres {
    fn drop(&mut self) {
        self.driver.abort();
    }
}
pub(super) fn unavailable(message: impl ToString) -> Error {
    let mut e = Error::new("DatabaseUnavailableException", message.to_string());
    e.status = StatusCode::GATEWAY_TIMEOUT;
    e
}
async fn transport(target: &Value) -> Result<tokio_rustls::client::TlsStream<TcpStream>, Error> {
    let address = required(target, "Address")?
        .parse::<std::net::IpAddr>()
        .map_err(|_| unavailable("Invalid native database address"))?;
    let port = target["Port"]
        .as_u64()
        .and_then(|v| u16::try_from(v).ok())
        .filter(|v| *v > 0)
        .ok_or_else(|| unavailable("Invalid native database port"))?;
    let mut stream = TcpStream::connect((address, port))
        .await
        .map_err(unavailable)?;
    stream
        .write_all(&[0, 0, 0, 8, 4, 210, 22, 47])
        .await
        .map_err(unavailable)?;
    if stream.read_u8().await.map_err(unavailable)? != b'S' {
        return Err(unavailable("Native database refused TLS"));
    }
    let certificate =
        CertificateDer::from_pem_slice(required(target, "CertificateAuthority")?.as_bytes())
            .map_err(unavailable)?;
    let mut roots = RootCertStore::empty();
    roots.add(certificate).map_err(unavailable)?;
    let config = ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let name =
        ServerName::try_from(required(target, "ServerName")?.to_owned()).map_err(unavailable)?;
    TlsConnector::from(Arc::new(config))
        .connect(name, stream)
        .await
        .map_err(unavailable)
}
impl Postgres {
    pub async fn open(target: Value, credentials: &Value, database: &str) -> Result<Self, Error> {
        tokio::time::timeout(Duration::from_secs(5),async {
            let stream=transport(&target).await?;
            let mut config=Config::new();
            config.user(required(credentials,"username")?).password(required(credentials,"password")?).dbname(database).application_name("aws-emulated-rds-data").ssl_mode(SslMode::Disable);
            let (client,driver)=config.connect_raw(stream,NoTls).await.map_err(database_error)?;
            let driver=tokio::spawn(async move{let _=driver.await;});
            let mut connection=Self {client,target,driver,id:0};
            connection.id=connection.client.query_one("SELECT pg_backend_pid()", &[]).await.map_err(database_error)?.get::<_,i32>(0) as u64;
            connection.client.batch_execute("SET statement_timeout='45s'; SET idle_in_transaction_session_timeout='180s'; SET standard_conforming_strings=on; SET timezone='UTC';").await.map_err(database_error)?;
            Ok(connection)
        }).await.map_err(|_|unavailable("Timed out connecting to the native database"))?
    }
    pub async fn cancel(&self) {
        let _ = tokio::time::timeout(Duration::from_secs(5), async {
            let stream = transport(&self.target).await?;
            self.client
                .cancel_token()
                .cancel_query_raw(stream, NoTls)
                .await
                .map_err(database_error)
        })
        .await;
    }
}
pub(super) fn database_error(error: tokio_postgres::Error) -> Error {
    if let Some(db) = error.as_db_error() {
        let message = format!("{}; SQLSTATE: {}", db.message(), db.code().code());
        if db.code().code().starts_with("08") || matches!(db.code().code(), "53300" | "57P01" | "57P02" | "57P03" | "57P04") {
            return unavailable(message);
        }
        return Error::new(if db.code().code() == "57014" { "StatementTimeoutException" } else { "DatabaseErrorException" }, message);
    }
    unavailable("The native database connection failed")
}

pub(super) enum Connection {
    Postgres(Postgres),
    Mysql(super::mysql::Connection),
}
impl Connection {
    pub async fn open(target: Value, credentials: &Value, database: &str) -> Result<Self, Error> {
        if target["Engine"] == "aurora-mysql" {
            super::mysql::Connection::open(target, credentials, database)
                .await
                .map(Self::Mysql)
        } else {
            Postgres::open(target, credentials, database)
                .await
                .map(Self::Postgres)
        }
    }
    pub fn id(&self) -> u64 {
        match self {
            Self::Postgres(connection) => connection.id,
            Self::Mysql(connection) => connection.client.as_ref().map_or(0, |client| client.id() as u64),
        }
    }
    pub fn unusable(&self) -> bool {
        match self {
            Self::Postgres(connection) => connection.client.is_closed(),
            Self::Mysql(connection) => connection.aborted || connection
                .client
                .as_ref()
                .is_none_or(mysql_async::Conn::is_disconnected),
        }
    }
    pub async fn command(&mut self, sql: &str) -> Result<(), Error> {
        match self {
            Self::Postgres(connection) => connection
                .client
                .batch_execute(sql)
                .await
                .map_err(database_error),
            Self::Mysql(connection) => connection.command(sql).await,
        }
    }
    pub async fn cancel(&mut self) {
        match self {
            Self::Postgres(connection) => connection.cancel().await,
            Self::Mysql(connection) => connection.cancel().await,
        }
    }
}

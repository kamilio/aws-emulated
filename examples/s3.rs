//! Run with: cargo run --no-default-features --features s3 --example s3
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let bind = std::env::var("AWS_MOCK_BIND").unwrap_or_else(|_| "127.0.0.1:4566".into());
    let data = std::env::var("AWS_MOCK_DATA").unwrap_or_else(|_| "data/s3.sqlite".into());
    let listener = tokio::net::TcpListener::bind(bind).await?;
    let address = listener.local_addr()?;
    let router = aws_mock::s3::router(data, &format!("http://{address}"))?;
    println!("S3 example listening address={address}");
    axum::serve(listener, router)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;
    Ok(())
}

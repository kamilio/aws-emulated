#![cfg(feature = "kms")]

use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

async fn request(address: std::net::SocketAddr, action: &str, input: Value) -> Value {
    let target = if action.contains('.') {
        action.to_owned()
    } else {
        format!("TrentService.{action}")
    };
    let body = input.to_string();
    let mut socket = tokio::net::TcpStream::connect(address).await.unwrap();
    socket.write_all(format!("POST / HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\nX-Amz-Target: {target}\r\nContent-Type: application/x-amz-json-1.1\r\nContent-Length: {}\r\n\r\n{body}", body.len()).as_bytes()).await.unwrap();
    let mut response = String::new();
    socket.read_to_string(&mut response).await.unwrap();
    let (headers, body) = response.split_once("\r\n\r\n").unwrap();
    assert!(headers.starts_with("HTTP/1.1 200"), "{response}");
    serde_json::from_str(body).unwrap()
}

#[tokio::test(flavor = "current_thread")]
async fn rsa_creation_keeps_embedded_requests_responsive_and_commits_complete_keys() {
    let directory = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("kms-router-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&directory).unwrap();
    let database = directory.join("state.sqlite");
    let router = aws_mock::kms::router(&database).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let existing = request(address, "CreateKey", json!({})).await["KeyMetadata"]["KeyId"].clone();
    let before = request(address, "ListKeys", json!({})).await;
    let generation = tokio::spawn(request(
        address,
        "CreateKey",
        json!({"KeySpec":"RSA_4096","KeyUsage":"ENCRYPT_DECRYPT"}),
    ));
    let start = std::time::Instant::now();
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    let during = request(address, "ListKeys", json!({})).await;
    let latency = start.elapsed();
    let completed = generation.await.unwrap();
    let final_keys = request(address, "ListKeys", json!({})).await;
    let public = request(
        address,
        "GetPublicKey",
        json!({"KeyId":completed["KeyMetadata"]["KeyId"]}),
    )
    .await;
    server.abort();
    assert!(server.await.unwrap_err().is_cancelled());
    let store = aws_mock::Store::open(&database).unwrap();
    let ctx = aws_mock::Context::from_request(&Default::default(), &"/".parse().unwrap(), "");
    let restored = aws_mock::kms::handle(
        &store,
        &ctx,
        "DescribeKey",
        &json!({"KeyId":completed["KeyMetadata"]["KeyId"]}),
    )
    .unwrap();
    drop(store);
    std::fs::remove_dir_all(directory).unwrap();
    assert!(
        latency < std::time::Duration::from_secs(2),
        "unrelated request blocked for {latency:?}"
    );
    assert_eq!(
        during["Keys"], before["Keys"],
        "unfinished key appeared in ListKeys"
    );
    assert!(
        during["Keys"]
            .as_array()
            .unwrap()
            .iter()
            .any(|key| key["KeyId"] == existing)
    );
    assert_eq!(
        final_keys["Keys"].as_array().unwrap().len(),
        before["Keys"].as_array().unwrap().len() + 1
    );
    assert_eq!(restored["KeyMetadata"], completed["KeyMetadata"]);
    assert_eq!(public["KeySpec"], "RSA_4096");
}

#[test]
fn legacy_ed25519_private_key_encoding_still_signs_after_restart() {
    use base64::Engine;
    use ed25519_dalek::pkcs8::{EncodePrivateKey, EncodePublicKey};
    let directory = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("kms-legacy-ed25519-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&directory).unwrap();
    let database = directory.join("state.sqlite");
    let store = aws_mock::Store::open(&database).unwrap();
    let ctx = aws_mock::Context::from_request(&Default::default(), &"/".parse().unwrap(), "");
    let response = aws_mock::kms::handle(
        &store,
        &ctx,
        "CreateKey",
        &json!({"KeySpec":"ECC_NIST_EDWARDS25519","KeyUsage":"SIGN_VERIFY"}),
    )
    .unwrap();
    let id = response["KeyMetadata"]["KeyId"].as_str().unwrap();
    // Previous builds persisted Dalek's PKCS#8 v2 encoding with its public-key field.
    let legacy = ed25519_dalek::SigningKey::from_bytes(&[7; 32]);
    let material = legacy.to_pkcs8_der().unwrap();
    let db = rusqlite::Connection::open(&database).unwrap();
    db.execute(
        "UPDATE kms_keys SET material=?1 WHERE id=?2",
        rusqlite::params![material.as_bytes(), id],
    )
    .unwrap();
    drop(db);
    drop(store);
    let store = aws_mock::Store::open(&database).unwrap();
    let public = aws_mock::kms::handle(&store, &ctx, "GetPublicKey", &json!({"KeyId":id})).unwrap();
    let encoding = base64::engine::general_purpose::STANDARD;
    assert_eq!(
        encoding
            .decode(public["PublicKey"].as_str().unwrap())
            .unwrap(),
        legacy
            .verifying_key()
            .to_public_key_der()
            .unwrap()
            .as_bytes()
    );
    let signed = aws_mock::kms::handle(&store, &ctx, "Sign", &json!({"KeyId":id,"Message":encoding.encode(b"legacy key"),"SigningAlgorithm":"ED25519_SHA_512"})).unwrap();
    let signature = ed25519_dalek::Signature::from_slice(
        &encoding
            .decode(signed["Signature"].as_str().unwrap())
            .unwrap(),
    )
    .unwrap();
    legacy
        .verifying_key()
        .verify_strict(b"legacy key", &signature)
        .unwrap();
    drop(store);
    std::fs::remove_dir_all(directory).unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn embedded_grants_upgrade_existing_keys_and_rollback_failed_token_storage() {
    let directory = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("kms-grants-router-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&directory).unwrap();
    let database = directory.join("state.sqlite");
    let store = aws_mock::Store::open(&database).unwrap();
    let ctx = aws_mock::Context::from_request(&Default::default(), &"/".parse().unwrap(), "");
    let existing =
        aws_mock::kms::handle(&store, &ctx, "CreateKey", &json!({})).unwrap()["KeyMetadata"]
            .clone();
    drop(store);
    let db = rusqlite::Connection::open(&database).unwrap();
    // Older KMS databases have keys and aliases but no grant tables.
    db.execute_batch("DROP TABLE kms_grant_tokens; DROP TABLE kms_grants;")
        .unwrap();
    let router = aws_mock::kms::router(&database).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    assert_eq!(
        request(address, "DescribeKey", json!({"KeyId":existing["KeyId"]})).await["KeyMetadata"],
        existing
    );
    let input = json!({"KeyId":existing["Arn"],"Name":"embedded","GranteePrincipal":"arn:aws:iam::000000000000:role/application","Operations":["Decrypt"]});
    let first = request(address, "CreateGrant", input.clone()).await;
    server.abort();
    assert!(server.await.unwrap_err().is_cancelled());
    let store = aws_mock::Store::open(&database).unwrap();
    db.execute_batch("CREATE TRIGGER reject_grant_token BEFORE INSERT ON kms_grant_tokens BEGIN SELECT RAISE(ABORT,'token storage failed'); END;").unwrap();
    let mut distinct = input.clone();
    distinct["Name"] = json!("failed");
    assert!(aws_mock::kms::handle(&store, &ctx, "CreateGrant", &distinct).is_err());
    assert!(aws_mock::kms::handle(&store, &ctx, "CreateGrant", &input).is_err());
    assert_eq!(
        db.query_row("SELECT COUNT(*) FROM kms_grants", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        1
    );
    assert_eq!(
        db.query_row("SELECT COUNT(*) FROM kms_grant_tokens", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        1
    );
    aws_mock::kms::handle(
        &store,
        &ctx,
        "RetireGrant",
        &json!({"GrantToken":first["GrantToken"]}),
    )
    .unwrap();
    assert_eq!(
        db.query_row("SELECT COUNT(*) FROM kms_grant_tokens", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        0
    );
    drop(store);
    drop(db);
    std::fs::remove_dir_all(directory).unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn imported_keys_preserve_tokens_across_router_restart_and_keep_keygen_responsive() {
    use base64::{Engine, engine::general_purpose::STANDARD};
    use rsa::{Oaep, RsaPublicKey, pkcs8::DecodePublicKey};
    let directory = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("kms-import-router-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&directory).unwrap();
    let database = directory.join("state.sqlite");
    let router = aws_mock::kms::router(&database).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let key =
        request(address, "CreateKey", json!({"Origin":"EXTERNAL"})).await["KeyMetadata"]["KeyId"]
            .clone();
    let generation = tokio::spawn(request(
        address,
        "GetParametersForImport",
        json!({"KeyId":key,"WrappingKeySpec":"RSA_4096","WrappingAlgorithm":"RSAES_OAEP_SHA_256"}),
    ));
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    let start = std::time::Instant::now();
    let metadata = request(address, "DescribeKey", json!({"KeyId":key})).await;
    assert!(start.elapsed() < std::time::Duration::from_secs(2));
    assert_eq!(metadata["KeyMetadata"]["KeyState"], "PendingImport");
    let parameters = generation.await.unwrap();
    server.abort();
    assert!(server.await.unwrap_err().is_cancelled());
    let router = aws_mock::kms::router(&database).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let public = RsaPublicKey::from_public_key_der(
        &STANDARD
            .decode(parameters["PublicKey"].as_str().unwrap())
            .unwrap(),
    )
    .unwrap();
    let encrypted = public
        .encrypt(
            &mut rand::rngs::OsRng,
            Oaep::new::<sha2::Sha256>(),
            &[42; 32],
        )
        .unwrap();
    let imported = request(address, "ImportKeyMaterial", json!({"KeyId":key,"ImportToken":parameters["ImportToken"],"EncryptedKeyMaterial":STANDARD.encode(encrypted),"ExpirationModel":"KEY_MATERIAL_DOES_NOT_EXPIRE"})).await;
    assert_eq!(imported["KeyMaterialId"].as_str().unwrap().len(), 64);
    let ciphertext = request(
        address,
        "Encrypt",
        json!({"KeyId":key,"Plaintext":STANDARD.encode(b"router import")}),
    )
    .await;
    let restored = request(
        address,
        "Decrypt",
        json!({"CiphertextBlob":ciphertext["CiphertextBlob"]}),
    )
    .await;
    assert_eq!(
        STANDARD
            .decode(restored["Plaintext"].as_str().unwrap())
            .unwrap(),
        b"router import"
    );
    server.abort();
    assert!(server.await.unwrap_err().is_cancelled());
    std::fs::remove_dir_all(directory).unwrap();
}

#[cfg(feature = "secretsmanager")]
#[tokio::test(flavor = "current_thread")]
async fn embedded_secret_decryption_preserves_existing_large_ciphertext() {
    use base64::{Engine, engine::general_purpose::STANDARD};
    let directory = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("kms-secret-router-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&directory).unwrap();
    let database = directory.join("state.sqlite");
    let store = aws_mock::Store::open(&database).unwrap();
    let ctx = aws_mock::Context::from_request(&Default::default(), &"/".parse().unwrap(), "");
    let key = aws_mock::kms::handle(&store, &ctx, "CreateKey", &json!({})).unwrap()["KeyMetadata"]
        ["Arn"]
        .clone();
    let payload = "x".repeat(65536);
    let secret = aws_mock::secretsmanager::handle(
        &store,
        &ctx,
        "CreateSecret",
        &json!({"Name":"large","KmsKeyId":key,"SecretString":payload}),
    )
    .unwrap();
    // New secrets use envelope encryption. Explicitly create the older direct
    // ciphertext to keep this regression exercising upgrade compatibility.
    let legacy = aws_mock::kms::encrypt_secret_value(
        &store,
        &ctx,
        &json!({"KeyId":key,"Plaintext":STANDARD.encode(serde_json::to_vec(&json!({"SecretString":payload})).unwrap()),"EncryptionContext":{"SecretARN":secret["ARN"],"SecretVersionId":secret["VersionId"]}}),
    ).unwrap();
    drop(store);
    let router = aws_mock::kms::router(&database).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let result = request(address, "AwsEmulatedKms.DecryptSecretValue", json!({"KeyId":key,"CiphertextBlob":legacy["CiphertextBlob"],"EncryptionContext":{"SecretARN":secret["ARN"],"SecretVersionId":secret["VersionId"]}})).await;
    let value: Value = serde_json::from_slice(
        &STANDARD
            .decode(result["Plaintext"].as_str().unwrap())
            .unwrap(),
    )
    .unwrap();
    assert_eq!(value["SecretString"], payload);
    let encrypted = request(address, "AwsEmulatedKms.EncryptSecretValue", json!({"KeyId":key,"Plaintext":STANDARD.encode(serde_json::to_vec(&json!({"SecretString":payload})).unwrap()),"EncryptionContext":{"SecretARN":secret["ARN"],"SecretVersionId":secret["VersionId"]}})).await;
    let decrypted = request(address, "AwsEmulatedKms.DecryptSecretValue", json!({"KeyId":key,"CiphertextBlob":encrypted["CiphertextBlob"],"EncryptionContext":{"SecretARN":secret["ARN"],"SecretVersionId":secret["VersionId"]}})).await;
    assert_eq!(decrypted["Plaintext"], result["Plaintext"]);

    server.abort();
    assert!(server.await.unwrap_err().is_cancelled());
    std::fs::remove_dir_all(directory).unwrap();
}

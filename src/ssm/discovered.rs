use super::*;
use crate::discovery::Discovery;

/// Use independently running dependencies while keeping explicitly compiled
/// EC2, Secrets Manager and KMS modules authoritative for their existing state.
pub async fn handle(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
    services: Option<&Discovery>,
) -> Result<Value, Error> {
    let ctx = &authorization::resolve(store, ctx, action, input, services).await?;
    authorization::check(&*store.lock()?, ctx, action, input)?;
    #[cfg(feature = "kms")]
    let ctx = &crate::kms::resolve_service_caller(store, ctx, services).await?;
    if services.is_none() {
        return super::handle(store, ctx, action, input);
    }
    let services = services.expect("discovery checked");
    match action {
        "PutParameter" if !cfg!(feature = "kms") || !cfg!(feature = "ec2") => {
            put(store, ctx, input, services).await
        }
        "GetParameter" => {
            if let Some(name) = required(input, "Name")?.strip_prefix(reference::PREFIX) {
                Ok(
                    json!({"Parameter":secret(store,ctx,name,input["WithDecryption"]==true,services).await?}),
                )
            } else {
                read_parameters(store, ctx, action, input, services).await
            }
        }
        "GetParameters" => {
            let names = names(input, "Names", 10)?;
            if !names.iter().any(|name| name.starts_with(reference::PREFIX)) {
                return read_parameters(store, ctx, action, input, services).await;
            }
            let mut parameters = Vec::new();
            let mut invalid_names = Vec::new();
            for name in names {
                let result = if let Some(reference) = name.strip_prefix(reference::PREFIX) {
                    secret(
                        store,
                        ctx,
                        reference,
                        input["WithDecryption"] == true,
                        services,
                    )
                    .await
                } else {
                    read_parameters(
                        store,
                        ctx,
                        "GetParameters",
                        &json!({"Names":[name],"WithDecryption":input["WithDecryption"]==true}),
                        services,
                    )
                    .await
                    .and_then(|mut result| {
                        result["Parameters"].as_array_mut().and_then(|values| values.pop())
                            .ok_or_else(|| Error::new("ParameterNotFound", "Parameter does not exist"))
                    })
                };
                match result {
                    Ok(parameter) => parameters.push(parameter),
                    Err(error) if invalid_batch_name(&name, &error) => invalid_names.push(name),
                    Err(error) => return Err(error),
                }
            }
            Ok(json!({"Parameters":parameters,"InvalidParameters":invalid_names}))
        }
        "GetParameterHistory" | "GetParametersByPath" => {
            read_parameters(store, ctx, action, input, services).await
        }
        _ => super::handle(store, ctx, action, input),
    }
}

async fn secret(
    _store: &Store,
    ctx: &Context,
    name: &str,
    decrypt: bool,
    services: &Discovery,
) -> Result<Value, Error> {
    let (id, selector) = reference::parse(name, decrypt)?;
    let input = json!({"SecretId":id,"Selector":selector});
    #[cfg(feature = "secretsmanager")]
    let result = crate::secretsmanager::handle_reference(_store,ctx,&input,Some(services)).await;
    #[cfg(not(feature = "secretsmanager"))]
    let result = services.json_with_headers(ctx,"secretsmanager","AwsEmulatedSecretsManager.GetSecretReference",&input,Some(&crate::request_metadata::caller_headers())).await;
    reference::format(name,result.map_err(|error| {
        if matches!(error.code.as_str(),"ServiceDisabled"|"InternalError"|"InternalServiceError") { invalid(reference::DEPENDENCY_FAILURE) }
        else { reference::map_error(name,selector,error) }
    })?)
}

async fn read_parameters(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
    services: &Discovery,
) -> Result<Value, Error> {
    if cfg!(feature = "kms") || input["WithDecryption"] != true {
        return super::handle(store, ctx, action, input);
    }
    for _ in 0..3 {
        // Reuse the local selector, filters and bound pagination with decryption
        // deferred, retaining the original pagination binding. No database
        // guard survives the remote request.
        let snapshot = super::handle_inner(store, ctx, action, input, true)?;
        let mut result = snapshot.clone();
        if action == "GetParameter" {
            decrypt_parameter(ctx, &mut result["Parameter"], services).await?;
        } else {
            for parameter in result["Parameters"].as_array_mut().expect("parameter page") {
                decrypt_parameter(ctx, parameter, services).await?;
            }
        }
        let current = authorization::resolve(store, ctx, action, input, Some(services)).await?;
        if super::handle_inner(store, &current, action, input, true)? == snapshot {
            return Ok(result);
        }
    }
    Err(Error::new(
        "TooManyUpdates",
        "The parameters changed repeatedly during decryption; retry the read",
    ))
}

async fn decrypt_parameter(
    ctx: &Context,
    parameter: &mut Value,
    services: &Discovery,
) -> Result<(), Error> {
    if parameter["Type"] != "SecureString" {
        return Ok(());
    }
    // History responses omit ARN; the same canonical ARN is used for every version.
    let arn = format!(
        "arn:{}:ssm:{}:{}:parameter/{}",
        ctx.partition(),
        ctx.region,
        ctx.account,
        required(parameter, "Name")?.trim_start_matches('/')
    );
    let response = services
        .json_with_headers(
            ctx,
            "kms",
            "AwsEmulatedKms.ParameterStoreDecrypt",
            &json!({"CiphertextBlob":parameter["Value"],"EncryptionContext":{"PARAMETER_ARN":arn}}),
            Some(&crate::request_metadata::caller_headers()),
        )
        .await
        .map_err(key_error)?;
    let bytes = STANDARD
        .decode(required(&response, "Plaintext")?)
        .map_err(|_| Error::internal("Invalid KMS plaintext encoding"))?;
    parameter["Value"] = json!(
        String::from_utf8(bytes).map_err(|_| Error::internal("Invalid parameter plaintext"))?
    );
    Ok(())
}

async fn put(
    store: &Store,
    ctx: &Context,
    input: &Value,
    services: &Discovery,
) -> Result<Value, Error> {
    for _ in 0..3 {
        let (before, mut parameter, value) = {
            let db = store.lock()?;
            authorization::check(&db, ctx, "PutParameter", input)?;
            prepare_put(&db, ctx, input, !cfg!(feature = "ec2"))?
        };
        let stored = if parameter["DataType"] == "aws:ec2:image" && !cfg!(feature = "ec2") {
            validate_image(ctx, &value, services).await?;
            value
        } else if parameter["Type"] == "SecureString" && !cfg!(feature = "kms") {
            let requested = parameter["KeyId"]
                .as_str()
                .unwrap_or("alias/aws/ssm")
                .to_owned();
            let result = services.json_with_headers(ctx,"kms","AwsEmulatedKms.ParameterStoreEncrypt",&json!({"KeyId":requested,"Plaintext":STANDARD.encode(value.as_bytes()),"EncryptionAlgorithm":"SYMMETRIC_DEFAULT","EncryptionContext":{"PARAMETER_ARN":parameter["ARN"]}}),Some(&crate::request_metadata::caller_headers())).await.map_err(key_error)?;
            parameter["KeyId"] = json!(requested);
            parameter["ResolvedKeyId"] = json!(required(&result, "KeyId")?);
            required(&result, "CiphertextBlob")?.to_owned()
        } else {
            return super::handle(store, ctx, "PutParameter", input);
        };
        let current_ctx = authorization::resolve(store, ctx, "PutParameter", input, Some(services)).await?;
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        authorization::check(&tx, &current_ctx, "PutParameter", input)?;
        let current = match load(&tx, ctx, required(&parameter, "Name")?) {
            Ok(value) => Some(value),
            Err(error) if error.code == "ParameterNotFound" && before.is_none() => None,
            Err(error) => return Err(error),
        };
        if current != before {
            continue;
        }
        let result = commit_put(&tx, ctx, &parameter, &stored)?;
        tx.commit()?;
        return Ok(result);
    }
    Err(Error::new(
        "TooManyUpdates",
        "The parameter changed repeatedly during dependency validation; retry the write",
    ))
}

async fn validate_image(ctx: &Context, image: &str, services: &Discovery) -> Result<(), Error> {
    let unavailable =
        || invalid("The AMI does not exist or is not available in this account and region");
    let response = services
        .query(
            ctx,
            "ec2",
            &[
                ("Action", "DescribeImages"),
                ("Version", "2016-11-15"),
                ("ImageId.1", image),
            ],
        )
        .await
        .map_err(|error| {
            if matches!(
                error.code.as_str(),
                "InvalidAMIID.NotFound" | "InvalidAMIID.Malformed"
            ) {
                unavailable()
            } else {
                error
            }
        })?;
    let document = roxmltree::Document::parse(&response)
        .map_err(|error| Error::internal(format!("Invalid EC2 image response: {error}")))?;
    let available = document
        .descendants()
        .filter(|node| node.has_tag_name("imagesSet"))
        .flat_map(|node| node.children().filter(|node| node.has_tag_name("item")))
        .any(|image_node| {
            let field = |name| {
                image_node
                    .children()
                    .find(|node| node.has_tag_name(name))
                    .and_then(|node| node.text())
            };
            field("imageId") == Some(image) && field("imageState") == Some("available")
        });
    if available {
        Ok(())
    } else {
        Err(unavailable())
    }
}

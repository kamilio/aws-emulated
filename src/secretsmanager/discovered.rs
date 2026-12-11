use super::*;
use crate::discovery::Discovery;
pub(super) mod replication;
use super::replication as local_replication;

/// Use discovered KMS for secret values when KMS is not compiled locally.
/// Explicitly selected local KMS remains authoritative for combined deployments.
pub async fn handle(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
    services: Option<&Discovery>,
) -> Result<Value, Error> {
    #[cfg(feature="kms")]
    let ctx = &crate::kms::resolve_service_caller(store,ctx,services).await?;
    let ctx = &authorization::resolve(store,ctx,services).await?;
    authorization::check(&*store.lock()?,ctx,action,input)?;
    // Existing secrets keep their KMS owner when modules are added or removed.
    let remote_owned = {
        let db = store.lock()?;
        if let Some(id) = input["SecretId"].as_str() {
            let secret = load(&db, ctx, id)?;
            managed_key_source(&db, ctx, required(&secret, "ARN")?)? == Some(true)
        } else if action == "CreateSecret" {
            match load(&db, ctx, required(input, "Name")?) {
                Ok(secret) => managed_key_source(&db, ctx, required(&secret, "ARN")?)? == Some(true),
                Err(error) if error.code == "ResourceNotFoundException" => false,
                Err(error) => return Err(error),
            }
        } else if action == "BatchGetSecretValue" {
            db.query_row("SELECT EXISTS(SELECT 1 FROM secret_rds_owners WHERE account=?1 AND region=?2 AND released=0 AND remote_kms=1) OR EXISTS(SELECT 1 FROM secret_webhook_owners WHERE account=?1 AND region=?2 AND remote_kms=1) OR EXISTS(SELECT 1 FROM secrets WHERE account=?1 AND region=?2 AND json_extract(document,'$.KmsRemote')=1)",params![ctx.account,ctx.region],|r|r.get::<_,bool>(0))?
        } else {
            false
        }
    };
    if !remote_owned && (cfg!(feature = "kms") || services.is_none()) {
        return super::handle(store, ctx, action, input);
    }
    if services.is_none()
        && !matches!(action, "CreateSecret" | "PutSecretValue" | "GetSecretValue" | "BatchGetSecretValue")
        && (action != "UpdateSecret" || ["KmsKeyId", "SecretString", "SecretBinary"].iter().all(|field| input.get(*field).is_none()))
    {
        return super::handle_inner(store, ctx, action, input, true);
    }
    let services = services
        .ok_or_else(|| Error::new("ServiceDisabled", "Managed secret requires KMS discovery"))?;
    let mut result = match action {
        "CreateSecret" | "PutSecretValue" | "UpdateSecret" => {
            write(store, ctx, action, input, services)
                .await
                .map_err(|error| {
                    if error.code == "ServiceDisabled" {
                        Error::new("EncryptionFailure", error.message)
                    } else {
                        error
                    }
                })
        }
        "GetSecretValue" => get(store, ctx, input, services).await,
        "BatchGetSecretValue" => {
            let (ids, next) = {
                let db = store.lock()?;
                batch::select(&db, ctx, input)?
            };
            let mut values = Vec::new();
            let mut errors = Vec::new();
            for id in ids {
                match get(store, ctx, &json!({"SecretId":id}), services).await {
                    Ok(value) => values.push(value),
                    Err(error) => {
                        let code = if error.code == "InternalError" {
                            "InternalServiceError"
                        } else {
                            &error.code
                        };
                        errors
                            .push(json!({"SecretId":id,"ErrorCode":code,"Message":error.message}));
                    }
                }
            }
            let mut result = json!({"SecretValues":values,"Errors":errors});
            if let Some(next) = next {
                result["NextToken"] = json!(next);
            }
            Ok(result)
        }
        _ => super::handle_inner(store, ctx, action, input, true),
    }?;
    if matches!(
        action,
        "CreateSecret"
            | "PutSecretValue"
            | "UpdateSecret"
            | "ReplicateSecretToRegions"
            | "UpdateSecretVersionStage"
            | "TagResource"
            | "UntagResource"
            | "PutResourcePolicy"
            | "DeleteResourcePolicy"
    ) {
        let arn = if let Some(arn) = result["ARN"].as_str() {
            arn.to_owned()
        } else {
            let db = store.lock()?;
            required(&load(&db, ctx, required(input, "SecretId")?)?, "ARN")?.to_owned()
        };
        replication::flush(store, ctx, &arn, services).await?;
        if result.get("ReplicationStatus").is_some() {
            let db = store.lock()?;
            if let Some(status) = load(&db, ctx, &arn)?.get("ReplicationStatus") {
                result["ReplicationStatus"] = status.clone();
            } else {
                result
                    .as_object_mut()
                    .expect("secret response")
                    .remove("ReplicationStatus");
            }
        }
    }
    Ok(result)
}

async fn get(
    store: &Store,
    ctx: &Context,
    input: &Value,
    services: &Discovery,
) -> Result<Value, Error> {
    for _ in 0..3 {
        let (secret, id, version, local) = {
            let db = store.lock()?;
            authorization::check(&db,ctx,"GetSecretValue",input)?;
            let (secret, id, version) = select_value(&db, ctx, input)?;
            let source = managed_key_source(&db, ctx, required(&secret, "ARN")?)?;
            let local = source == Some(false) || (source.is_none() && cfg!(feature = "kms"));
            (secret, id, version, local)
        };
        let value = if local {
            super::read_value(
                &*store.lock()?,
                ctx,
                required(&secret, "ARN")?,
                &id,
                &version,
            )?
        } else {
            read_value(ctx, required(&secret, "ARN")?, &id, &version, services).await?
        };
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        authorization::check(&tx,ctx,"GetSecretValue",input)?;
        let (mut current, selected_id, selected) = select_value(&tx, ctx, input)?;
        // A delayed decryption must not return a deleted secret, an old AWSCURRENT
        // version or bytes replaced by a concurrent key change. Metadata-only
        // updates and concurrent reads are preserved without repeating KMS work.
        if current["ARN"] != secret["ARN"]
            || selected_id != id
            || !same_payload(&selected, &version)
        {
            continue;
        }
        let result = finish_read(&tx, &mut current, &id, &selected, &value)?;
        tx.commit()?;
        return Ok(result);
    }
    Err(Error::new(
        "InvalidRequestException",
        "The secret changed repeatedly during decryption; retry the read",
    ))
}

pub(super) async fn read_value(
    ctx: &Context,
    arn: &str,
    id: &str,
    version: &Value,
    services: &Discovery,
) -> Result<Value, Error> {
    if version.get("KmsCiphertext").is_some() {
        let mut first_error=None;
        for candidate in encryption::candidates(version) {
            match key_operation(ctx,"Decrypt",&encryption::decrypt_input(candidate,arn,id)?,services).await {
                Ok(result)=>return encryption::open(version,candidate,&result,arn,id),
                Err(error)=>{first_error.get_or_insert(error);}
            }
        }
        Err(encryption::error(first_error.expect("ciphertext candidate"),false))
    } else {
        let mut value=json!({});
        for field in ["SecretString","SecretBinary"] {
            if let Some(data)=version.get(field) {value[field]=data.clone();}
        }
        Ok(value)
    }
}

async fn key_operation(ctx: &Context, action: &str, input: &Value, services: &Discovery) -> Result<Value,Error> {
    let headers=crate::request_metadata::caller_headers();
    services.json_with_headers(ctx,"kms",&format!("AwsEmulatedKms.SecretsManager{action}"),input,Some(&headers)).await
}

async fn validate_key(ctx: &Context, secret: &Value, services: &Discovery) -> Result<(),Error> {
    let Some(key)=secret["KmsKeyId"].as_str() else {return Ok(());};
    let context=encryption::context(required(secret,"ARN")?,"RequestToValidateKeyAccess");
    let generated=key_operation(ctx,"GenerateDataKey",&json!({"KeyId":key,"EncryptionContext":context}),services).await
        .map_err(|e|encryption::error(e,true))?;
    key_operation(ctx,"Decrypt",&json!({"KeyId":generated["KeyId"],"CiphertextBlob":generated["CiphertextBlob"],"EncryptionContext":context}),services).await
        .map_err(|e|encryption::error(e,true))?;
    Ok(())
}

fn same_payload(left: &Value, right: &Value) -> bool {
    encryption::FIELDS.iter()
        .all(|field| left[field] == right[field])
}

fn write_allowed(secret: &Value, action: &str) -> Result<(), Error> {
    active(secret)?;
    local_replication::writable(secret)?;
    if let Some(owner) = secret["OwningService"].as_str()
        && !(owner == "events-webhook" && action == "PutSecretValue") {
        return Err(Error::new(
            "InvalidRequestException",
            format!(
                "This secret is managed by {owner}; use the owning service to modify or delete it"
            ),
        ));
    }
    Ok(())
}

pub(super) async fn resolve_key(
    ctx: &Context,
    id: &Value,
    services: &Discovery,
) -> Result<Value, Error> {
    let id = id
        .as_str()
        .ok_or_else(|| invalid("KmsKeyId must be a string"))?;
    let result = services
        .json(ctx, "kms", "TrentService.DescribeKey", &json!({"KeyId":id}))
        .await
        .map_err(|error| {
            if error.code == "ServiceDisabled" {
                error
            } else {
                Error::new("EncryptionFailure", error.message)
            }
        })?;
    let key = &result["KeyMetadata"];
    if key["KeySpec"] != "SYMMETRIC_DEFAULT"
        || key["KeyUsage"] != "ENCRYPT_DECRYPT"
        || key["KeyState"] != "Enabled"
    {
        return Err(Error::new(
            "EncryptionFailure",
            "An enabled symmetric encryption key is required",
        ));
    }
    required(key, "Arn")?;
    Ok(key.clone())
}

pub(super) async fn encrypted_value(
    ctx: &Context,
    secret: &Value,
    id: &str,
    value: &Value,
    services: &Discovery,
) -> Result<Value, Error> {
    let key = secret["KmsKeyId"].as_str().unwrap_or("alias/aws/secretsmanager");
    let arn=required(secret,"ARN")?;
    let generated=key_operation(ctx,"GenerateDataKey",&json!({"KeyId":key,"EncryptionContext":encryption::context(arn,id)}),services).await
        .map_err(|e|encryption::error(e,true))?;
    encryption::seal(arn,id,value,&generated)
}

async fn rekey_value(ctx:&Context,secret:&Value,id:&str,version:&Value,services:&Discovery)->Result<Option<Value>,Error> {
    let arn=required(secret,"ARN")?;
    let key=required(secret,"KmsKeyId")?;
    let mut decrypted=None;
    if version.get("KmsCiphertext").is_some() {
        let mut first_error=None;
        for candidate in encryption::candidates(version) {
            match key_operation(ctx,"Decrypt",&encryption::decrypt_input(candidate,arn,id)?,services).await {
                Ok(result)=>{decrypted=Some((candidate,result));break;}
                Err(error)=>{first_error.get_or_insert(error);}
            }
        }
        if decrypted.is_none() {
            let failure=first_error.expect("ciphertext candidate");
            return if failure.code=="AccessDeniedException" {Ok(None)} else {Err(encryption::error(failure,false))};
        }
    }
    let value=match &decrypted {
        Some((candidate,result)) if candidate.get("KmsDataKey").is_none()=>Some(encryption::open(version,candidate,result,arn,id)?),
        Some(_)=>None,
        None=>Some(read_value(ctx,arn,id,version,services).await?),
    };
    let plaintext=if value.is_some() {encryption::new_data_key()} else {required(&decrypted.as_ref().expect("data key").1,"Plaintext")?.to_owned()};
    let mut wrapped=match key_operation(ctx,"Encrypt",&json!({"KeyId":key,"Plaintext":plaintext,"EncryptionContext":encryption::context(arn,id)}),services).await {
        Ok(wrapped)=>wrapped,
        Err(error) if error.code=="AccessDeniedException"=>return Ok(None),
        Err(error)=>return Err(encryption::error(error,true)),
    };
    let mut payload=if let Some(value)=value {
        wrapped["Plaintext"]=json!(plaintext);
        encryption::seal(arn,id,&value,&wrapped)?
    } else {encryption::rewrapped(version,decrypted.as_ref().expect("data key").0,&wrapped)};
    encryption::retain_previous(version,&mut payload);
    Ok(Some(payload))
}

async fn write(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
    services: &Discovery,
) -> Result<Value, Error> {
    let create = action == "CreateSecret";
    let update = action == "UpdateSecret";
    let name = required(input, if create { "Name" } else { "SecretId" })?;
    if create {
        validate_name(name)?;
    }
    let value = if action == "PutSecretValue"
        || input.get("SecretString").is_some()
        || input.get("SecretBinary").is_some()
    {
        Some(version_input(input)?)
    } else {
        None
    };
    if update && let Some(description) = input.get("Description") {
        validate_description(description)?;
    }
    for _ in 0..3 {
        let (before, existing, versions) = {
            let db = store.lock()?;
            let secret = match load(&db, ctx, name) {
                Ok(secret)
                    if create
                        && secret["DeletedDate"]
                            .as_f64()
                            .is_some_and(|deadline| deadline <= now()) =>
                {
                    None
                }
                Ok(secret) => Some(secret),
                Err(error) if create && error.code == "ResourceNotFoundException" => None,
                Err(error) => return Err(error),
            };
            if let Some(secret) = &secret {
                authorization::check_secret(&db,ctx,action,input,secret)?;
                write_allowed(secret, action)?;
                if managed_key_source(&db, ctx, required(secret, "ARN")?)? == Some(false) {
                    drop(db);
                    return super::handle(store, ctx, action, input);
                }
            }
            let existing_id = match &value {
                Some((id, _)) => Some(id.as_str()),
                None if create => input["ClientRequestToken"].as_str(),
                None => None,
            };
            let existing = match (&secret, existing_id) {
                (Some(secret), Some(id)) => load_version(&db, required(secret, "ARN")?, id)?,
                _ => None,
            };
            if create
                && secret.is_some()
                && (input["ClientRequestToken"].as_str().is_none() || existing.is_none())
            {
                return Err(Error::new(
                    "ResourceExistsException",
                    "A secret with this name already exists",
                ));
            }
            if create && secret.is_some() && value.is_none() {
                return Err(invalid(
                    "Supply exactly one of SecretString and SecretBinary",
                ));
            }
            let versions = if update && input.get("KmsKeyId").is_some() {
                labeled_versions(
                    &db,
                    required(secret.as_ref().expect("update target"), "ARN")?,
                )?
            } else {
                BTreeMap::new()
            };
            (secret, existing, versions)
        };
        let fresh = before.is_none();
        let mut prepared = match &before {
            Some(secret) => secret.clone(),
            None => new_secret(ctx, input)?,
        };
        authorization::check_secret(&*store.lock()?,ctx,action,input,&prepared)?;
        let arn = required(&prepared, "ARN")?.to_owned();
        if fresh || (update && input.get("KmsKeyId").is_some()) {
            let key = resolve_key(ctx, &json!(key_input(input)?), services).await?;
            encryption::set_key(&mut prepared, &key);
            prepared["KmsRemote"] = json!(true);
            if fresh || prepared["KmsKeyId"]!=before.as_ref().expect("update target")["KmsKeyId"] {
                validate_key(ctx,&prepared,services).await?;
            }        }
        let rekey =
            update && prepared["KmsKeyId"] != before.as_ref().expect("update target")["KmsKeyId"];
        let mut replacements = BTreeMap::new();
        if rekey {
            for (id, version) in &versions {
                if stages(version).iter().any(|stage| {
                    matches!(stage.as_str(), "AWSCURRENT" | "AWSPREVIOUS" | "AWSPENDING")
                }) {
                    if let Some(payload)=rekey_value(ctx,&prepared,id,version,services).await? {
                        replacements.insert(id.clone(),payload);
                    }
                }
            }
        }
        let mut labels = BTreeSet::new();
        let payload = if let Some((id, value)) = &value {
            if let Some(existing) = &existing {
                if read_value(ctx, &arn, id, existing, services).await? != *value {
                    return Err(Error::new(
                        "ResourceExistsException",
                        "The version already exists with different secret data",
                    ));
                }
                None
            } else {
                labels = version_labels(input)?;
                Some(encrypted_value(ctx, &prepared, id, value, services).await?)
            }
        } else {
            None
        };
        // All KMS work is complete. Revalidate identity, key and version state
        // before any source changes; unrelated metadata is taken from this read.
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        let mut secret = if let Some(before) = &before {
            let current = load(&tx, ctx, &arn)?;
            write_allowed(&current, action)?;
            if current["KmsKeyId"] != before["KmsKeyId"] {
                continue;
            }
            current
        } else {
            tx.execute("DELETE FROM secrets INDEXED BY secrets_deletion_date WHERE json_extract(document,'$.DeletedDate')<=?1", [now()])?;
            if tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM secrets WHERE account=?1 AND region=?2 AND name=?3)",
                params![ctx.account, ctx.region, name],
                |row| row.get::<_, bool>(0),
            )? {
                continue;
            }
            authorization::check_secret(&tx,ctx,action,input,&prepared)?;
            tx.execute(
                "INSERT INTO secrets(arn,account,region,name,document) VALUES(?1,?2,?3,?4,?5)",
                params![arn, ctx.account, ctx.region, name, prepared.to_string()],
            )?;
            prepared.clone()
        };
        authorization::check_secret(&tx,ctx,action,input,&secret)?;
        if let Some((id, _)) = &value {
            let current = load_version(&tx, &arn, id)?;
            match (&existing, &current) {
                (None, None) => {}
                (Some(old), Some(current)) if same_payload(old, current) => {}
                _ => continue,
            }
        }
        if rekey {
            // Staging changes can alter which versions need the new key. Retry
            // those races, but preserve access dates written by concurrent reads.
            let mut current = labeled_versions(&tx, &arn)?;
            if current.len() != versions.len()
                || versions.iter().any(|(id, old)| {
                    current.get(id).is_none_or(|v| {
                        !same_payload(old, v) || v["VersionStages"] != old["VersionStages"]
                    })
                })
            {
                continue;
            }
            for (id, payload) in replacements {
                let version = current.get_mut(&id).expect("checked version");
                encryption::replace(version,&payload);
            }
            save_versions(&tx, &arn, &current)?;
        }
        if update {
            if input.get("KmsKeyId").is_some() {
                secret["KmsKeyId"] = prepared["KmsKeyId"].clone();
                secret["KmsKeyManager"] = prepared["KmsKeyManager"].clone();
                secret["KmsRemote"] = prepared["KmsRemote"].clone();
            }
            if let Some(description) = input.get("Description") {
                secret["Description"] = description.clone();
            }
            secret["LastChangedDate"] = json!(now());
            save(&tx, &secret)?;
        }
        let mut result = identity(&secret);
        if let Some((id, _)) = &value {
            let version = if let Some(mut payload) = payload {
                payload["CreatedDate"] = json!(now());
                payload["VersionStages"] = json!([]);
                let mut current = labeled_versions(&tx, &arn)?;
                current.insert(id.clone(), payload);
                for stage in labels {
                    move_stage(&mut current, &stage, Some(id));
                }
                save_versions(&tx, &arn, &current)?;
                secret["LastChangedDate"] = json!(now());
                save(&tx, &secret)?;
                current.remove(id).expect("new version")
            } else {
                load_version(&tx, &arn, id)?.expect("checked retry version")
            };
            result["VersionId"] = json!(id);
            result["VersionStages"] = version["VersionStages"].clone();
        }
        if fresh && input.get("AddReplicaRegions").is_some() {
            result["ReplicationStatus"] =
                local_replication::add(&tx, ctx, &mut secret, input, true)?["ReplicationStatus"]
                    .clone();
        } else if !create {
            local_replication::synchronize(&tx, ctx, &mut secret, true)?;
        }
        tx.commit()?;
        return Ok(result);
    }
    Err(Error::new(
        "InvalidRequestException",
        "The secret changed repeatedly during encryption; retry the write",
    ))
}

/// Resolve an SSM name/version reference at the secret owner without requiring DescribeSecret.
pub async fn reference(store: &Store, ctx: &Context, input: &Value, services: Option<&Discovery>) -> Result<Value, Error> {
    let request = reference_request(&*store.lock()?,ctx,input)?;
    handle(store,ctx,"GetSecretValue",&request,services).await
}

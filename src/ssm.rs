//! Persistent SSM Parameter Store values, versions, labels and tags.
use crate::{Context, Error, Store};
use base64::{Engine, engine::general_purpose::STANDARD};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
pub mod events;
mod public;
mod settings;
mod documents;
mod calendar;
mod automation;
mod associations;
mod compliance;
mod inventory;
mod sync;
mod inventory_export;
mod instances;
pub mod maintenance_windows;
mod ops_metadata;
mod ops_items;
mod ops_summary;
mod authorization;
mod reference;
#[cfg(feature = "discovery")]
mod discovered;
#[cfg(feature = "discovery")]
pub use discovered::handle as handle_discovered;

/// Open Parameter Store as an Axum router without other AWS services.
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
                        return Err(Error::unsupported("SSM HTTP method"));
                    }
                    let action = headers
                        .get("x-amz-target")
                        .and_then(|h| h.to_str().ok())
                        .and_then(|target| target.strip_prefix("AmazonSSM."))
                        .ok_or_else(|| invalid("Missing SSM action"))?;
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

/// Handle a Parameter Store JSON action within the selected account and region.
pub fn handle(store: &Store, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    handle_inner(store, ctx, action, input, false)
}

fn handle_inner(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
    defer_decryption: bool,
) -> Result<Value, Error> {
    let decrypt = input["WithDecryption"] == true && !defer_decryption;
    let mut db = store.lock()?;
    let mut tx = db.transaction()?;
    authorization::check(&tx, ctx, action, input)?;
    let result = match action {
        "PutComplianceItems" | "ListComplianceItems" | "ListComplianceSummaries" | "ListResourceComplianceSummaries" => compliance::handle(&tx,ctx,action,input)?,
        "DescribeEffectiveInstanceAssociations" | "DescribeInstanceAssociationsStatus" | "UpdateAssociationStatus"
        | "CreateAssociation" | "CreateAssociationBatch" | "UpdateAssociation" | "DeleteAssociation"
        | "DescribeAssociation" | "ListAssociations" | "ListAssociationVersions" | "StartAssociationsOnce"
        | "DescribeAssociationExecutions" | "DescribeAssociationExecutionTargets" => associations::handle(&mut tx, ctx, action, input)?,
        "StartExecutionPreview" | "GetExecutionPreview" | "StartAutomationExecution" | "StopAutomationExecution" | "SendAutomationSignal"
        | "GetAutomationExecution" | "DescribeAutomationExecutions" | "DescribeAutomationStepExecutions" => automation::handle(&tx, ctx, action, input)?,
        "GetMaintenanceWindowExecution" | "GetMaintenanceWindowExecutionTask"
        | "GetMaintenanceWindowExecutionTaskInvocation" | "DescribeMaintenanceWindowExecutions"
        | "DescribeMaintenanceWindowExecutionTasks" | "DescribeMaintenanceWindowExecutionTaskInvocations"
        | "CancelMaintenanceWindowExecution" => maintenance_windows::history::handle(&tx, ctx, action, input)?,
        "DescribeMaintenanceWindowSchedule" | "CreateMaintenanceWindow" | "GetMaintenanceWindow" | "UpdateMaintenanceWindow" | "DeleteMaintenanceWindow" | "DescribeMaintenanceWindows" | "DescribeMaintenanceWindowsForTarget" | "RegisterTargetWithMaintenanceWindow" | "DeregisterTargetFromMaintenanceWindow" | "UpdateMaintenanceWindowTarget" | "DescribeMaintenanceWindowTargets" | "RegisterTaskWithMaintenanceWindow" | "GetMaintenanceWindowTask" | "DescribeMaintenanceWindowTasks" | "UpdateMaintenanceWindowTask" | "DeregisterTaskFromMaintenanceWindow" => maintenance_windows::handle(&tx, ctx, action, input)?,
        "AddTagsToResource" | "RemoveTagsFromResource" | "ListTagsForResource" if input["ResourceType"] == "MaintenanceWindow" => maintenance_windows::handle(&tx, ctx, action, input)?,
        "ListNodes" | "ListNodesSummary" => instances::list(&tx, ctx, action, input)?,
        "DescribeInstanceInformation" | "DescribeInstanceProperties" => instances::describe(&tx, ctx, action, input)?,
        "CreateResourceDataSync" | "ListResourceDataSync" | "UpdateResourceDataSync" | "DeleteResourceDataSync" => sync::handle(&tx,ctx,action,input)?,
        "PutInventory" | "GetInventory" | "GetInventorySchema" | "ListInventoryEntries" | "DeleteInventory" | "DescribeInventoryDeletions" => inventory::handle(&tx, ctx, action, input)?,
        "AddTagsToResource" | "RemoveTagsFromResource" | "ListTagsForResource" if input["ResourceType"] == "Document" => documents::tags(&tx,ctx,action,input)?,
        "GetCalendarState" => calendar::state(&tx, ctx, input)?,
        "ListDocumentMetadataHistory" | "UpdateDocumentMetadata" | "CreateDocument" | "UpdateDocument" | "DeleteDocument" | "DescribeDocument" | "GetDocument" | "ListDocuments" | "ListDocumentVersions" | "UpdateDocumentDefaultVersion" => documents::handle(&tx, ctx, action, input)?,
        "GetOpsSummary" => ops_summary::handle(&tx, ctx, input)?,
        "CreateOpsItem" | "GetOpsItem" | "UpdateOpsItem" | "DeleteOpsItem" | "DescribeOpsItems" | "AssociateOpsItemRelatedItem" | "DisassociateOpsItemRelatedItem" | "ListOpsItemRelatedItems" | "ListOpsItemEvents" => {
            ops_items::handle(&tx, ctx, action, input)?
        }
        "CreateOpsMetadata" | "GetOpsMetadata" | "UpdateOpsMetadata" | "DeleteOpsMetadata" | "ListOpsMetadata" => {
            ops_metadata::handle(&tx, ctx, action, input)?
        }
        "GetServiceSetting" | "UpdateServiceSetting" | "ResetServiceSetting" => {
            settings::handle(&tx, ctx, action, input)?
        }
        "PutParameter" => put(&tx, ctx, input)?,
        "GetParameter" => {
            json!({"Parameter":get_parameter(&tx,ctx,required(input,"Name")?,decrypt)?})
        }
        "GetParameters" => {
            let names = names(input, "Names", 10)?;
            let mut parameters = Vec::new();
            let mut invalid_names = Vec::new();
            for name in names {
                match get_parameter(&tx, ctx, &name, decrypt) {
                    Ok(parameter) => parameters.push(parameter),
                    Err(error) if invalid_batch_name(&name, &error) => invalid_names.push(name),
                    Err(error) => return Err(error),
                }
            }
            json!({"Parameters":parameters,"InvalidParameters":invalid_names})
        }
        "DeleteParameter" => {
            let name = required(input, "Name")?;
            let parameter = load(&tx, ctx, name)?;
            events::changed(&tx, ctx, "Delete", &parameter)?;
            tx.execute(
                "DELETE FROM ssm_parameters WHERE account=?1 AND region=?2 AND name=?3",
                params![ctx.account, ctx.region, name],
            )?;
            json!({})
        }
        "DeleteParameters" => {
            let mut deleted = Vec::new();
            let mut invalid_names = Vec::new();
            for name in names(input, "Names", 10)? {
                match load(&tx, ctx, &name) {
                    Ok(parameter) => events::changed(&tx, ctx, "Delete", &parameter)?,
                    Err(error) if error.code == "ParameterNotFound" => {invalid_names.push(name); continue;}
                    Err(error) => return Err(error),
                }
                tx.execute(
                    "DELETE FROM ssm_parameters WHERE account=?1 AND region=?2 AND name=?3",
                    params![ctx.account, ctx.region, name],
                )?;
                deleted.push(name);
            }
            json!({"DeletedParameters":deleted,"InvalidParameters":invalid_names})
        }
        "GetParameterHistory" => {
            let name = required(input, "Name")?;
            load(&tx, ctx, name)?;
            let mut result = page(ctx, action, input, versions(&tx, ctx, name)?, 50)?;
            for value in result["Parameters"].as_array_mut().expect("page") {
                *value = read(&tx, ctx, value, None, decrypt, true)?;
            }
            result
        }
        "DescribeParameters" | "GetParametersByPath" => {
            if input["Shared"] == true {
                return Err(Error::unsupported("Shared SSM parameters"));
            }
            let path = if action == "GetParametersByPath" {
                let path = required(input, "Path")?;
                if !path.starts_with('/') {
                    return Err(invalid("Path must start with /"));
                }
                Some(path.trim_end_matches('/'))
            } else {
                None
            };
            let mut statement = tx.prepare(
                "SELECT document FROM ssm_parameters WHERE account=?1 AND region=?2 ORDER BY name",
            )?;
            let rows = statement
                .query_map(params![ctx.account, ctx.region], |row| {
                    row.get::<_, String>(0)
                })?
                .collect::<Result<Vec<_>, _>>()?;
            let filters = input
                .get("ParameterFilters")
                .or_else(|| input.get("Filters"))
                .map(|value| {
                    value
                        .as_array()
                        .ok_or_else(|| invalid("Filters must be an array"))
                })
                .transpose()?
                .cloned()
                .unwrap_or_default();
            // Validate before iterating so invalid filters fail even in an empty store.
            for filter in &filters {
                matches_filter(&json!({}), filter, path.is_some())?;
            }
            let mut parameters = rows
                .into_iter()
                .map(|row| serde_json::from_str::<Value>(&row))
                .collect::<Result<Vec<_>, _>>()?;
            if path.is_some() {
                parameters.extend(public::list(ctx));
                parameters.sort_by(|a, b| a["Name"].as_str().cmp(&b["Name"].as_str()));
            }
            let mut result = Vec::new();
            for parameter in parameters {
                let name = required(&parameter, "Name")?;
                if let Some(path) = path {
                    let prefix = format!("{path}/");
                    let Some(tail) = name.strip_prefix(&prefix) else {
                        continue;
                    };
                    if tail.is_empty() || (input["Recursive"] != true && tail.contains('/')) {
                        continue;
                    }
                }
                let label_filter = filters.iter().any(|filter| filter["Key"] == "Label");
                let candidates = if label_filter {
                    versions(&tx, ctx, name)?
                } else {
                    vec![parameter.clone()]
                };
                for candidate in candidates {
                    let mut matches = true;
                    for filter in &filters {
                        matches &= matches_filter(&candidate, filter, path.is_some())?;
                    }
                    if !matches {
                        continue;
                    }
                    result.push(if path.is_some() {
                        candidate
                    } else {
                        metadata(&candidate)
                    });
                }
            }
            let mut result = page(
                ctx,
                action,
                input,
                result,
                if path.is_some() { 10 } else { 50 },
            )?;
            if path.is_some() {
                for value in result["Parameters"].as_array_mut().expect("page") {
                    *value = read(
                        &tx,
                        ctx,
                        value,
                        None,
                        decrypt,
                        false,
                    )?;
                }
            }
            result
        }
        "LabelParameterVersion" | "UnlabelParameterVersion" => {
            let name = required(input, "Name")?;
            let parameter = load(&tx, ctx, name)?;
            let number = input
                .get("ParameterVersion")
                .and_then(Value::as_i64)
                .unwrap_or(parameter["Version"].as_i64().expect("version"));
            let mut history = versions(&tx, ctx, name)?;
            let index = history
                .iter()
                .position(|value| value["Version"] == number)
                .ok_or_else(|| {
                    Error::new(
                        "ParameterVersionNotFound",
                        "Parameter version does not exist",
                    )
                })?;
            let mut labels: Vec<String> = history[index]["Labels"]
                .as_array()
                .expect("labels")
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect();
            let mut invalid_labels = Vec::new();
            let mut requested = names(input, "Labels", 10)?;
            // Removal follows stored label order; attachment follows request order.
            let removed: Vec<String> = if action == "UnlabelParameterVersion" {
                labels.iter().filter(|label| requested.contains(*label)).cloned().collect()
            } else {Vec::new()};
            let mut changed_labels = Vec::new();
            for value in input["Labels"].as_array().expect("validated labels") {
                let label = value.as_str().expect("validated label").to_owned();
                if !requested.remove(&label) {continue;}
                if action == "UnlabelParameterVersion" {
                    if let Some(index) = labels.iter().position(|value| value == &label) {
                        labels.remove(index);
                    } else {
                        invalid_labels.push(label);
                    }
                } else if !valid_label(&label) {
                    invalid_labels.push(label);
                } else {
                    if !labels.contains(&label) {
                        labels.push(label.clone());
                        let from = history.iter().find(|version| version["Labels"].as_array().expect("labels").iter().any(|v| v == &label))
                            .map(|version| version["Version"].to_string()).unwrap_or_default();
                        changed_labels.push((label.clone(), from));
                    }
                    for (other_index, version) in history.iter_mut().enumerate() {
                        if other_index != index {
                            version["Labels"]
                                .as_array_mut()
                                .expect("labels")
                                .retain(|value| value != &label);
                        }
                    }
                }
            }
            if labels.len() > 10 {
                return Err(Error::new(
                    "ParameterVersionLabelLimitExceeded",
                    "A version can have at most ten labels",
                ));
            }
            history[index]["Labels"] = json!(labels);
            let arn = required(&parameter,"ARN")?;
            for (label,from) in changed_labels {
                let mut detail=events::detail("LabelParameterVersion",&history[index]);
                detail["label"]=json!(label); detail["fromVersion"]=json!(from); detail["toVersion"]=json!(number.to_string());
                events::emit(&tx,ctx,arn,detail)?;
            }
            if !removed.is_empty() {
                let mut detail=events::detail("UnlabelParameterVersion",&history[index]);
                detail["labels"]=json!(removed); detail["fromVersion"]=json!(number.to_string()); detail["toVersion"]=json!("");
                events::emit(&tx,ctx,arn,detail)?;
            }
            for version in history {
                save_version(&tx, ctx, &version)?;
            }
            if action == "LabelParameterVersion" {
                json!({"InvalidLabels":invalid_labels,"ParameterVersion":number})
            } else {
                json!({"InvalidLabels":invalid_labels,"RemovedLabels":removed})
            }
        }
        "AddTagsToResource" | "RemoveTagsFromResource" | "ListTagsForResource" => {
            if required(input, "ResourceType")? != "Parameter" {
                return Err(Error::unsupported("SSM resource type"));
            }
            let name = required(input, "ResourceId")?;
            let mut parameter = load(&tx, ctx, name)?;
            let mut tags = parse_tags(&parameter["Tags"])?;
            if action == "AddTagsToResource" {
                tags.extend(parse_tags(
                    input.get("Tags").ok_or_else(|| invalid("Missing Tags"))?,
                )?);
            }
            if action == "RemoveTagsFromResource" {
                for key in names(input, "TagKeys", 50)? {
                    tags.remove(&key);
                }
            }
            if tags.len() > 50 {
                return Err(Error::new(
                    "TooManyTagsError",
                    "A parameter can have at most fifty tags",
                ));
            }
            parameter["Tags"] = tag_values(tags);
            save(&tx, ctx, &parameter)?;
            if action == "ListTagsForResource" {
                json!({"TagList":parameter["Tags"]})
            } else {
                json!({})
            }
        }
        _ => return Err(Error::unsupported(action)),
    };
    if action == "PutInventory" || (action == "CreateResourceDataSync" && input.get("S3Destination").is_some()) {
        inventory_export::deliver(&mut tx, ctx, input)?;
    }
    inventory_export::flush(&mut tx, &ctx.endpoint)?;
    tx.commit()?;
    Ok(result)
}

/// Read a parameter inside the caller's existing database transaction.
pub fn get_parameter(
    db: &Connection,
    ctx: &Context,
    name: &str,
    decrypt: bool,
) -> Result<Value, Error> {
    if let Some(secret) = name.strip_prefix(reference::PREFIX) {
        return reference::read(db, ctx, secret, decrypt);
    }
    let (parameter, selector) = selected(db, ctx, name)?;
    read(db, ctx, &parameter, selector.as_deref(), decrypt, false)
}

fn invalid_batch_name(name: &str, error: &Error) -> bool {
    matches!(error.code.as_str(), "ParameterNotFound" | "ParameterVersionNotFound")
        || (name.starts_with(reference::PREFIX) && error.code == "ValidationException"
            && error.message != reference::DEPENDENCY_FAILURE)
}

fn put(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let (_, mut parameter, value) = prepare_put(db, ctx, input, false)?;
    let value = encrypt(db, ctx, &mut parameter, &value)?;
    commit_put(db, ctx, &parameter, &value)
}

fn prepare_put(
    db: &Connection,
    ctx: &Context,
    input: &Value,
    defer_image_validation: bool,
) -> Result<(Option<Value>, Value, String), Error> {
    let name = required(input, "Name")?;
    let bare = name.trim_start_matches('/');
    if bare.is_empty()
        || name.len() > 1011
        || name.ends_with('/')
        || name.contains("//")
        || bare.split('/').count() > 15
        || !name
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"/_.-".contains(&c))
        || matches!(
            bare.split('/')
                .next()
                .unwrap_or_default()
                .to_ascii_lowercase()
                .as_str(),
            "aws" | "ssm"
        )
    {
        return Err(invalid("Invalid parameter name"));
    }
    if let Some(policies) = input.get("Policies")
        && policies != "[]"
    {
        return Err(Error::unsupported("SSM parameter policies"));
    }
    let old = match load(db, ctx, name) {
        Ok(value) => Some(value),
        Err(error) if error.code == "ParameterNotFound" => None,
        Err(error) => return Err(error),
    };
    if old.is_some() && input["Overwrite"] != true {
        return Err(Error::new(
            "ParameterAlreadyExists",
            "The parameter already exists",
        ));
    }
    if old.is_some() && input.get("Tags").is_some() {
        return Err(invalid(
            "Use AddTagsToResource to tag an existing parameter",
        ));
    }
    let mut parameter=old.clone().unwrap_or_else(||json!({"Name":name,"ARN":format!("arn:{}:ssm:{}:{}:parameter/{}",ctx.partition(),ctx.region,ctx.account,bare),"Tags":[],"Tier":"Standard","DataType":"text","Policies":[]}));
    for field in [
        "Type",
        "Description",
        "AllowedPattern",
        "DataType",
        "KeyId",
    ] {
        if let Some(value) = input.get(field) {
            if !value.is_string() {
                return Err(invalid(format!("{field} must be a string")));
            }
            parameter[field] = value.clone();
        }
    }
    let value = required(input, "Value")?;
    parameter["Tier"] = json!(settings::tier(db, ctx, input, old.as_ref(), value.len())?);
    let kind = required(&parameter, "Type")?;
    if !matches!(kind, "String" | "StringList" | "SecureString") {
        return Err(invalid("Invalid parameter type"));
    }
    if old.as_ref().is_some_and(|old| old["Type"] != kind) {
        return Err(Error::unsupported("Changing a parameter type"));
    }
    if kind == "SecureString" && parameter["Tier"] == "Advanced" {
        return Err(Error::unsupported("Advanced SecureString parameters"));
    }
    if !matches!(
        parameter["DataType"].as_str(),
        Some("text" | "aws:ec2:image")
    ) {
        return Err(Error::unsupported("SSM parameter data type"));
    }
    if old
        .as_ref()
        .is_some_and(|old| old["DataType"] != parameter["DataType"])
    {
        return Err(invalid("The parameter data type cannot be changed"));
    }
    if parameter["DataType"] == "aws:ec2:image" {
        if kind != "String" {
            return Err(invalid(
                "The aws:ec2:image data type requires a String parameter",
            ));
        }
        if !defer_image_validation {
            #[cfg(feature = "ec2")]
            if !crate::ec2_catalog::image_available(db, ctx, required(input, "Value")?)? {
                return Err(invalid(
                    "The AMI does not exist or is not available in this account and region",
                ));
            }
            #[cfg(not(feature = "ec2"))]
            return Err(Error::unsupported(
                "SSM aws:ec2:image validation requires the EC2 module",
            ));
        }
    }
    if parameter["Description"]
        .as_str()
        .is_some_and(|value| value.len() > 1024)
    {
        return Err(invalid("Description exceeds 1024 bytes"));
    }
    if kind != "SecureString" && parameter.get("KeyId").is_some() {
        return Err(invalid("KeyId is only valid for SecureString"));
    }
    if value.contains("{{") || value.contains("}}") {
        return Err(invalid("Parameter references are not supported in values"));
    }
    if let Some(pattern) = parameter["AllowedPattern"]
        .as_str()
        .filter(|value| !value.is_empty())
    {
        if pattern.len() > 1024 {
            return Err(invalid("AllowedPattern exceeds 1024 bytes"));
        }
        let regex = regex::Regex::new(&format!("\\A(?:{pattern})\\z")).map_err(|_| {
            Error::new(
                "InvalidAllowedPatternException",
                "Invalid or unsupported regular expression",
            )
        })?;
        if !regex.is_match(value) {
            return Err(Error::new(
                "ParameterPatternMismatchException",
                "Value does not match AllowedPattern",
            ));
        }
    }
    let value = if kind == "StringList" {
        let values = value.split(',').map(str::trim).collect::<Vec<_>>();
        if values.iter().any(|value| value.is_empty()) {
            return Err(invalid("StringList cannot contain empty items"));
        }
        values.join(",")
    } else {
        value.into()
    };
    let number = old
        .as_ref()
        .and_then(|value| value["Version"].as_i64())
        .unwrap_or(0)
        + 1;
    parameter["Version"] = json!(number);
    parameter["LastModifiedDate"] = json!(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("system clock")
            .as_secs_f64()
    );
    parameter["LastModifiedUser"] = ctx
        .identity
        .as_ref()
        .map(|identity| identity["Arn"].clone())
        .unwrap_or_else(|| json!(format!("arn:{}:iam::{}:root", ctx.partition(), ctx.account)));
    if let Some(tags) = input.get("Tags") {
        parameter["Tags"] = tag_values(parse_tags(tags)?);
    }
    Ok((old, parameter, value))
}

fn commit_put(db: &Connection, ctx: &Context, parameter: &Value, value: &str) -> Result<Value, Error> {
    let name = required(parameter, "Name")?;
    let mut version = parameter.clone();
    version["Labels"] = json!([]);
    version["Value"] = json!(value);
    let history = versions(db, ctx, name)?;
    if history.len() >= 100 {
        let oldest = &history[0];
        if !oldest["Labels"].as_array().expect("labels").is_empty() {
            return Err(Error::new(
                "ParameterMaxVersionLimitExceeded",
                "Move labels from the oldest version before overwriting",
            ));
        }
        db.execute(
            "DELETE FROM ssm_versions WHERE account=?1 AND region=?2 AND name=?3 AND version=?4",
            params![ctx.account, ctx.region, name, oldest["Version"].as_i64()],
        )?;
    }
    save(db, ctx, parameter)?;
    save_version(db, ctx, &version)?;
    events::changed(db,ctx,if parameter["Version"]==1 {"Create"} else {"Update"},parameter)?;
    Ok(json!({"Version":parameter["Version"],"Tier":parameter["Tier"]}))
}

fn load(db: &Connection, ctx: &Context, name: &str) -> Result<Value, Error> {
    let value: Option<String> = db
        .query_row(
            "SELECT document FROM ssm_parameters WHERE account=?1 AND region=?2 AND name=?3",
            params![ctx.account, ctx.region, name],
            |row| row.get(0),
        )
        .optional()?;
    serde_json::from_str(
        &value.ok_or_else(|| Error::new("ParameterNotFound", "The parameter does not exist"))?,
    )
    .map_err(Into::into)
}
fn save(db: &Connection, ctx: &Context, value: &Value) -> Result<(), Error> {
    db.execute("INSERT INTO ssm_parameters(account,region,name,document) VALUES(?1,?2,?3,?4) ON CONFLICT(account,region,name) DO UPDATE SET document=excluded.document",params![ctx.account,ctx.region,required(value,"Name")?,value.to_string()])?;
    Ok(())
}
fn save_version(db: &Connection, ctx: &Context, value: &Value) -> Result<(), Error> {
    db.execute("INSERT INTO ssm_versions(account,region,name,version,document) VALUES(?1,?2,?3,?4,?5) ON CONFLICT(account,region,name,version) DO UPDATE SET document=excluded.document",params![ctx.account,ctx.region,required(value,"Name")?,value["Version"].as_i64(),value.to_string()])?;
    Ok(())
}
fn versions(db: &Connection, ctx: &Context, name: &str) -> Result<Vec<Value>, Error> {
    let mut statement=db.prepare("SELECT document FROM ssm_versions WHERE account=?1 AND region=?2 AND name=?3 ORDER BY version")?;
    let rows = statement
        .query_map(params![ctx.account, ctx.region, name], |row| {
            row.get::<_, String>(0)
        })?
        .collect::<Result<Vec<_>, _>>()?;
    rows.into_iter()
        .map(|row| serde_json::from_str(&row).map_err(Into::into))
        .collect()
}
fn selected(
    db: &Connection,
    ctx: &Context,
    requested: &str,
) -> Result<(Value, Option<String>), Error> {
    let prefix = format!(
        "arn:{}:ssm:{}:{}:parameter/",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    let public_prefix = format!("arn:{}:ssm:{}::parameter/", ctx.partition(), ctx.region);
    let name = if let Some(bare) = requested.strip_prefix(&public_prefix) {
        let (base, _) = bare.split_once(':').unwrap_or((bare, ""));
        if public::get(ctx, &format!("/{base}")).is_none() {
            return Err(Error::new(
                "ParameterNotFound",
                "The public parameter does not exist",
            ));
        }
        format!("/{bare}")
    } else if requested.starts_with("arn:") {
        let bare = requested.strip_prefix(&prefix).ok_or_else(|| {
            Error::new(
                "ParameterNotFound",
                "The parameter does not exist in this account and region",
            )
        })?;
        // The ARN omits a leading slash. Both API forms can name the same ARN.
        let (base, _) = bare.split_once(':').unwrap_or((bare, ""));
        if load(db, ctx, &format!("/{base}")).is_ok() {
            format!("/{bare}")
        } else {
            bare.into()
        }
    } else {
        requested.to_owned()
    };
    let (name, selector) = name
        .rsplit_once(':')
        .map(|(name, selector)| (name, Some(selector)))
        .unwrap_or((&name, None));
    let (parameter, history) = if let Some(parameter) = public::get(ctx, name) {
        (parameter.clone(), vec![parameter])
    } else {
        (load(db, ctx, name)?, versions(db, ctx, name)?)
    };
    let version = history
        .into_iter()
        .find(|value| {
            if let Some(selector) = selector {
                value["Version"]
                    .as_i64()
                    .is_some_and(|version| version.to_string() == selector)
                    || value["Labels"]
                        .as_array()
                        .is_some_and(|labels| labels.iter().any(|label| label == selector))
            } else {
                value["Version"] == parameter["Version"]
            }
        })
        .ok_or_else(|| {
            Error::new(
                "ParameterVersionNotFound",
                "Parameter version or label does not exist",
            )
        })?;
    Ok((version, selector.map(str::to_owned)))
}
fn read(
    db: &Connection,
    ctx: &Context,
    version: &Value,
    selector: Option<&str>,
    decrypt: bool,
    history: bool,
) -> Result<Value, Error> {
    let mut version = if version.get("Value").is_none() {
        selected(db, ctx, required(version, "Name")?)?.0
    } else {
        version.clone()
    };
    if version["Type"] == "SecureString" && decrypt {
        version["Value"] = json!(decrypt_value(db, ctx, &version)?);
    }
    let fields = if history {
        &[
            "Name",
            "Type",
            "Value",
            "Version",
            "LastModifiedDate",
            "LastModifiedUser",
            "Description",
            "AllowedPattern",
            "KeyId",
            "Labels",
            "Tier",
            "Policies",
            "DataType",
        ][..]
    } else {
        &[
            "Name",
            "Type",
            "Value",
            "Version",
            "LastModifiedDate",
            "ARN",
            "DataType",
        ][..]
    };
    version
        .as_object_mut()
        .expect("parameter")
        .retain(|key, _| fields.contains(&key.as_str()));
    if let Some(selector) = selector {
        version["Selector"] = json!(format!(":{selector}"));
    }
    Ok(version)
}
fn metadata(value: &Value) -> Value {
    let mut value = value.clone();
    value.as_object_mut().expect("parameter").retain(|key, _| {
        matches!(
            key.as_str(),
            "Name"
                | "Type"
                | "KeyId"
                | "LastModifiedDate"
                | "LastModifiedUser"
                | "Description"
                | "AllowedPattern"
                | "Version"
                | "Tier"
                | "Policies"
                | "DataType"
        )
    });
    value
}
#[cfg_attr(not(feature = "kms"), allow(unused_variables))]
fn encrypt(
    db: &Connection,
    ctx: &Context,
    parameter: &mut Value,
    value: &str,
) -> Result<String, Error> {
    if parameter["Type"] != "SecureString" {
        return Ok(value.into());
    }
    #[cfg(feature = "kms")]
    {
        let requested = parameter["KeyId"]
            .as_str()
            .unwrap_or("alias/aws/ssm")
            .to_owned();
        let result = crate::kms::parameter_key_operation(db, ctx, "Encrypt", &json!({
            "KeyId":requested,"Plaintext":STANDARD.encode(value.as_bytes()),
            "EncryptionContext":{"PARAMETER_ARN":parameter["ARN"]}
        })).map_err(key_error)?;
        parameter["KeyId"] = json!(requested);
        parameter["ResolvedKeyId"] = result["KeyId"].clone();
        Ok(required(&result, "CiphertextBlob")?.to_owned())
    }
    #[cfg(not(feature = "kms"))]
    Err(Error::unsupported("SecureString requires the kms feature"))
}
#[cfg_attr(not(feature = "kms"), allow(unused_variables))]
fn decrypt_value(db: &Connection, ctx: &Context, version: &Value) -> Result<String, Error> {
    #[cfg(feature = "kms")]
    {
        let result = crate::kms::parameter_key_operation(db, ctx, "Decrypt", &json!({
            "KeyId":required(version, "ResolvedKeyId")?,"CiphertextBlob":required(version, "Value")?,
            "EncryptionContext":{"PARAMETER_ARN":version["ARN"]}
        })).map_err(key_error)?;
        let plaintext = STANDARD.decode(required(&result, "Plaintext")?)
            .map_err(|_| Error::internal("Invalid KMS plaintext encoding"))?;
        String::from_utf8(plaintext).map_err(|_| Error::internal("Invalid parameter plaintext"))
    }
    #[cfg(not(feature = "kms"))]
    Err(Error::unsupported(
        "Decrypting this SecureString requires the kms feature",
    ))
}
#[cfg(any(feature = "kms", feature = "discovery"))]
fn key_error(error: Error) -> Error {
    if matches!(error.code.as_str(), "AccessDeniedException" | "InvalidClientTokenId" | "ExpiredToken") {
        error
    } else {
        Error::new("InvalidKeyId", error.message)
    }
}
fn matches_filter(parameter: &Value, filter: &Value, by_path: bool) -> Result<bool, Error> {
    let key = required(filter, "Key")?;
    let option =
        filter["Option"]
            .as_str()
            .unwrap_or(if key == "Path" { "OneLevel" } else { "Equals" });
    if by_path && !matches!(key, "Type" | "KeyId" | "Label") {
        return Err(Error::new(
            "InvalidFilterKey",
            "Unsupported path filter key",
        ));
    }
    let allowed = match key {
        "Name" => &["Equals", "BeginsWith", "Contains"][..],
        "Path" => &["OneLevel", "Recursive"][..],
        "Label" if by_path => &["Equals"][..],
        "Type" | "KeyId" | "Tier" | "DataType" => &["Equals", "BeginsWith"][..],
        _ if key.starts_with("tag:") && key.len() > 4 => &["Equals", "BeginsWith"][..],
        _ => {
            return Err(Error::new(
                "InvalidFilterKey",
                "Unsupported parameter filter key",
            ));
        }
    };
    if !allowed.contains(&option) {
        return Err(Error::new(
            "InvalidFilterOption",
            "Unsupported parameter filter option",
        ));
    }
    let values = filter
        .get("Values")
        .map(|value| {
            value
                .as_array()
                .ok_or_else(|| Error::new("InvalidFilterValue", "Filter values must be an array"))
        })
        .transpose()?;
    let values = values.map(Vec::as_slice).unwrap_or_default();
    if values.len() > 50 || (values.is_empty() && !key.starts_with("tag:")) {
        return Err(Error::new(
            "InvalidFilterValue",
            "Missing or too many filter values",
        ));
    }
    let expected = values
        .iter()
        .map(|value| {
            value
                .as_str()
                .ok_or_else(|| Error::new("InvalidFilterValue", "Filter values must be strings"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    if key == "Path" && expected.iter().any(|value| !value.starts_with('/')) {
        return Err(Error::new(
            "InvalidFilterValue",
            "Path filters require absolute paths",
        ));
    }
    let actual = if key == "Label" {
        parameter["Labels"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .collect::<Vec<_>>()
    } else if let Some(tag) = key.strip_prefix("tag:") {
        parameter["Tags"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|value| value["Key"] == tag)
            .filter_map(|value| value["Value"].as_str())
            .collect()
    } else {
        parameter[if key == "Path" { "Name" } else { key }]
            .as_str()
            .into_iter()
            .collect()
    };
    if expected.is_empty() {
        return Ok(!actual.is_empty());
    }
    Ok(actual.iter().any(|actual| {
        expected.iter().any(|expected| match option {
            "Equals" => actual == expected,
            "BeginsWith" => actual.starts_with(*expected),
            "Contains" => actual.contains(*expected),
            "OneLevel" | "Recursive" => actual
                .strip_prefix(&format!("{}/", expected.trim_end_matches('/')))
                .is_some_and(|tail| {
                    !tail.is_empty() && (option == "Recursive" || !tail.contains('/'))
                }),
            _ => false,
        })
    }))
}
fn page(
    ctx: &Context,
    action: &str,
    input: &Value,
    values: Vec<Value>,
    maximum: u64,
) -> Result<Value, Error> {
    let limit = input
        .get("MaxResults")
        .map(|value| {
            value
                .as_u64()
                .filter(|value| *value > 0 && *value <= maximum)
                .ok_or_else(|| invalid("Invalid MaxResults"))
        })
        .transpose()?
        .unwrap_or(maximum) as usize;
    let mut query = input.clone();
    let query = query
        .as_object_mut()
        .ok_or_else(|| invalid("Expected an object"))?;
    query.remove("NextToken");
    query.remove("MaxResults");
    let binding = json!({"Account":ctx.account,"Region":ctx.region,"Action":action,"Query":query});
    let offset = if let Some(token) = input.get("NextToken") {
        let invalid_token = || Error::new("InvalidNextToken", "Invalid pagination token");
        let bytes = STANDARD
            .decode(token.as_str().ok_or_else(invalid_token)?)
            .map_err(|_| invalid_token())?;
        let token: Value = serde_json::from_slice(&bytes).map_err(|_| invalid_token())?;
        if token["Binding"] != binding {
            return Err(invalid_token());
        }
        token["Offset"]
            .as_u64()
            .and_then(|value| usize::try_from(value).ok())
            .filter(|value| *value <= values.len())
            .ok_or_else(invalid_token)?
    } else {
        0
    };
    let end = offset.saturating_add(limit).min(values.len());
    let mut result = json!({"Parameters":values[offset..end]});
    if end < values.len() {
        result["NextToken"] = json!(STANDARD.encode(serde_json::to_vec(
            &json!({"Binding":binding,"Offset":end})
        )?));
    }
    Ok(result)
}
fn names(input: &Value, key: &str, max: usize) -> Result<BTreeSet<String>, Error> {
    let values = input[key]
        .as_array()
        .filter(|values| !values.is_empty() && values.len() <= max)
        .ok_or_else(|| invalid(format!("{key} must contain 1 to {max} entries")))?;
    values
        .iter()
        .map(|value| {
            value
                .as_str()
                .filter(|value| !value.is_empty())
                .map(str::to_owned)
                .ok_or_else(|| invalid(format!("Invalid {key} entry")))
        })
        .collect()
}
fn parse_tags(value: &Value) -> Result<BTreeMap<String, String>, Error> {
    let values = value
        .as_array()
        .filter(|values| values.len() <= 50)
        .ok_or_else(|| invalid("Tags must be an array of at most fifty tags"))?;
    let mut tags = BTreeMap::new();
    for value in values {
        let key = required(value, "Key")?;
        let value = value["Value"]
            .as_str()
            .ok_or_else(|| invalid("Tag Value must be a string"))?;
        if key.len() > 128
            || value.len() > 256
            || key.to_ascii_lowercase().starts_with("aws:")
            || tags.insert(key.into(), value.into()).is_some()
        {
            return Err(invalid("Invalid or duplicate tag"));
        }
    }
    Ok(tags)
}
fn tag_values(tags: BTreeMap<String, String>) -> Value {
    json!(
        tags.into_iter()
            .map(|(key, value)| json!({"Key":key,"Value":value}))
            .collect::<Vec<_>>()
    )
}
fn valid_label(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 100
        && !value.as_bytes()[0].is_ascii_digit()
        && !value.to_ascii_lowercase().starts_with("aws")
        && !value.to_ascii_lowercase().starts_with("ssm")
        && value
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"_.-".contains(&c))
}
fn required<'a>(input: &'a Value, key: &str) -> Result<&'a str, Error> {
    input[key]
        .as_str()
        .filter(|value| !value.is_empty())
        .ok_or_else(|| invalid(format!("Missing {key}")))
}
fn invalid(message: impl Into<String>) -> Error {
    Error::new("ValidationException", message)
}

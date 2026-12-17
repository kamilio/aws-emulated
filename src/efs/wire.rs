use super::*;
use axum::{
    body::Bytes,
    http::{HeaderMap, Method, Uri},
    response::{IntoResponse, Response},
};

pub fn is_request(uri: &Uri, headers: &HeaderMap) -> bool {
    let credential = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.split("Credential=").nth(1))
        .map(str::to_owned)
        .or_else(|| {
            url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
                .find(|(k, _)| k == "X-Amz-Credential")
                .map(|(_, v)| v.into_owned())
        });
    match credential.as_deref().and_then(|v| v.split('/').nth(3)) {
        Some(service) => service == "elasticfilesystem",
        None => uri.path().starts_with("/2015-02-01/"),
    }
}
fn request(method: &Method, uri: &Uri, body: &[u8]) -> Result<(&'static str, Value, u16), Error> {
    if body.len() > 1024 * 1024 {
        return Err(bad("Request exceeds 1 MiB."));
    }
    let mut input: Value = if body.is_empty() {
        json!({})
    } else {
        serde_json::from_slice(body).map_err(|_| bad("Invalid JSON request."))?
    };
    if !input.is_object() {
        return Err(bad("Request must be a JSON object."));
    }
    let path = percent_encoding::percent_decode_str(uri.path())
        .decode_utf8()
        .map_err(|_| bad("Invalid path encoding."))?;
    let parts: Vec<_> = path
        .strip_prefix("/2015-02-01/")
        .ok_or_else(|| Error::unsupported("EFS path"))?
        .split('/')
        .collect();
    let (action, field, id, status) = match (method.as_str(), parts.as_slice()) {
        ("GET",["account-preferences"]) => ("DescribeAccountPreferences",None,None,200),
        ("PUT",["account-preferences"]) => ("PutAccountPreferences",None,None,200),
        ("GET",["file-systems","replication-configurations"]) => ("DescribeReplicationConfigurations",None,None,200),
        ("POST",["file-systems",id,"replication-configuration"]) => ("CreateReplicationConfiguration",Some("SourceFileSystemId"),Some(*id),200),
        ("DELETE",["file-systems",id,"replication-configuration"]) => ("DeleteReplicationConfiguration",Some("SourceFileSystemId"),Some(*id),204),
        ("POST", ["file-systems"]) => ("CreateFileSystem", None, None, 201),
        ("GET", ["file-systems"]) => ("DescribeFileSystems", None, None, 200),
        ("PUT", ["file-systems", id]) => ("UpdateFileSystem", Some("FileSystemId"), Some(*id), 202),
        ("DELETE", ["file-systems", id]) => {
            ("DeleteFileSystem", Some("FileSystemId"), Some(*id), 204)
        }
        ("PUT", ["file-systems", id, "protection"]) => (
            "UpdateFileSystemProtection",
            Some("FileSystemId"),
            Some(*id),
            200,
        ),
        ("PUT", ["file-systems", id, "policy"]) => {
            ("PutFileSystemPolicy", Some("FileSystemId"), Some(*id), 200)
        }
        ("GET", ["file-systems", id, "policy"]) => (
            "DescribeFileSystemPolicy",
            Some("FileSystemId"),
            Some(*id),
            200,
        ),
        ("DELETE", ["file-systems", id, "policy"]) => (
            "DeleteFileSystemPolicy",
            Some("FileSystemId"),
            Some(*id),
            200,
        ),
        ("PUT", ["file-systems", id, "backup-policy"]) => {
            ("PutBackupPolicy", Some("FileSystemId"), Some(*id), 200)
        }
        ("GET", ["file-systems", id, "backup-policy"]) => {
            ("DescribeBackupPolicy", Some("FileSystemId"), Some(*id), 200)
        }
        ("PUT", ["file-systems", id, "lifecycle-configuration"]) => (
            "PutLifecycleConfiguration",
            Some("FileSystemId"),
            Some(*id),
            200,
        ),
        ("GET", ["file-systems", id, "lifecycle-configuration"]) => (
            "DescribeLifecycleConfiguration",
            Some("FileSystemId"),
            Some(*id),
            200,
        ),
        ("POST", ["create-tags", id]) => ("CreateTags", Some("FileSystemId"), Some(*id), 204),
        ("POST", ["delete-tags", id]) => ("DeleteTags", Some("FileSystemId"), Some(*id), 204),
        ("GET", ["tags", id] | ["tags", id, ""]) => {
            ("DescribeTags", Some("FileSystemId"), Some(*id), 200)
        }
        ("POST", ["resource-tags", id]) => ("TagResource", Some("ResourceId"), Some(*id), 200),
        ("DELETE", ["resource-tags", id]) => ("UntagResource", Some("ResourceId"), Some(*id), 200),
        ("GET", ["resource-tags", id]) => {
            ("ListTagsForResource", Some("ResourceId"), Some(*id), 200)
        }
        ("POST", ["mount-targets"]) => ("CreateMountTarget", None, None, 200),
        ("GET", ["mount-targets"]) => ("DescribeMountTargets", None, None, 200),
        ("DELETE", ["mount-targets", id]) => {
            ("DeleteMountTarget", Some("MountTargetId"), Some(*id), 204)
        }
        ("GET", ["mount-targets", id, "security-groups"]) => (
            "DescribeMountTargetSecurityGroups",
            Some("MountTargetId"),
            Some(*id),
            200,
        ),
        ("PUT", ["mount-targets", id, "security-groups"]) => (
            "ModifyMountTargetSecurityGroups",
            Some("MountTargetId"),
            Some(*id),
            204,
        ),
        ("POST", ["access-points"]) => ("CreateAccessPoint", None, None, 200),
        ("GET", ["access-points"]) => ("DescribeAccessPoints", None, None, 200),
        ("DELETE", ["access-points", id]) => {
            ("DeleteAccessPoint", Some("AccessPointId"), Some(*id), 204)
        }
        _ => return Err(Error::unsupported("EFS HTTP operation")),
    };
    let mut tag_keys = Vec::new();
    for (key, value) in url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes()) {
        match key.as_ref() {
            "deletionMode" => input["DeletionMode"]=json!(value),
            "tagKeys" => tag_keys.push(value.into_owned()),
            "MaxItems" | "MaxResults" => {
                input[key.as_ref()] = json!(
                    value
                        .parse::<i32>()
                        .map_err(|_| bad(format!("{key} must be an integer of at least 1.")))?
                );
            }
            "FileSystemId" | "CreationToken" | "MountTargetId" | "AccessPointId" | "NextToken"
            | "Marker" => {
                input[key.as_ref()] = json!(value);
            }
            _ => {}
        }
    }
    if action == "UntagResource" {
        input["TagKeys"] = json!(tag_keys);
    }
    if let (Some(field), Some(id)) = (field, id) {
        input[field] = json!(id);
    }
    Ok((action, input, status))
}
pub fn http(
    store: &Store,
    ctx: &Context,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    body: Bytes,
) -> Response {
    let result = (|| {
        let mut ctx = ctx.clone();
        ctx.resolve_credentials(store, headers, uri)?;
        let (action, input, status) = request(method, uri, &body)?;
        let result = handle(store, &ctx, action, &input);
        #[cfg(feature = "discovery")]
        if let Err(error) = crate::cloudtrail_capture::management(
            store,
            &ctx,
            "elasticfilesystem",
            action,
            result.as_ref().err(),
        ) {
            tracing::error!(%error,"CloudTrail EFS capture failed");
        }
        Ok::<_, Error>((result?, status))
    })();
    let mut response = match result {
        Ok((value, status)) => {
            let status = StatusCode::from_u16(status).unwrap();
            if status == StatusCode::NO_CONTENT {
                status.into_response()
            } else {
                (status, axum::Json(value)).into_response()
            }
        }
        Err(error) => {
            let mut body = error.details;
            body.insert("ErrorCode".into(), json!(error.code));
            body.insert("Message".into(), json!(error.message));
            (
                error.status,
                [("x-amzn-errortype", error.code)],
                axum::Json(body),
            )
                .into_response()
        }
    };
    response.headers_mut().insert(
        "x-amzn-requestid",
        crate::request_metadata::id().parse().unwrap(),
    );
    response
}
/// Embed EFS without the CLI, EC2 or a container runtime.
pub fn router(
    data: impl AsRef<std::path::Path>,
) -> Result<axum::Router, Box<dyn std::error::Error>> {
    use axum::extract::{DefaultBodyLimit, State};
    use std::sync::Arc;
    let store = Arc::new(Store::open(data.as_ref())?);
    Ok(axum::Router::new()
        .fallback(
            |State(store): State<Arc<Store>>,
             method: Method,
             uri: Uri,
             headers: HeaderMap,
             body: Bytes| async move {
                let ctx = Context::from_request(&headers, &uri, "");
                http(&store, &ctx, &method, &uri, &headers, body)
            },
        )
        .layer(DefaultBodyLimit::max(1024 * 1024))
        .with_state(store))
}

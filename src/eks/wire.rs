use super::*;
use axum::{
    body::Bytes,
    http::{HeaderMap, Method, Uri},
    response::{IntoResponse, Response},
};

pub fn is_request(uri: &Uri, headers: &HeaderMap) -> bool {
    uri.path().starts_with("/_aws/eks/")
        || headers
            .get("authorization")
            .and_then(|h| h.to_str().ok())
            .is_some_and(|s| s.contains("/eks/aws4_request"))
}
pub async fn http(
    runtime: &Clusters,
    ctx: &Context,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    body: Bytes,
) -> Response {
    if method == Method::POST
        && let Some((id, secret)) = uri
            .path()
            .strip_prefix("/_aws/eks/auth/")
            .and_then(|s| s.split_once('/'))
    {
        let result = match serde_json::from_slice::<Value>(&body) {
            Ok(input) => auth::review(runtime, &ctx.endpoint, id, secret, &input).await,
            Err(_) => Err(invalid("Invalid JSON TokenReview")),
        };
        return match result {
            Ok(value) => axum::Json(value).into_response(),
            Err(error) => error.json_response(),
        };
    }
    let mut ctx = ctx.clone();
    #[cfg(feature = "discovery")]
    let resolved = ctx
        .resolve_credentials_discovered(&runtime.store, runtime.services.as_ref(), headers, uri)
        .await;
    #[cfg(not(feature = "discovery"))]
    let resolved = ctx.resolve_credentials(&runtime.store, headers, uri);
    if let Err(error) = resolved {
        return error.json_response();
    }
    match request(runtime, &ctx, method, uri, &body).await {
        Ok(value) => axum::Json(value).into_response(),
        Err(error) => error.json_response(),
    }
}
async fn request(
    runtime: &Clusters,
    ctx: &Context,
    method: &Method,
    uri: &Uri,
    body: &[u8],
) -> Result<Value, Error> {
    let mut input: Value = if body.is_empty() {
        json!({})
    } else {
        serde_json::from_slice(body).map_err(|_| invalid("Invalid JSON body"))?
    };
    if !input.is_object() {
        return Err(invalid("Expected a JSON object"));
    }
    let path = uri
        .path()
        .trim_matches('/')
        .split('/')
        .map(|s| {
            percent_encoding::percent_decode_str(s)
                .decode_utf8()
                .map(|s| s.into_owned())
                .map_err(|_| invalid("Invalid URL encoding"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let path: Vec<&str> = path.iter().map(String::as_str).collect();
    for (k, v) in url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes()) {
        match k.as_ref() {
            "maxResults" => {
                input["maxResults"] = json!(
                    v.parse::<u64>()
                        .map_err(|_| invalid("Invalid maxResults"))?
                )
            }
            "nextToken" | "associatedPolicyArn" | "nodegroupName" => input[k.as_ref()] = json!(v),
            "tagKeys" | "include" => {
                if input.get(k.as_ref()).is_none() {
                    input[k.as_ref()] = json!([]);
                }
                input[k.as_ref()]
                    .as_array_mut()
                    .ok_or_else(|| invalid("Expected array"))?
                    .push(json!(v));
            }
            _ => return Err(Error::unsupported(&format!("EKS query parameter {k}"))),
        }
    }
    let action = match (method.as_str(), path.as_slice()) {
        ("GET", ["access-policies"]) => "ListAccessPolicies",
        ("GET" | "POST", ["clusters", name, "access-entries"]) => {
            input["clusterName"] = json!(name);
            if method == Method::GET {
                "ListAccessEntries"
            } else {
                "CreateAccessEntry"
            }
        }
        ("GET" | "POST" | "DELETE", ["clusters", name, "access-entries", arn]) => {
            input["clusterName"] = json!(name);
            input["principalArn"] = json!(arn);
            match method.as_str() {
                "GET" => "DescribeAccessEntry",
                "POST" => "UpdateAccessEntry",
                _ => "DeleteAccessEntry",
            }
        }
        ("GET" | "POST", ["clusters", name, "access-entries", arn, "access-policies"]) => {
            input["clusterName"] = json!(name);
            input["principalArn"] = json!(arn);
            if method == Method::GET {
                "ListAssociatedAccessPolicies"
            } else {
                "AssociateAccessPolicy"
            }
        }
        (
            "DELETE",
            [
                "clusters",
                name,
                "access-entries",
                arn,
                "access-policies",
                policy,
            ],
        ) => {
            input["clusterName"] = json!(name);
            input["principalArn"] = json!(arn);
            input["policyArn"] = json!(policy);
            "DisassociateAccessPolicy"
        }
        ("GET" | "POST", ["clusters", name, "fargate-profiles"]) => {
            input["clusterName"] = json!(name);
            if method == Method::GET { "ListFargateProfiles" } else { "CreateFargateProfile" }
        }
        ("GET" | "DELETE", ["clusters", name, "fargate-profiles", profile]) => {
            input["clusterName"] = json!(name);
            input["fargateProfileName"] = json!(profile);
            if method == Method::GET { "DescribeFargateProfile" } else { "DeleteFargateProfile" }
        }
        ("GET" | "POST", ["clusters", name, "node-groups"]) => {
            input["clusterName"] = json!(name);
            if method == Method::GET {
                "ListNodegroups"
            } else {
                "CreateNodegroup"
            }
        }
        ("GET" | "DELETE", ["clusters", name, "node-groups", group]) => {
            input["clusterName"] = json!(name);
            input["nodegroupName"] = json!(group);
            if method == Method::GET {
                "DescribeNodegroup"
            } else {
                "DeleteNodegroup"
            }
        }
        (
            "POST",
            [
                "clusters",
                name,
                "node-groups",
                group,
                "update-config" | "update-version",
            ],
        ) => {
            input["clusterName"] = json!(name);
            input["nodegroupName"] = json!(group);
            if path.last() == Some(&"update-config") {
                "UpdateNodegroupConfig"
            } else {
                "UpdateNodegroupVersion"
            }
        }
        ("GET", ["clusters", name, "updates"]) => {
            input["name"] = json!(name);
            "ListUpdates"
        }
        ("POST", ["clusters"]) => "CreateCluster",
        ("GET", ["clusters"]) => "ListClusters",
        ("GET", ["clusters", name]) => {
            input["name"] = json!(name);
            "DescribeCluster"
        }
        ("DELETE", ["clusters", name]) => {
            input["name"] = json!(name);
            "DeleteCluster"
        }
        ("POST", ["clusters", name, "update-config"]) => {
            input["name"] = json!(name);
            "UpdateClusterConfig"
        }
        ("GET", ["clusters", name, "updates", id]) => {
            input["name"] = json!(name);
            input["updateId"] = json!(id);
            "DescribeUpdate"
        }
        ("GET" | "POST" | "DELETE", ["tags", arn]) => {
            input["resourceArn"] = json!(arn);
            match method.as_str() {
                "GET" => "ListTagsForResource",
                "POST" => "TagResource",
                _ => "UntagResource",
            }
        }
        ("GET", ["_aws", "eks", "clusters", name, "kubeconfig"]) => {
            return runtime.kubeconfig(ctx, name);
        }
        _ => return Err(Error::unsupported(&format!("EKS {method} {}", uri.path()))),
    };
    #[cfg(feature = "discovery")]
    {
        handle_discovered(
            &runtime.store,
            ctx,
            action,
            &input,
            runtime.services.as_ref(),
        )
        .await
    }
    #[cfg(not(feature = "discovery"))]
    {
        handle(&runtime.store, ctx, action, &input)
    }
}

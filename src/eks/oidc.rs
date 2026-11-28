use super::*;

/// Publish only the standard public discovery endpoints; pod APIs still require authentication.
pub(super) async fn publish(client: &reqwest::Client, endpoint: &str) -> Result<Value, Error> {
    let binding = json!({
        "apiVersion":"rbac.authorization.k8s.io/v1","kind":"ClusterRoleBinding",
        "metadata":{"name":"aws-emulated-oidc-discovery"},
        "roleRef":{"apiGroup":"rbac.authorization.k8s.io","kind":"ClusterRole","name":"system:service-account-issuer-discovery"},
        "subjects":[{"apiGroup":"rbac.authorization.k8s.io","kind":"Group","name":"system:unauthenticated"}]
    });
    let response = client.patch(format!("{endpoint}/apis/rbac.authorization.k8s.io/v1/clusterrolebindings/aws-emulated-oidc-discovery"))
        .query(&[("fieldManager", "aws-emulated-eks"), ("force", "true")])
        .header("Content-Type", "application/apply-patch+yaml")
        .json(&binding).send().await.map_err(|e| Error::internal(e.to_string()))?;
    if !response.status().is_success() {
        return Err(Error::internal(format!(
            "Cannot publish EKS OIDC discovery: {}",
            response.status()
        )));
    }
    let discovery: Value = client
        .get(format!("{endpoint}/.well-known/openid-configuration"))
        .send()
        .await
        .and_then(reqwest::Response::error_for_status)
        .map_err(|e| Error::internal(e.to_string()))?
        .json()
        .await
        .map_err(|e| Error::internal(e.to_string()))?;
    if discovery["issuer"] != endpoint
        || discovery["jwks_uri"] != format!("{endpoint}/openid/v1/jwks")
    {
        return Err(Error::internal(
            "Kubernetes OIDC issuer does not match the cluster endpoint",
        ));
    }
    let keys: Value = client
        .get(format!("{endpoint}/openid/v1/jwks"))
        .send()
        .await
        .and_then(reqwest::Response::error_for_status)
        .map_err(|e| Error::internal(e.to_string()))?
        .json()
        .await
        .map_err(|e| Error::internal(e.to_string()))?;
    if keys["keys"].as_array().is_none_or(|keys| keys.is_empty()) {
        return Err(Error::internal("Kubernetes OIDC signing keys are missing"));
    }
    Ok(keys)
}

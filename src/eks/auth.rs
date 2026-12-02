use super::*;
use crate::eks_identity::denied;
pub(super) use crate::eks_identity::principal;

pub(super) async fn review(
    runtime: &Clusters,
    endpoint: &str,
    id: &str,
    secret: &str,
    input: &Value,
) -> Result<Value, Error> {
    let authorization =
        input["kind"] == "SubjectAccessReview" && input["apiVersion"] == "authorization.k8s.io/v1";
    if !authorization
        && (input["kind"] != "TokenReview" || input["apiVersion"] != "authentication.k8s.io/v1")
    {
        return Err(invalid("Expected v1 TokenReview or SubjectAccessReview"));
    }
    let row:Option<(String,String,String,String)> = runtime.store.lock()?.query_row("SELECT account,region,document,internal FROM eks_clusters WHERE json_extract(internal,'$.id')=?1",[id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).optional()?;
    let (account, region, doc, internal) = row.ok_or_else(missing)?;
    let doc: Value = serde_json::from_str(&doc)?;
    let internal: Value = serde_json::from_str(&internal)?;
    if required(&internal, "authSecret")? != secret {
        return Err(denied());
    }
    let mut result = if authorization {
        json!({"apiVersion":"authorization.k8s.io/v1","kind":"SubjectAccessReview","status":{"allowed":false}})
    } else {
        json!({"apiVersion":"authentication.k8s.io/v1","kind":"TokenReview","status":{"authenticated":false}})
    };
    if !matches!(doc["status"].as_str(), Some("ACTIVE" | "CREATING")) {
        return Ok(result);
    }
    let ctx = Context {
        account,
        region,
        endpoint: endpoint.into(),
        identity: None,
        access_key: String::new(),
    };
    if authorization {
        result["status"]["allowed"] = json!(access::authorize(
            &*runtime.store.lock()?,
            &ctx,
            &doc,
            input
        )?);
        return Ok(result);
    }
    let identity = match crate::eks_identity::verify(
        &runtime.store,
        &ctx,
        required(&doc, "name")?,
        required(&input["spec"], "token")?,
        #[cfg(feature = "discovery")]
        runtime.services.as_ref(),
    )
    .await
    {
        Ok(value) => value,
        Err(_) => return Ok(result),
    };
    let api_user = if access::mode(&doc) != "CONFIG_MAP" {
        access::user(
            &*runtime.store.lock()?,
            &ctx,
            required(&doc, "name")?,
            &identity,
        )?
    } else {
        None
    };
    let user = if let Some(user) = api_user {
        Some(user)
    } else if access::mode(&doc) == "CONFIG_MAP"
        && internal["creator"]["arn"] == identity["arn"]
        && internal["creator"]["id"] == identity["id"]
        && doc["accessConfig"]["bootstrapClusterCreatorAdminPermissions"] == true
    {
        Some(
            json!({"username":identity["userArn"],"uid":identity["id"],"groups":["system:masters"]}),
        )
    } else if access::mode(&doc) != "API" {
        mapping(&internal, &identity).await?
    } else {
        None
    };
    if let Some(user) = user.filter(|v| !v.is_null()) {
        result["status"] = json!({"authenticated":true,"user":user});
        if let Some(audiences) = input["spec"].get("audiences") {
            strings(audiences, 0, 100)?;
            result["status"]["audiences"] = audiences.clone();
        }
    }
    Ok(result)
}
async fn mapping(internal: &Value, identity: &Value) -> Result<Option<Value>, Error> {
    let config = &internal["kubeconfig"];
    if !config.is_object() {
        return Ok(None);
    }
    let client = runtime::client(config)?;
    let server = required(&config["clusters"][0]["cluster"], "server")?;
    let response = client
        .get(format!(
            "{server}/api/v1/namespaces/kube-system/configmaps/aws-auth"
        ))
        .send()
        .await
        .map_err(|_| denied())?;
    if response.status() == reqwest::StatusCode::NOT_FOUND {
        return Ok(None);
    }
    if !response.status().is_success() {
        return Err(denied());
    }
    let value: Value = response.json().await.map_err(|_| denied())?;
    for (field, arn_key) in [("mapRoles", "rolearn"), ("mapUsers", "userarn")] {
        let Some(yaml) = value["data"][field].as_str() else {
            continue;
        };
        let rows: Value = serde_yaml_ng::from_str(yaml).map_err(|_| denied())?;
        for row in rows.as_array().ok_or_else(denied)? {
            if row[arn_key] != identity["arn"] {
                continue;
            }
            let expand = |text: &str| -> Result<String, Error> {
                let value = text
                    .replace(
                        "{{AccountID}}",
                        identity["account"].as_str().ok_or_else(denied)?,
                    )
                    .replace(
                        "{{SessionNameRaw}}",
                        identity["sessionName"].as_str().ok_or_else(denied)?,
                    )
                    .replace(
                        "{{SessionName}}",
                        &identity["sessionName"]
                            .as_str()
                            .ok_or_else(denied)?
                            .replace('@', "-"),
                    )
                    .replace(
                        "{{AccessKeyID}}",
                        identity["accessKeyId"].as_str().ok_or_else(denied)?,
                    );
                if value.is_empty() || value.contains("{{") {
                    return Err(denied());
                }
                Ok(value)
            };
            let groups = row.get("groups").cloned().unwrap_or(json!([]));
            let groups = strings(&groups, 0, 100)?
                .into_iter()
                .map(expand)
                .collect::<Result<Vec<_>, _>>()?;
            return Ok(Some(
                json!({"username":expand(required(row,"username")?)?,"uid":identity["id"],"groups":groups}),
            ));
        }
    }
    if let Some(yaml) = value["data"]["mapAccounts"].as_str() {
        let accounts: Value = serde_yaml_ng::from_str(yaml).map_err(|_| denied())?;
        if strings(&accounts, 0, 1000)?.contains(&identity["account"].as_str().ok_or_else(denied)?)
        {
            return Ok(Some(
                json!({"username":identity["userArn"],"uid":identity["id"],"groups":[]}),
            ));
        }
    }
    Ok(None)
}

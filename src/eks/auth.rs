use super::*;
use axum::http::{HeaderMap, Uri};
use hmac::{Hmac, Mac};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

fn denied() -> Error {
    let mut error = Error::new("AccessDeniedException", "Invalid EKS authentication token");
    error.status = axum::http::StatusCode::UNAUTHORIZED;
    error
}
fn credential(db: &Connection, key: &str) -> Result<Option<Value>, Error> {
    let exists: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='local_credentials')",[],|r|r.get(0))?;
    if !exists {
        return Ok(None);
    }
    let value: Option<String> = db
        .query_row(
            "SELECT document FROM local_credentials WHERE id=?1",
            [key],
            |r| r.get(0),
        )
        .optional()?;
    value
        .map(|s| serde_json::from_str(&s).map_err(Into::into))
        .transpose()
}
/// Resolve stable user/role identity, including role paths and role recreation.
pub(super) fn principal(db: &Connection, ctx: &Context) -> Result<Value, Error> {
    let root = format!("arn:{}:iam::{}:root", ctx.partition(), ctx.account);
    let value = credential(db, &ctx.access_key)?;
    let identity = ctx.identity.as_ref();
    let user_arn = identity.and_then(|v| v["Arn"].as_str()).unwrap_or(&root);
    let user_id = identity
        .and_then(|v| v["UserId"].as_str())
        .unwrap_or(&ctx.account);
    let role = value.as_ref().and_then(|v| v["RoleArn"].as_str());
    let id = if role.is_some() {
        user_id.split(':').next().unwrap_or(user_id)
    } else {
        user_id
    };
    Ok(
        json!({"arn":role.unwrap_or(user_arn),"id":id,"userArn":user_arn,"sessionName":if role.is_some() {user_arn.rsplit('/').next().unwrap_or_default()} else {""},"account":ctx.account,"accessKeyId":ctx.access_key}),
    )
}
fn encode(value: &str) -> String {
    value
        .bytes()
        .map(|b| {
            if b.is_ascii_alphanumeric() || b"-_.~".contains(&b) {
                (b as char).to_string()
            } else {
                format!("%{b:02X}")
            }
        })
        .collect()
}
/// Verify the signed STS request locally. No URL supplied by a token is fetched.
fn verify(store: &Store, ctx: &Context, cluster: &str, token: &str) -> Result<Value, Error> {
    if token.len() > 4096 {
        return Err(denied());
    }
    let raw = URL_SAFE_NO_PAD
        .decode(token.strip_prefix("k8s-aws-v1.").ok_or_else(denied)?)
        .map_err(|_| denied())?;
    let raw = std::str::from_utf8(&raw).map_err(|_| denied())?;
    let url = url::Url::parse(raw).map_err(|_| denied())?;
    if url.path() != "/"
        || url.fragment().is_some()
        || !url.username().is_empty()
        || url.password().is_some()
    {
        return Err(denied());
    }
    let mut fields = BTreeMap::new();
    let mut query = BTreeMap::new();
    for (k, v) in url.query_pairs() {
        let key = k.to_ascii_lowercase();
        if ![
            "action",
            "version",
            "x-amz-algorithm",
            "x-amz-credential",
            "x-amz-date",
            "x-amz-expires",
            "x-amz-signedheaders",
            "x-amz-security-token",
            "x-amz-signature",
        ]
        .contains(&key.as_str())
            || fields.insert(key, v.to_string()).is_some()
        {
            return Err(denied());
        }
        query.insert(encode(&k), encode(&v));
    }
    let field = |key| fields.get(key).map(String::as_str).ok_or_else(denied);
    if field("action")? != "GetCallerIdentity"
        || field("version")? != "2011-06-15"
        || field("x-amz-algorithm")? != "AWS4-HMAC-SHA256"
        || field("x-amz-signedheaders")? != "host;x-k8s-aws-id"
    {
        return Err(denied());
    }
    let scope: Vec<_> = field("x-amz-credential")?.split('/').collect();
    let date = field("x-amz-date")?;
    if scope.len() != 5
        || scope[3] != "sts"
        || scope[4] != "aws4_request"
        || date.len() != 16
        || !date.is_ascii()
        || scope[1] != &date[..8]
    {
        return Err(denied());
    }
    let region = scope[2];
    let mut signed_ctx = ctx.clone();
    signed_ctx.region = region.into();
    if signed_ctx.partition() != ctx.partition() {
        return Err(denied());
    }
    let host = url.host_str().ok_or_else(denied)?;
    let suffix = if ctx.partition() == "aws-cn" {
        "amazonaws.com.cn"
    } else {
        "amazonaws.com"
    };
    let dual = if ctx.partition() == "aws-cn" {
        "api.amazonwebservices.com.cn"
    } else {
        "api.aws"
    };
    let aws_host = [
        format!("sts.{region}.{suffix}"),
        format!("sts-fips.{region}.{suffix}"),
        format!("sts.{region}.{dual}"),
        format!("sts-fips.{region}.{dual}"),
    ]
    .contains(&host.to_owned())
        || (ctx.partition() == "aws" && region == "us-east-1" && host == "sts.amazonaws.com");
    let local = url::Url::parse(&ctx.endpoint).map_err(|_| denied())?;
    if !(url.origin() == local.origin()
        || (url.scheme() == "https" && url.port().is_none() && aws_host))
    {
        return Err(denied());
    }
    let expires = field("x-amz-expires")?
        .parse::<i64>()
        .map_err(|_| denied())?;
    let signed = chrono::NaiveDateTime::parse_from_str(date, "%Y%m%dT%H%M%SZ")
        .map_err(|_| denied())?
        .and_utc()
        .timestamp();
    let age = chrono::Utc::now().timestamp() - signed;
    // Like aws-iam-authenticator, STS tokens last 15 minutes even when the
    // signer requested a shorter X-Amz-Expires (AWS CLI/Terraform use 60).
    if !(0..=900).contains(&expires) || !(-300..900).contains(&age) {
        return Err(denied());
    }
    let key = scope[0];
    let stored = credential(&*store.lock()?, key)?;
    let secret = if let Some(value) = &stored {
        if value["Status"] != "Active"
            || value["Partition"].as_str() != Some(ctx.partition())
            || value["SessionToken"].as_str()
                != fields.get("x-amz-security-token").map(String::as_str)
            || value["Expiration"]
                .as_f64()
                .is_some_and(|time| time <= now())
        {
            return Err(denied());
        }
        value["SecretAccessKey"].as_str().ok_or_else(denied)?
    } else if (key == "test" || (key.len() == 12 && key.bytes().all(|b| b.is_ascii_digit())))
        && !fields.contains_key("x-amz-security-token")
    {
        "test"
    } else {
        return Err(denied());
    };
    let host = &url[url::Position::BeforeHost..url::Position::AfterPort];
    let canonical_query = query
        .iter()
        .filter(|(key, _)| !key.eq_ignore_ascii_case("x-amz-signature"))
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("&");
    let canonical = format!(
        "GET\n/\n{canonical_query}\nhost:{host}\nx-k8s-aws-id:{cluster}\n\nhost;x-k8s-aws-id\n{:x}",
        Sha256::digest(b"")
    );
    let scope = scope[1..].join("/");
    let to_sign = format!(
        "AWS4-HMAC-SHA256\n{date}\n{scope}\n{:x}",
        Sha256::digest(canonical.as_bytes())
    );
    let mut signing = format!("AWS4{secret}").into_bytes();
    for part in scope.split('/') {
        let mut mac = Hmac::<Sha256>::new_from_slice(&signing).expect("HMAC key");
        mac.update(part.as_bytes());
        signing = mac.finalize().into_bytes().to_vec();
    }
    let signature = field("x-amz-signature")?;
    if signature.len() != 64 || !signature.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(denied());
    }
    let signature = (0..64)
        .step_by(2)
        .map(|i| u8::from_str_radix(&signature[i..i + 2], 16).expect("hex"))
        .collect::<Vec<_>>();
    let mut mac = Hmac::<Sha256>::new_from_slice(&signing).expect("HMAC key");
    mac.update(to_sign.as_bytes());
    mac.verify_slice(&signature).map_err(|_| denied())?;
    // Resolve the verified credential, preserving canonical query spelling for
    // Context's local session validation and usage tracking.
    let mut request = format!("/?X-Amz-Credential={}", encode(field("x-amz-credential")?));
    if let Some(token) = fields.get("x-amz-security-token") {
        request += &format!("&X-Amz-Security-Token={}", encode(token));
    }
    let uri: Uri = request.parse().map_err(|_| denied())?;
    let headers = HeaderMap::new();
    let mut caller = Context::from_request(&headers, &uri, &ctx.endpoint);
    caller
        .resolve_credentials(store, &headers, &uri)
        .map_err(|_| denied())?;
    principal(&*store.lock()?, &caller)
}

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
    let identity = match verify(
        &runtime.store,
        &ctx,
        required(&doc, "name")?,
        required(&input["spec"], "token")?,
    ) {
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

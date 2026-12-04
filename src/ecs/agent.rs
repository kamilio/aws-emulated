//! Task-scoped ECS agent API. The opaque URL identifies one task, like metadata URLs.
use super::*;
use axum::{
    http::{Method, StatusCode, Uri},
    response::{IntoResponse, Response},
};
use runtime::Tasks;

impl Tasks {
    pub fn agent_request(&self, method: &Method, uri: &Uri, body: &[u8]) -> Option<Response> {
        let token = uri
            .path()
            .strip_prefix("/api/")?
            .strip_suffix("/task-protection/v1/state")?;
        let result = self.task_protection(method, token, body);
        Some(match result {
            Ok(value) => ([("cache-control", "no-store")], axum::Json(value)).into_response(),
            Err(error) => (
                error.status,
                [("cache-control", "no-store")],
                axum::Json(json!({"error":{"Code":error.code,"Message":error.message}})),
            )
                .into_response(),
        })
    }

    fn task_protection(&self, method: &Method, token: &str, body: &[u8]) -> Result<Value, Error> {
        let missing = || {
            let mut error = Error::new("AccessDenied", "Task protection is unavailable");
            error.status = StatusCode::FORBIDDEN;
            error
        };
        if token.len() != 64 || !token.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(missing());
        }
        let mut db = self.store.lock()?;
        let tx = db.transaction()?;
        let row: Option<(String, String, String)> = tx.query_row(
            "SELECT account,region,document FROM ecs_tasks WHERE json_extract(internal,'$.agentToken')=?1",
            [token], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        ).optional()?;
        let (account, region, document) = row.ok_or_else(missing)?;
        let task: Value = serde_json::from_str(&document)?;
        if task["lastStatus"] == "STOPPED" {
            return Err(missing());
        }
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        let mut input = json!({"cluster":task["clusterArn"],"tasks":[task["taskArn"]]});
        let action = if method == Method::PUT {
            if body.len() > 1024 {
                return Err(invalid("Task protection body exceeds 1 KiB"));
            }
            let value: Value = serde_json::from_slice(body)
                .map_err(|_| invalid("Invalid task protection JSON"))?;
            let fields = value
                .as_object()
                .ok_or_else(|| invalid("Expected task protection object"))?;
            if fields
                .keys()
                .any(|key| !matches!(key.as_str(), "ProtectionEnabled" | "ExpiresInMinutes"))
            {
                return Err(invalid("Unknown task protection field"));
            }
            input["protectionEnabled"] = value["ProtectionEnabled"].clone();
            if let Some(minutes) = value.get("ExpiresInMinutes") {
                input["expiresInMinutes"] = minutes.clone();
            }
            "UpdateTaskProtection"
        } else if method == Method::GET {
            "GetTaskProtection"
        } else {
            let mut error = invalid("Task protection requests require GET or PUT");
            error.status = StatusCode::METHOD_NOT_ALLOWED;
            return Err(error);
        };
        let result = protection::handle(&tx, &ctx, action, &input)?;
        if let Some(failure) = result["failures"].as_array().and_then(|v| v.first()) {
            return Err(Error::new(
                failure["reason"].as_str().unwrap_or("TASK_NOT_VALID"),
                "Only ECS service tasks support protection",
            ));
        }
        let protected = &result["protectedTasks"][0];
        let mut output = json!({"TaskArn":protected["taskArn"],"ProtectionEnabled":protected["protectionEnabled"]});
        if let Some(expiry) = protected["expirationDate"].as_f64() {
            output["ExpirationDate"] = json!(
                chrono::DateTime::from_timestamp_millis((expiry * 1000.0) as i64)
                    .ok_or_else(|| Error::internal("Invalid task protection expiration"))?
                    .to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
            );
        }
        tx.commit()?;
        Ok(json!({"protection":output}))
    }
}

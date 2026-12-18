use super::*;
use axum::{
    http::{HeaderMap, Method, Uri},
    response::{IntoResponse, Response},
};

/// Open only the ElastiCache Query endpoint as an Axum router.
pub fn router(
    data: impl AsRef<std::path::Path>,
) -> Result<axum::Router, Box<dyn std::error::Error>> {
    use axum::{body::Bytes, extract::State};
    let store = std::sync::Arc::new(Store::open(data.as_ref())?);
    Ok(axum::Router::new()
        .fallback(
            |State(store): State<std::sync::Arc<Store>>,
             method: Method,
             uri: Uri,
             headers: HeaderMap,
             body: Bytes| async move {
                let encoded = if method == Method::GET {
                    uri.query().unwrap_or_default().as_bytes()
                } else {
                    &body
                };
                let fields: BTreeMap<String, String> =
                    url::form_urlencoded::parse(encoded).into_owned().collect();
                let action = fields.get("Action").map(String::as_str).unwrap_or_default();
                let result = (|| {
                    if !matches!(method, Method::GET | Method::POST) {
                        return Err(Error::unsupported("ElastiCache HTTP method"));
                    }
                    let mut ctx = Context::from_request(&headers, &uri, "");
                    ctx.resolve_credentials(&store, &headers, &uri)?;
                    handle(&store, &ctx, action, &serde_json::to_value(&fields)?)
                })();
                respond(action, result)
            },
        )
        .with_state(store))
}

/// Serialize the ElastiCache Query response with its modeled list member names.
pub fn respond(action: &str, result: Result<Value, Error>) -> Response {
    let id = crate::request_metadata::id();
    let namespace = "http://elasticache.amazonaws.com/doc/2015-02-02/";
    let (status, xml) = match result {
        Ok(body) => {
            let mut xml = format!("<{action}Response xmlns=\"{namespace}\"><{action}Result>");
            if let Some(map) = body.as_object() {
                for (key, value) in map {
                    write(&mut xml, key, value);
                }
            }
            xml.push_str(&format!("</{action}Result><ResponseMetadata><RequestId>{id}</RequestId></ResponseMetadata></{action}Response>"));
            (StatusCode::OK, xml)
        }
        Err(error) => (
            error.status,
            format!(
                "<ErrorResponse xmlns=\"{namespace}\"><Error><Type>{}</Type><Code>{}</Code><Message>{}</Message></Error><RequestId>{id}</RequestId></ErrorResponse>",
                if error.status.is_server_error() {
                    "Receiver"
                } else {
                    "Sender"
                },
                escape(&error.code),
                escape(&error.message)
            ),
        ),
    };
    (
        status,
        [
            ("content-type", "text/xml"),
            ("x-amzn-requestid", id.as_str()),
        ],
        xml,
    )
        .into_response()
}
fn write(out: &mut String, key: &str, value: &Value) {
    if value.is_null() {
        return;
    }
    out.push_str(&format!("<{key}>"));
    match value {
        Value::Array(values) => {
            let item = match key {
                "ReservedCacheNodes" => "ReservedCacheNode",
                "ReservedCacheNodesOfferings" => "ReservedCacheNodesOffering",
                "RecurringCharges" => "RecurringCharge",
                "ServiceUpdates" => "ServiceUpdate",
                "UpdateActions" => "UpdateAction",
                "ProcessedUpdateActions" => "ProcessedUpdateAction",
                "UnprocessedUpdateActions" => "UnprocessedUpdateAction",
                "NodeGroupUpdateStatus" => "NodeGroupUpdateStatus",
                "NodeGroupMemberUpdateStatus" => "NodeGroupMemberUpdateStatus",
                "CacheNodeUpdateStatus" => "CacheNodeUpdateStatus",
                "GlobalReplicationGroups" => "GlobalReplicationGroup",
                "Members" => "GlobalReplicationGroupMember",
                "GlobalNodeGroups" => "GlobalNodeGroup",
                "Events" => "Event",
                "Snapshots" => "Snapshot",
                "NodeSnapshots" => "NodeSnapshot",
                "CacheClusters" => "CacheCluster",
                "ReplicationGroups" if values.iter().any(Value::is_object) => "ReplicationGroup",
                "NodeGroups" => "NodeGroup",
                "NodeGroupMembers" => "NodeGroupMember",
                "MemberClusters" => "ClusterId",
                "CacheNodes" => "CacheNode",
                "CacheSecurityGroups" => "CacheSecurityGroup",
                "EC2SecurityGroups" => "EC2SecurityGroup",
                "CacheSubnetGroups" => "CacheSubnetGroup",
                "Subnets" => "Subnet",
                "SubnetIds" => "SubnetId",
                "SecurityGroupIds" => "SecurityGroupId",
                "CacheParameterGroups" => "CacheParameterGroup",
                "Parameters" => "Parameter",
                "CacheEngineVersions" => "CacheEngineVersion",
                "TagList" => "Tag",
                _ => "member",
            };
            for value in values {
                write(out, item, value);
            }
        }
        Value::Object(map) => {
            for (field, value) in map {
                write(out, field, value);
            }
        }
        Value::String(value) => out.push_str(&escape(value)),
        _ => out.push_str(&escape(&value.to_string())),
    }
    out.push_str(&format!("</{key}>"));
}
fn escape(value: &str) -> String {
    quick_xml::escape::escape(value).into_owned()
}

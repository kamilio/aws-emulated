use super::*;
use axum::{
    http::{HeaderMap, Method, Uri},
    response::{IntoResponse, Response},
};

/// Open only the RDS Query endpoint as an Axum router.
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
                        return Err(Error::unsupported("RDS HTTP method"));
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

/// Serialize the RDS Query response with its modeled list member names.
pub fn respond(action: &str, result: Result<Value, Error>) -> Response {
    let id = crate::request_metadata::id();
    let namespace = "http://rds.amazonaws.com/doc/2014-10-31/";
    let (status, xml) = match result {
        Ok(body) => {
            let mut xml = format!("<{action}Response xmlns=\"{namespace}\"><{action}Result>");
            if let Some(map) = body.as_object() {
                for (key, value) in map {
                    write(&mut xml, action, key, value);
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
fn write(out: &mut String, parent: &str, key: &str, value: &Value) {
    if value.is_null() {
        return;
    }
    out.push_str(&format!("<{key}>"));
    match value {
        Value::Array(values) => {
            let item = match key {
                "AvailableCapacityPerAvailabilityZoneList" => "AvailableCapacityPerAvailabilityZone",
                "DBInstanceAutomatedBackupsReplications" => "DBInstanceAutomatedBackupsReplication",
                "PendingMaintenanceActions" => "ResourcePendingMaintenanceActions",
                "PendingMaintenanceActionDetails" => "PendingMaintenanceAction",
                "Events" => "Event",
                "ExportTasks" => "ExportTask",
                "EventSubscriptionsList" => "EventSubscription",
                "SourceIdsList" => "SourceId",
                "EventCategoriesList" => "EventCategory",
                "EventCategoriesMapList" => "EventCategoriesMap",
                "EventCategories" => "EventCategory",
                "ReservedDBInstances" => "ReservedDBInstance",
                "ReservedDBInstancesOfferings" => "ReservedDBInstancesOffering",
                "RecurringCharges" => "RecurringCharge",
                "SourceRegions" => "SourceRegion",
                "AccountQuotas" => "AccountQuota",
                "Storage" => "ValidStorageOptions",
                "StorageSize" | "ProvisionedIops" | "ProvisionedStorageThroughput" => "Range",
                "IopsToStorageRatio" | "StorageThroughputToIopsRatio" => "DoubleRange",
                "ValidProcessorFeatures" => "AvailableProcessorFeature",
                "Volumes" => "ValidVolumeOptions",
                "Certificates" => "Certificate",
                "DBInstances" => "DBInstance",
                "StatusInfos" => "DBInstanceStatusInfo",
                "ReadReplicaDBInstanceIdentifiers" => "ReadReplicaDBInstanceIdentifier",
                "ReadReplicaDBClusterIdentifiers" => "ReadReplicaDBClusterIdentifier",
                "ReadReplicaIdentifiers" => "ReadReplicaIdentifier",
                "DescribeDBLogFiles" => "DescribeDBLogFilesDetails",
                "DBEngineVersions" => "DBEngineVersion",
                "OrderableDBInstanceOptions" => "OrderableDBInstanceOption",
                "DBMajorEngineVersions" => "DBMajorEngineVersion",
                "SupportedEngineLifecycles" => "SupportedEngineLifecycle",
                "Branches" => "Branch",
                "DBClusters" => "DBCluster",
                "DBShardGroups" => "DBShardGroup",
                "DBClusterEndpoints" => "DBClusterEndpointList",
                "DBClusterAutomatedBackups" => "DBClusterAutomatedBackup",
                "DBInstanceAutomatedBackups" => "DBInstanceAutomatedBackup",
                "DBClusterMembers" => "DBClusterMember",
                "AvailabilityZones" => "AvailabilityZone",
                "AssociatedRoles" if parent == "DBInstance" => "DBInstanceRole",
                "AssociatedRoles" => "DBClusterRole",
                "DBSnapshots" => "DBSnapshot",
                "DBClusterGroupAutomatedBackups" => "DBClusterGroupAutomatedBackup",
                "DBClusterGroupAutomatedBackupMembers" => "DBClusterGroupAutomatedBackupMember",
                "DataGroups" => "DataGroup",
                "DBClusterSnapshotDataGroups" => "DBClusterSnapshotDataGroup",
                "DataGroupRestoreWindows" => "DataGroupRestoreWindow",
                "DBClusterGroups" => "DBClusterGroup",
                "DBClusterGroupMembers" => "DBClusterGroupMember",
                "DBClusterGroupSnapshots" => "DBClusterGroupSnapshot",
                "DBClusterGroupMemberSnapshots" => "DBClusterGroupMemberSnapshot",
                "DBClusterSnapshots" => "DBClusterSnapshot",
                "DBClusterSnapshotAttributes" => "DBClusterSnapshotAttribute",
                "DBSnapshotAttributes" => "DBSnapshotAttribute",
                "AttributeValues" => "AttributeValue",
                "VpcSecurityGroups" => "VpcSecurityGroupMembership",
                "DBSubnetGroups" => "DBSubnetGroup",
                "Subnets" => "Subnet",
                "DBParameterGroups" => "DBParameterGroup",
                "DBClusterParameterGroups" => "DBClusterParameterGroup",
                "Parameters" if parent != "member" => "Parameter",
                "OptionGroupsList" => "OptionGroup",
                "OptionGroupOptions" => "OptionGroupOption",
                "Options" => "Option",
                "OptionSettings" => "OptionSetting",
                "OptionGroupOptionSettings" => "OptionGroupOptionSetting",
                "OptionGroupMemberships" => "OptionGroupMembership",
                "TagList" | "Tags" => "Tag",
                "Integrations" => "Integration",
                "Errors" => "IntegrationError",
                _ => "member",
            };
            for value in values {
                write(out, key, item, value);
            }
        }
        Value::Object(map) if key == "AdditionalEncryptionContext" => {
            for (name, value) in map {
                out.push_str("<entry><key>");
                out.push_str(&escape(name));
                out.push_str("</key>");
                write(out, key, "value", value);
                out.push_str("</entry>");
            }
        }
        Value::Object(map) => {
            for (field, value) in map {
                write(out, key, field, value);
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

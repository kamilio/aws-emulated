use super::*;
use axum::{
    body::Bytes,
    extract::State,
    http::{HeaderMap, Method, StatusCode, Uri},
    response::{IntoResponse, Response},
};
use std::{collections::BTreeMap, sync::Arc};

pub fn is_request(method: &Method, uri: &Uri, headers: &HeaderMap, body: &[u8]) -> bool {
    if headers.get("x-amz-target").is_some_and(|value| value == "AwsEmulatedSes.DeliverCognitoEmail") {
        return false;
    }
    let credential = headers
        .get("authorization")
        .and_then(|h| h.to_str().ok())
        .and_then(|s| s.split("Credential=").nth(1))
        .map(|scope| scope.split(',').next().unwrap_or_default().to_owned())
        .or_else(|| {
            url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
                .find(|(k, _)| k == "X-Amz-Credential")
                .map(|(_, v)| v.into_owned())
        });
    if credential.as_deref().is_some_and(|scope| {
        let parts=scope.split('/').collect::<Vec<_>>();
        parts.get(2)==Some(&"ses") && parts.get(3)==Some(&"aws4_request")
    }) { return true; }
    if let Some(service) = credential.as_deref().and_then(|s| s.split('/').nth(3)) {
        return service == "ses";
    }
    if headers
        .get("authorization")
        .is_some_and(|h| h.as_bytes().starts_with(b"AWS "))
        || url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
            .any(|(k, _)| k == "AWSAccessKeyId")
    {
        return false;
    }
    if headers
        .get("host")
        .and_then(|h| h.to_str().ok())
        .is_some_and(|h| h.contains(".s3.") || h.contains(".s3-website-"))
    {
        return false;
    }
    if uri.path() == "/_aws/ses" || uri.path().starts_with("/v2/email/") {
        return true;
    }
    if uri.path() != "/" {
        return false;
    }
    let encoded = if method == Method::GET {
        uri.query().unwrap_or_default().as_bytes()
    } else {
        body
    };
    url::form_urlencoded::parse(encoded).any(|(k, v)| k == "Version" && v == "2010-12-01")
}
/// Embed SES without another service or the command-line executable.
pub fn router(
    data: impl AsRef<std::path::Path>,
) -> Result<axum::Router, Box<dyn std::error::Error>> {
    let store = Arc::new(Store::open(data.as_ref())?);
    if let Ok(runtime) = tokio::runtime::Handle::try_current() {
        runtime.spawn(exports::run_exports(Arc::downgrade(&store)));
    }
    Ok(axum::Router::new()
        .fallback(
            |State(store): State<Arc<Store>>,
             method: Method,
             uri: Uri,
             headers: HeaderMap,
             body: Bytes| async move { http(&store, &method, &uri, &headers, &body, "") },
        )
        .layer(axum::extract::DefaultBodyLimit::max(64 * 1024 * 1024))
        .with_state(store))
}
fn query(body: &[u8]) -> Result<Value, Error> {
    let mut output = json!({});
    for (name, value) in url::form_urlencoded::parse(body) {
        if matches!(name.as_ref(), "Action" | "Version") {
            continue;
        }
        let parts: Vec<_> = name.split('.').collect();
        if parts.len() > 16 {
            return Err(invalid("Query nesting exceeds the limit"));
        }
        let mut cursor = &mut output;
        for (i, part) in parts.iter().enumerate() {
            let object = cursor
                .as_object_mut()
                .ok_or_else(|| invalid("Conflicting Query fields"))?;
            if i == parts.len() - 1 {
                if object.contains_key(*part) {
                    return Err(invalid("Duplicate Query field"));
                }
                let v = if matches!(
                    *part,
                    "Enabled"
                        | "ScanEnabled"
                        | "ForwardingEnabled"
                        | "DkimEnabled"
                        | "ReputationMetricsEnabled"
                        | "SendingEnabled"
                ) {
                    json!(
                        value
                            .parse::<bool>()
                            .map_err(|_| invalid("Invalid boolean"))?
                    )
                } else if value.is_empty() && matches!(name.as_ref(), "Rule.Actions" | "Rule.Recipients" | "RuleNames") {
                    json!([])
                } else if matches!(*part, "MaxItems" | "MaxResults" | "PageSize") {
                    json!(
                        value
                            .parse::<u64>()
                            .map_err(|_| invalid("Invalid page size"))?
                    )
                } else {
                    json!(value)
                };
                object.insert((*part).to_owned(), v);
                break;
            }
            cursor = object
                .entry((*part).to_owned())
                .or_insert_with(|| json!({}));
        }
    }
    fn arrays(value: Value) -> Result<Value, Error> {
        if let Value::Object(mut object) = value {
            if object.len() == 1 && object.contains_key("member") {
                let members = object.remove("member").unwrap();
                let map = members
                    .as_object()
                    .ok_or_else(|| invalid("Invalid Query list"))?;
                if map.len() > 1000 {
                    return Err(invalid("Query list too large"));
                }
                let mut rows = BTreeMap::new();
                for (n, v) in map {
                    let index = n
                        .parse::<usize>()
                        .ok()
                        .filter(|i| *i > 0 && *i <= 1000)
                        .ok_or_else(|| invalid("Invalid Query list index"))?;
                    if rows.insert(index, arrays(v.clone())?).is_some() {
                        return Err(invalid("Duplicate Query index"));
                    }
                }
                return Ok(json!(rows.into_values().collect::<Vec<_>>()));
            }
            for v in object.values_mut() {
                *v = arrays(v.take())?;
            }
            Ok(Value::Object(object))
        } else {
            Ok(value)
        }
    }
    let mut output = arrays(output)?;
    if let Some(value) = output
        .as_object_mut()
        .unwrap()
        .remove("BehaviorOnMXFailure")
    {
        output["BehaviorOnMxFailure"] = match value.as_str() {
            Some("UseDefaultValue") => json!("USE_DEFAULT_VALUE"),
            Some("RejectMessage") => json!("REJECT_MESSAGE"),
            _ => return Err(invalid("Invalid MX failure behavior")),
        };
    }
    Ok(output)
}
fn rest(method: &Method, uri: &Uri, body: &[u8]) -> Result<(String, Value), Error> {
    let path = uri
        .path()
        .strip_prefix("/v2/email/")
        .ok_or_else(|| invalid("Invalid SES path"))?;
    let segments = path
        .split('/')
        .map(|s| {
            percent_encoding::percent_decode_str(s)
                .decode_utf8()
                .map(|v| v.into_owned())
                .map_err(|_| invalid("Invalid URI encoding"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let parts: Vec<_> = segments.iter().map(String::as_str).collect();
    let mut input = if body.is_empty() {
        json!({})
    } else {
        serde_json::from_slice(body)?
    };
    if !input.is_object() {
        return Err(invalid("Expected a JSON object"));
    }
    for (key, value) in url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes()) {
        if key == "TagKeys" || key == "Reason" {
            let key=if key=="Reason"{"Reasons"}else{"TagKeys"};
            if input.get(key).is_none() {
                input[key] = json!([]);
            }
            input[key]
                .as_array_mut()
                .ok_or_else(|| invalid("Invalid TagKeys"))?
                .push(json!(value));
        } else if key == "PageSize" {
            input[key.as_ref()] = json!(
                value
                    .parse::<u64>()
                    .map_err(|_| invalid("Invalid page size"))?
            );
        } else {
            input[key.as_ref()] = json!(value);
        }
    }
    let action = match (method.as_str(), parts.as_slice()) {
        ("GET", ["insights", id, ""]) | ("GET", ["insights", id]) => {
            input["MessageId"] = json!(id);
            "GetMessageInsights"
        }
        ("POST", ["metrics", "batch"]) => "BatchGetMetricData",
        ("POST", ["export-jobs"]) => "CreateExportJob",
        ("POST", ["list-export-jobs"]) => "ListExportJobs",
        ("GET", ["export-jobs", id]) => {
            input["JobId"] = json!(id);
            "GetExportJob"
        }
        ("PUT", ["export-jobs", id, "cancel"]) => {
            input["JobId"] = json!(id);
            "CancelExportJob"
        }
        ("POST", ["import-jobs"]) => "CreateImportJob",
        ("POST", ["import-jobs", "list"]) => "ListImportJobs",
        ("GET", ["import-jobs", id]) => {
            input["JobId"] = json!(id);
            "GetImportJob"
        }
        ("POST", ["contact-lists"]) => "CreateContactList",
        ("GET", ["contact-lists"]) => "ListContactLists",
        (method, ["contact-lists", name]) => {
            input["ContactListName"] = json!(name);
            match method { "GET" => "GetContactList", "PUT" => "UpdateContactList", "DELETE" => "DeleteContactList", _ => return Err(Error::unsupported("SES contact list method")) }
        }
        ("POST", ["contact-lists", name, "contacts"]) => { input["ContactListName"] = json!(name); "CreateContact" },
        ("POST", ["contact-lists", name, "contacts", "list"]) => { input["ContactListName"] = json!(name); "ListContacts" },
        (method, ["contact-lists", name, "contacts", email]) => {
            input["ContactListName"] = json!(name);
            input["EmailAddress"] = json!(email);
            match method { "GET" => "GetContact", "PUT" => "UpdateContact", "DELETE" => "DeleteContact", _ => return Err(Error::unsupported("SES contact method")) }
        }
        ("POST", ["tenants"]) => "CreateTenant",
        ("POST", ["tenants","get"]) => "GetTenant",
        ("POST", ["tenants","delete"]) => "DeleteTenant",
        ("POST", ["tenants","list"]) => "ListTenants",
        ("POST", ["tenants","resources"]) => "CreateTenantResourceAssociation",
        ("POST", ["tenants","resources","delete"]) => "DeleteTenantResourceAssociation",
        ("POST", ["tenants","resources","list"]) => "ListTenantResources",
        ("POST", ["resources","tenants","list"]) => "ListResourceTenants",
        ("POST", ["tenant","suppression"]) => "PutTenantSuppressionAttributes",
        ("PUT", ["account","suppression"]) => "PutAccountSuppressionAttributes",
        ("PUT", ["suppression","addresses"]) => "PutSuppressedDestination",
        ("GET", ["suppression","addresses"]) => "ListSuppressedDestinations",
        (method, ["suppression","addresses",address]) => {
            input["EmailAddress"]=json!(address);
            match method {"GET"=>"GetSuppressedDestination","DELETE"=>"DeleteSuppressedDestination",_=>return Err(Error::unsupported("SES suppression method"))}
        }
        ("POST", ["multi-region-endpoints"]) => "CreateMultiRegionEndpoint",
        ("GET", ["multi-region-endpoints"]) => "ListMultiRegionEndpoints",
        (method, ["multi-region-endpoints",name]) => {
            input["EndpointName"]=json!(name);
            match method {"GET"=>"GetMultiRegionEndpoint","DELETE"=>"DeleteMultiRegionEndpoint",_=>return Err(Error::unsupported("SES endpoint method"))}
        }
        ("POST", ["identities"]) => "CreateEmailIdentity",
        ("GET", ["identities"]) | ("POST", ["list-identities"]) => "ListEmailIdentities",
        (method, ["identities", id]) => {
            input["EmailIdentity"] = json!(id);
            match method {
                "GET" => "GetEmailIdentity",
                "DELETE" => "DeleteEmailIdentity",
                _ => return Err(Error::unsupported("SES identity method")),
            }
        }
        ("PUT", ["identities", id, setting]) => {
            input["EmailIdentity"] = json!(id);
            match *setting {
                "dkim" => "PutEmailIdentityDkimAttributes",
                "feedback" => "PutEmailIdentityFeedbackAttributes",
                "mail-from" => "PutEmailIdentityMailFromAttributes",
                "configuration-set" => "PutEmailIdentityConfigurationSetAttributes",
                _ => return Err(Error::unsupported("SES identity setting")),
            }
        }
        ("POST", ["update-configuration-sets"]) => "UpdateConfigurationSet",
        (method, ["configuration-sets", name, "event-destinations"]) => {
            input["ConfigurationSetName"] = json!(name);
            match method {
                "POST" => "CreateConfigurationSetEventDestination",
                "GET" => "GetConfigurationSetEventDestinations",
                _ => return Err(Error::unsupported("SES event destination method")),
            }
        }
        (method, ["configuration-sets", name, "event-destinations", destination]) => {
            input["ConfigurationSetName"] = json!(name);
            input["EventDestinationName"] = json!(destination);
            match method {
                "PUT" => "UpdateConfigurationSetEventDestination",
                "DELETE" => "DeleteConfigurationSetEventDestination",
                _ => return Err(Error::unsupported("SES event destination method")),
            }
        }
        ("POST", ["configuration-sets"]) => "CreateConfigurationSet",
        ("POST", ["list-configuration-sets"]) => "ListConfigurationSets",
        (method, ["configuration-sets", name]) => {
            input["ConfigurationSetName"] = json!(name);
            match method {
                "GET" => "GetConfigurationSet",
                "DELETE" => "DeleteConfigurationSet",
                _ => return Err(Error::unsupported("SES configuration set method")),
            }
        }
        ("PUT", ["configuration-sets", name, setting]) => {
            input["ConfigurationSetName"] = json!(name);
            match *setting {
                "sending" => "PutConfigurationSetSendingOptions",
                "reputation-options" => "PutConfigurationSetReputationOptions",
                "vdm-options" => "PutConfigurationSetVdmOptions",
                "archiving-options" => "PutConfigurationSetArchivingOptions",
                "delivery-options" => "PutConfigurationSetDeliveryOptions",
                "tracking-options" => "PutConfigurationSetTrackingOptions",
                "suppression-options" => "PutConfigurationSetSuppressionOptions",
                _ => return Err(Error::unsupported("SES configuration set setting")),
            }
        }
        ("POST", ["custom-verification-email-templates"]) => "CreateCustomVerificationEmailTemplate",
        ("GET", ["custom-verification-email-templates"]) => "ListCustomVerificationEmailTemplates",
        (method, ["custom-verification-email-templates", name]) => {
            input["TemplateName"] = json!(name);
            match method {
                "GET" => "GetCustomVerificationEmailTemplate",
                "PUT" => "UpdateCustomVerificationEmailTemplate",
                "DELETE" => "DeleteCustomVerificationEmailTemplate",
                _ => return Err(Error::unsupported("SES custom verification template method")),
            }
        }
        ("POST", ["outbound-custom-verification-emails"]) => "SendCustomVerificationEmail",
        ("POST", ["templates"]) => "CreateEmailTemplate",
        ("GET", ["templates"]) => "ListEmailTemplates",
        (method, ["templates", name]) => {
            input["TemplateName"] = json!(name);
            match method {
                "GET" => "GetEmailTemplate",
                "PUT" => "UpdateEmailTemplate",
                "DELETE" => "DeleteEmailTemplate",
                _ => return Err(Error::unsupported("SES template method")),
            }
        }
        ("POST", ["outbound-emails"]) => "SendEmail",
        ("POST", ["outbound-bulk-emails"]) => "SendBulkEmail",
        ("POST", ["templates", name, "render"]) => {input["TemplateName"]=json!(name); "TestRenderEmailTemplate"},
        ("POST", ["dedicated-ip-pools"]) => "CreateDedicatedIpPool",
        ("GET", ["dedicated-ip-pools"]) => "ListDedicatedIpPools",
        ("GET", ["dedicated-ips"]) => "GetDedicatedIps",
        (method, ["dedicated-ip-pools", pool]) => {
            input["PoolName"] = json!(pool);
            match method {
                "GET" => "GetDedicatedIpPool",
                "DELETE" => "DeleteDedicatedIpPool",
                _ => return Err(Error::unsupported("SES dedicated IP pool method")),
            }
        }
        ("PUT", ["dedicated-ip-pools", pool, "scaling"]) => {
            input["PoolName"] = json!(pool);
            "PutDedicatedIpPoolScalingAttributes"
        }
        ("GET", ["dedicated-ips", ip]) => {
            input["Ip"] = json!(ip);
            "GetDedicatedIp"
        }
        ("PUT", ["dedicated-ips", ip, setting]) => {
            input["Ip"] = json!(ip);
            match *setting {
                "pool" => "PutDedicatedIpInPool",
                "warmup" => "PutDedicatedIpWarmupAttributes",
                _ => return Err(Error::unsupported("SES dedicated IP setting")),
            }
        }
        ("POST", ["account", "details"]) => "PutAccountDetails",
        ("PUT", ["account", "pricing-attributes"]) => "PutAccountPricingAttributes",
        ("PUT", ["account", "vdm"]) => "PutAccountVdmAttributes",
        ("PUT", ["account", "dedicated-ips", "warmup"]) => "PutAccountDedicatedIpWarmupAttributes",
        ("GET", ["deliverability-dashboard"]) => "GetDeliverabilityDashboardOptions",
        ("PUT", ["deliverability-dashboard"]) => "PutDeliverabilityDashboardOption",
        ("GET", ["account"]) => "GetAccount",
        ("PUT", ["account", "sending"]) => "PutAccountSendingAttributes",
        (method, ["tags"]) => match method {
            "GET" => "ListTagsForResource",
            "POST" => "TagResource",
            "DELETE" => "UntagResource",
            _ => return Err(Error::unsupported("SES tags method")),
        },
        _ => return Err(Error::unsupported("SES API route")),
    };
    Ok((action.to_owned(), input))
}
fn inspect(store: &Store, ctx: &Context, method: &Method, uri: &Uri) -> Result<Value, Error> {
    if !matches!(*method, Method::GET | Method::DELETE) {
        return Err(invalid("Inbox accepts GET or DELETE"));
    }
    let query: BTreeMap<_, _> =
        url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
            .into_owned()
            .collect();
    let id = query.get("id");
    let source = query.get("email");
    let db = store.lock()?;
    if *method == Method::DELETE {
        db.execute(
            "DELETE FROM ses_messages WHERE account=?1 AND region=?2 AND (?3 IS NULL OR id=?3)",
            params![ctx.account, ctx.region, id],
        )?;
        return Ok(json!({}));
    }
    let mut stmt=db.prepare("SELECT document FROM ses_messages WHERE account=?1 AND region=?2 AND (?3 IS NULL OR id=?3) AND (?4 IS NULL OR json_extract(document,'$.Source')=?4) ORDER BY rowid")?;
    let rows = stmt
        .query_map(params![ctx.account, ctx.region, id, source], |r| {
            r.get::<_, String>(0)
        })?
        .collect::<Result<Vec<_>, _>>()?;
    Ok(
        json!({"messages":rows.iter().map(|r|serde_json::from_str::<Value>(r)).collect::<Result<Vec<_>,_>>()?}),
    )
}
pub fn http(
    store: &Store,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    body: &[u8],
    endpoint: &str,
) -> Response {
    let ctx = Context::from_request(headers, uri, endpoint);
    http_context(store, &ctx, method, uri, headers, body)
}

pub fn http_context(
    store: &Store,
    ctx: &Context,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    body: &[u8],
) -> Response {
    if *method == Method::GET && let Some(id) = uri.path().strip_prefix("/v2/email/export-files/") {
        return exports::download(store, id).unwrap_or_else(|e| e.json_response());
    }
    let v2 = uri.path().starts_with("/v2/email/");
    let inbox = uri.path() == "/_aws/ses";
    let mut action = String::new();
    let result = (|| {
        let mut ctx = ctx.clone();
        ctx.resolve_credentials(store, headers, uri)?;
        if ctx.endpoint.is_empty() && let Some(host) = headers.get("host").and_then(|v| v.to_str().ok()) {
            ctx.endpoint = format!("http://{host}");
        }
        if inbox {
            return inspect(store, &ctx, method, uri);
        }
        let mut input = if v2 {
            let parsed = rest(method, uri, body)?;
            action = parsed.0;
            parsed.1
        } else {
            if !matches!(*method, Method::POST | Method::GET) {
                return Err(invalid("Invalid Query method"));
            }
            let body = if *method == Method::GET {
                uri.query().unwrap_or_default().as_bytes()
            } else {
                body
            };
            action = url::form_urlencoded::parse(body)
                .find(|(key, _)| key == "Action")
                .map(|(_, value)| value.into_owned())
                .ok_or_else(|| invalid("Action is required"))?;
            if action.is_empty() || !action.bytes().all(|b| b.is_ascii_alphanumeric()) {
                return Err(invalid("Invalid action"));
            }
            query(body)?
        };
        if !v2 && matches!(action.as_str(), "CreateConfigurationSetEventDestination" | "UpdateConfigurationSetEventDestination") {
            let destination = &mut input["EventDestination"];
            destinations::classic(destination, true)?;
            let name = destination.as_object_mut().and_then(|v| v.remove("Name"))
                .ok_or_else(|| invalid("EventDestination.Name is required"))?;
            input["EventDestinationName"] = name;
        }
        if action.contains("CustomVerificationEmail") {
            input["_v2"] = json!(v2);
        }
        let mut output = handle(store, &ctx, &action, &input)?;
        if !v2 && action == "DescribeConfigurationSet" {
            if let Some(rows) = output["EventDestinations"].as_array_mut() {
                for row in rows { destinations::classic(row, false)?; }
            }
        }
        if v2 && action == "ListConfigurationSets" {
            output["ConfigurationSets"] = json!(
                output["ConfigurationSets"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|r| r["Name"].clone())
                    .collect::<Vec<_>>()
            );
        }
        if !v2
            && action == "ListTemplates"
            && let Some(rows) = output["TemplatesMetadata"].as_array_mut()
        {
            for row in rows {
                if let Some(t) = row["CreatedTimestamp"].as_f64() {
                    row["CreatedTimestamp"] = json!(
                        chrono::DateTime::from_timestamp_millis((t * 1000.0) as i64)
                            .unwrap()
                            .to_rfc3339()
                    );
                }
            }
        }
        if !v2
            && action == "GetIdentityMailFromDomainAttributes"
            && let Some(rows) = output["MailFromDomainAttributes"].as_object_mut()
        {
            for row in rows.values_mut() {
                if row["MailFromDomainStatus"] == "SUCCESS" {
                    row["MailFromDomainStatus"] = json!("Success");
                }
                if row["BehaviorOnMxFailure"] == "USE_DEFAULT_VALUE" {
                    row["BehaviorOnMxFailure"] = json!("UseDefaultValue");
                } else if row["BehaviorOnMxFailure"] == "REJECT_MESSAGE" {
                    row["BehaviorOnMxFailure"] = json!("RejectMessage");
                }
                if let Some(value) = row.as_object_mut().unwrap().remove("BehaviorOnMxFailure") {
                    row["BehaviorOnMXFailure"] = value;
                }
            }
        }
        Ok(output)
    })();
    let request_id = uuid::Uuid::new_v4().to_string();
    let mut response = if v2 || inbox {
        match result {
            Ok(v) => axum::Json(v).into_response(),
            Err(e) => {
                let code = match e.code.as_str() {
                    "InvalidParameterValue" | "MissingRenderingAttributeException" => {
                        "BadRequestException"
                    }
                    "ConfigurationSetSendingPausedException" | "AccountSendingPausedException" => {
                        "SendingPausedException"
                    }
                    "ConfigurationSetDoesNotExist" | "TemplateDoesNotExist" | "EventDestinationDoesNotExist" => "NotFoundException",
                    "EventDestinationAlreadyExists" => "AlreadyExistsException",
                    other => other,
                };
                let status = if code == "NotFoundException" {
                    StatusCode::NOT_FOUND
                } else {
                    e.status
                };
                (
                    status,
                    [("x-amzn-errortype", code.to_owned())],
                    axum::Json(json!({"message":e.message})),
                )
                    .into_response()
            }
        }
    } else {
        let ns = "http://ses.amazonaws.com/doc/2010-12-01/";
        match result {
            Ok(value) => {
                let mut xml = format!("<{action}Response xmlns=\"{ns}\"><{action}Result>");
                for (key, value) in value.as_object().unwrap() {
                    xml_value(&mut xml, key, value);
                }
                xml.push_str(&format!("</{action}Result><ResponseMetadata><RequestId>{request_id}</RequestId></ResponseMetadata></{action}Response>"));
                ([("content-type", "text/xml")], xml).into_response()
            }
            Err(e) => {
                let code = match e.code.as_str() {
                    "InvalidParameterValue" if action == "TestRenderTemplate" => "InvalidRenderingParameter",
                    "MissingRenderingAttributeException" if action == "TestRenderTemplate" => "MissingRenderingAttribute",
                    "NotFoundException" if action.contains("Template") => "TemplateDoesNotExist",
                    "NotFoundException" if action.contains("ConfigurationSet") => {
                        "ConfigurationSetDoesNotExist"
                    }
                    "AlreadyExistsException" if action == "CreateConfigurationSet" => {
                        "ConfigurationSetAlreadyExists"
                    }
                    "AlreadyExistsException" => "AlreadyExists",
                    other => other,
                };
                let xml = format!(
                    "<ErrorResponse xmlns=\"{ns}\"><Error><Type>Sender</Type><Code>{}</Code><Message>{}</Message></Error><RequestId>{request_id}</RequestId></ErrorResponse>",
                    escape(code),
                    escape(&e.message)
                );
                (e.status, [("content-type", "text/xml")], xml).into_response()
            }
        }
    };
    response
        .headers_mut()
        .insert("x-amzn-requestid", request_id.parse().unwrap());
    response
}
fn escape(s: &str) -> String {
    quick_xml::escape::escape(s).into_owned()
}
fn xml_value(out: &mut String, key: &str, value: &Value) {
    if value.is_null() {
        return;
    }
    out.push_str(&format!("<{key}>"));
    match value {
        Value::Array(rows) => {
            for row in rows {
                xml_value(out, "member", row)
            }
        }
        Value::Object(rows)
            if matches!(
                key,
                "VerificationAttributes"
                    | "DkimAttributes"
                    | "MailFromDomainAttributes"
                    | "NotificationAttributes"
                    | "Policies"
            ) =>
        {
            for (k, v) in rows {
                out.push_str("<entry>");
                xml_value(out, "key", &json!(k));
                xml_value(out, "value", v);
                out.push_str("</entry>");
            }
        }
        Value::Object(rows) => {
            for (k, v) in rows {
                xml_value(out, k, v)
            }
        }
        Value::String(s) => out.push_str(&escape(s)),
        _ => out.push_str(&value.to_string()),
    }
    out.push_str(&format!("</{key}>"));
}

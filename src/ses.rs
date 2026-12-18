//! Persistent SES identities, templates and captured local mail.
mod wire;
mod receipts;
mod verification;
mod bulk;
mod cognito;
mod tenants;
mod suppression;
mod endpoints;
mod contacts;
mod account;
mod pools;
mod dashboard;
mod metrics;
mod insights;
mod exports;
pub use exports::run_exports;
#[cfg(feature = "s3")]
mod import_rows;
#[cfg(feature = "s3")]
mod imports;
mod destinations;
#[cfg(any(feature="eventbridge",feature="cloudwatch",feature="firehose"))]
mod publishing;
pub use cognito::deliver as deliver_cognito_email;
use crate::{Context, Error, Store};
use base64::{
    Engine,
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
pub use wire::{http, http_context, is_request, router};

fn invalid(message: impl Into<String>) -> Error {
    Error::new("InvalidParameterValue", message)
}
fn required<'a>(v: &'a Value, key: &str) -> Result<&'a str, Error> {
    v[key]
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| invalid(format!("{key} is required")))
}
fn now() -> f64 {
    chrono::Utc::now().timestamp_millis() as f64 / 1000.0
}
fn name(value: &str) -> Result<(), Error> {
    if value.is_empty()
        || value.len() > 64
        || !value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_-".contains(&b))
    {
        return Err(invalid("Invalid resource name"));
    }
    Ok(())
}
fn domain(value: &str) -> bool {
    value.len() <= 253
        && value.contains('.')
        && value.split('.').all(|p| {
            !p.is_empty()
                && p.len() <= 63
                && !p.starts_with('-')
                && !p.ends_with('-')
                && p.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
        })
}
fn mailbox(value: &str) -> Result<String, Error> {
    if value.contains(['\r', '\n']) || !value.is_ascii() {
        return Err(invalid(
            "Email addresses must be ASCII and cannot contain line breaks",
        ));
    }
    let addresses = mailparse::addrparse(value).map_err(|_| invalid("Invalid email address"))?;
    match &addresses[..] {
        [mailparse::MailAddr::Single(address)]
            if address.addr.rsplit_once('@').is_some_and(|(local, host)| {
                !local.is_empty() && local.len() <= 64 && domain(host)
            }) =>
        {
            Ok(address.addr.clone())
        }
        _ => Err(invalid("Expected one valid email address")),
    }
}
fn identity_name(value: &str) -> Result<&str, Error> {
    if value.contains('@') {
        if mailbox(value)? != value {
            return Err(invalid(
                "Identity must be an email address without a display name",
            ));
        }
    } else if !domain(value) {
        return Err(invalid("Invalid identity domain"));
    }
    Ok(value)
}
fn load(db: &Connection, ctx: &Context, kind: &str, name: &str) -> Result<Value, Error> {
    let saved: Option<String>=db.query_row("SELECT document FROM ses_resources WHERE account=?1 AND region=?2 AND kind=?3 AND name=?4",params![ctx.account,ctx.region,kind,name],|r|r.get(0)).optional()?;
    serde_json::from_str(
        &saved
            .ok_or_else(|| Error::new("NotFoundException", format!("SES {kind} does not exist")))?,
    )
    .map_err(Error::from)
}
fn save(
    db: &Connection,
    ctx: &Context,
    kind: &str,
    name: &str,
    value: &Value,
) -> Result<(), Error> {
    db.execute("INSERT INTO ses_resources(account,region,kind,name,document,created) VALUES(?1,?2,?3,?4,?5,?6) ON CONFLICT(account,region,kind,name) DO UPDATE SET document=excluded.document",params![ctx.account,ctx.region,kind,name,value.to_string(),now()])?;
    Ok(())
}
fn delete(db: &Connection, ctx: &Context, kind: &str, name: &str) -> Result<(), Error> {
    if matches!(kind,"identity"|"configuration-set"|"template") {
        db.execute("DELETE FROM ses_resources WHERE account=?1 AND region=?2 AND kind='tenant-resource' AND json_extract(document,'$.ResourceArn')=?3",params![ctx.account,ctx.region,tenants::arn(ctx,kind,name)])?;
    }
    db.execute(
        "DELETE FROM ses_resources WHERE account=?1 AND region=?2 AND kind=?3 AND name=?4",
        params![ctx.account, ctx.region, kind, name],
    )?;
    Ok(())
}
fn create(
    db: &Connection,
    ctx: &Context,
    kind: &str,
    name: &str,
    value: &Value,
) -> Result<(), Error> {
    match load(db, ctx, kind, name) {
        Ok(_) => {
            return Err(Error::new(
                "AlreadyExistsException",
                format!("SES {kind} already exists"),
            ));
        }
        Err(e) if e.code == "NotFoundException" => {}
        Err(e) => return Err(e),
    }
    save(db, ctx, kind, name, value)
}
fn strings<'a>(v: &'a Value, key: &str) -> Result<Vec<&'a str>, Error> {
    v[key]
        .as_array()
        .ok_or_else(|| invalid(format!("{key} must be a list")))?
        .iter()
        .map(|s| s.as_str().ok_or_else(|| invalid("Expected string list")))
        .collect()
}
fn tags(value: Option<&Value>) -> Result<Value, Error> {
    let value = value.cloned().unwrap_or(json!([]));
    let rows = value
        .as_array()
        .filter(|a| a.len() <= 50)
        .ok_or_else(|| invalid("At most 50 tags are allowed"))?;
    let mut keys = std::collections::BTreeSet::new();
    for row in rows {
        let key = required(row, "Key")?;
        if key.len() > 128
            || key.to_ascii_lowercase().starts_with("aws:")
            || row["Value"].as_str().is_none_or(|v| v.len() > 256)
            || !keys.insert(key)
        {
            return Err(invalid("Invalid or duplicate tag"));
        }
    }
    Ok(value)
}
fn new_identity(value: &str) -> Value {
    let tokens: Vec<_> = (0..3)
        .map(|_| uuid::Uuid::new_v4().simple().to_string())
        .collect();
    json!({"IdentityType":if value.contains('@'){"EMAIL_ADDRESS"}else{"DOMAIN"},"VerifiedForSendingStatus":true,"VerificationStatus":"SUCCESS","FeedbackForwardingStatus":true,"VerificationToken":uuid::Uuid::new_v4().simple().to_string(),"DkimAttributes":{"SigningEnabled":true,"Status":"SUCCESS","Tokens":tokens,"SigningAttributesOrigin":"AWS_SES","CurrentSigningKeyLength":"RSA_2048_BIT","NextSigningKeyLength":"RSA_2048_BIT"},"Tags":[],"Policies":{}})
}
fn list(db: &Connection, ctx: &Context, kind: &str, input: &Value) -> Result<Value, Error> {
    if input.get("Filter").is_some() {
        return Err(Error::unsupported("SES catalog filters"));
    }
    if input["IdentityType"]
        .as_str()
        .is_some_and(|v| !["EmailAddress", "Domain"].contains(&v))
    {
        return Err(invalid("Invalid IdentityType"));
    }
    let scope = json!([ctx.account, ctx.region, kind, input["IdentityType"]]);
    let after = if let Some(token) = input["NextToken"].as_str() {
        let decoded: Value = serde_json::from_slice(
            &URL_SAFE_NO_PAD
                .decode(token)
                .map_err(|_| invalid("Invalid NextToken"))?,
        )
        .map_err(|_| invalid("Invalid NextToken"))?;
        if decoded["scope"] != scope {
            return Err(invalid("NextToken belongs to another listing"));
        }
        required(&decoded, "after")?.to_owned()
    } else {
        String::new()
    };
    let limit = input
        .get("MaxItems")
        .or_else(|| input.get("PageSize"))
        .map(|v| v.as_u64().ok_or_else(|| invalid("Invalid page size")))
        .transpose()?
        .unwrap_or(100);
    if !(1..=1000).contains(&limit) {
        return Err(invalid("Invalid page size"));
    }
    let mut stmt=db.prepare("SELECT name,document,created FROM ses_resources WHERE account=?1 AND region=?2 AND kind=?3 AND name>?4 ORDER BY name")?;
    let mut rows = Vec::new();
    for row in stmt.query_map(params![ctx.account, ctx.region, kind, after], |r| {
        Ok((
            r.get::<_, String>(0)?,
            r.get::<_, String>(1)?,
            r.get::<_, f64>(2)?,
        ))
    })? {
        let (name, document, created) = row?;
        let mut document: Value = serde_json::from_str(&document)?;
        // Discard large message bodies before accumulating a page of summaries.
        if kind == verification::KIND {
            let fields = document.as_object_mut().unwrap();
            fields.remove("TemplateContent");
            fields.remove("Tags");
        }
        if input["_verifiedOnly"] == true && document["VerifiedForSendingStatus"] != true {
            continue;
        }
        if let Some(filter) = input["IdentityType"].as_str() {
            let matches = match filter {
                "EmailAddress" => document["IdentityType"] == "EMAIL_ADDRESS",
                "Domain" => document["IdentityType"] == "DOMAIN",
                _ => return Err(invalid("Invalid IdentityType")),
            };
            if !matches {
                continue;
            }
        }
        rows.push(json!({"Name":name,"Document":document,"Created":created}));
        if rows.len() > limit as usize {
            break;
        }
    }
    let mut result = json!({});
    if rows.len() > limit as usize {
        rows.pop();
        result["NextToken"] =
            json!(URL_SAFE_NO_PAD.encode(
                json!({"scope":scope,"after":rows.last().expect("page")["Name"]}).to_string()
            ));
    }
    result["Items"] = json!(rows);
    Ok(result)
}
/// Execute an SES action atomically in its local account and region.
pub fn handle(store: &Store, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    tx.execute(
        "DELETE FROM ses_send_stats WHERE period<?1",
        [now() as i64 - 14 * 86400],
    )?;
    let result = dispatch(&tx, ctx, action, input)?;
    tx.commit()?;
    Ok(result)
}
/// SES operations within an existing transaction, including local mail capture.
pub fn dispatch(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    match action {
        "CreateCustomVerificationEmailTemplate" | "UpdateCustomVerificationEmailTemplate"
        | "GetCustomVerificationEmailTemplate" | "DeleteCustomVerificationEmailTemplate"
        | "ListCustomVerificationEmailTemplates" | "SendCustomVerificationEmail" => {
            verification::handle(db, ctx, action, input)
        }
        "CloneReceiptRuleSet" | "CreateReceiptRule" | "CreateReceiptRuleSet"
        | "DeleteReceiptRule" | "DeleteReceiptRuleSet" | "DescribeActiveReceiptRuleSet"
        | "DescribeReceiptRule" | "DescribeReceiptRuleSet" | "ListReceiptRuleSets"
        | "ReorderReceiptRuleSet" | "SetActiveReceiptRuleSet" | "SetReceiptRulePosition"
        | "UpdateReceiptRule" | "CreateReceiptFilter" | "DeleteReceiptFilter"
        | "ListReceiptFilters" => receipts::handle(db, ctx, action, input),
        #[cfg(feature = "s3")]
        "CreateImportJob" | "GetImportJob" | "ListImportJobs" => imports::handle(db, ctx, action, input),
        "BatchGetMetricData" => metrics::batch(db, ctx, input),
        "CreateExportJob" | "GetExportJob" | "ListExportJobs" | "CancelExportJob" => exports::handle(db, ctx, action, input),
        "GetMessageInsights" => {
            let id = required(input, "MessageId")?;
            let row: String = db.query_row(
                "SELECT json_remove(document,'$.RawData','$.Body') FROM ses_messages
                 WHERE id=?1 AND account=?2 AND region=?3",
                params![id, ctx.account, ctx.region],
                |r| r.get(0),
            ).optional()?.ok_or_else(|| Error::new("NotFoundException", "Message not found"))?;
            let message: Value = serde_json::from_str(&row)?;
            let timestamp = chrono::DateTime::parse_from_rfc3339(required(&message, "Timestamp")?)
                .map_err(|_| invalid("Invalid capture timestamp"))?
                .timestamp_micros() as f64 / 1_000_000.0;
            let mut insights = Vec::new();
            let send = json!({"Timestamp":timestamp, "Type":"SEND"});
            for address in message["AcceptedRecipients"].as_array().into_iter().flatten() {
                insights.push(json!({"Destination":address, "Events":[send]}));
            }
            for entry in message["SuppressedRecipients"].as_array().into_iter().flatten() {
                insights.push(json!({"Destination":entry["EmailAddress"], "Events":[send, {
                    "Timestamp":timestamp, "Type":"BOUNCE",
                    "Details":{"Bounce":{"BounceType":"PERMANENT","BounceSubType":"OnAccountSuppressionList"}}
                }]}));
            }
            let mut result = json!({"MessageId":id, "FromEmailAddress":message["Source"],
                "EmailTags":message["Tags"], "Insights":insights});
            if let Some(subject) = message.get("Subject") {
                result["Subject"] = subject.clone();
            }
            Ok(result)
        }
        "CreateContactList" | "UpdateContactList" | "GetContactList" | "DeleteContactList" | "ListContactLists" | "CreateContact" | "UpdateContact" | "GetContact" | "DeleteContact" | "ListContacts" => contacts::handle(db,ctx,action,input),
        "CreateTenant"|"GetTenant"|"DeleteTenant"|"ListTenants"|"CreateTenantResourceAssociation"|"DeleteTenantResourceAssociation"|"ListTenantResources"|"ListResourceTenants" => tenants::handle(db,ctx,action,input),
        "PutConfigurationSetSuppressionOptions"|"PutTenantSuppressionAttributes"|"PutAccountSuppressionAttributes"|"PutSuppressedDestination"|"GetSuppressedDestination"|"DeleteSuppressedDestination"|"ListSuppressedDestinations" => suppression::handle(db,ctx,action,input),
        "CreateMultiRegionEndpoint"|"GetMultiRegionEndpoint"|"DeleteMultiRegionEndpoint"|"ListMultiRegionEndpoints" => endpoints::handle(db,ctx,action,input),
        "VerifyEmailAddress"
        | "VerifyEmailIdentity"
        | "VerifyDomainIdentity"
        | "VerifyDomainDkim"
        | "CreateEmailIdentity" => {
            let key = match action {
                "VerifyEmailAddress" | "VerifyEmailIdentity" => "EmailAddress",
                "VerifyDomainIdentity" | "VerifyDomainDkim" => "Domain",
                _ => "EmailIdentity",
            };
            let id = identity_name(required(input, key)?)?;
            if key == "EmailAddress" && !id.contains('@') || key == "Domain" && id.contains('@') {
                return Err(invalid("Incorrect identity type"));
            }
            let existing = match load(db, ctx, "identity", id) {
                Ok(v) => Some(v),
                Err(e) if e.code == "NotFoundException" => None,
                Err(e) => return Err(e),
            };
            if action == "CreateEmailIdentity" && existing.is_some() {
                return Err(Error::new(
                    "AlreadyExistsException",
                    "Identity already exists",
                ));
            }
            if input.get("DkimSigningAttributes").is_some() {
                return Err(Error::unsupported("SES custom DKIM signing attributes"));
            }
            let mut value = existing.unwrap_or_else(|| new_identity(id));
            if key == "EmailAddress" {
                value["VerifiedForSendingStatus"] = json!(true);
                value["VerificationStatus"] = json!("SUCCESS");
            }
            if action == "CreateEmailIdentity" {
                value["Tags"] = tags(input.get("Tags"))?;
                if let Some(configuration) = input.get("ConfigurationSetName") {
                    load(
                        db,
                        ctx,
                        "configuration-set",
                        configuration
                            .as_str()
                            .ok_or_else(|| invalid("Invalid configuration set"))?,
                    )?;
                    value["ConfigurationSetName"] = configuration.clone();
                }
            }
            save(db, ctx, "identity", id, &value)?;
            Ok(match action {
                "VerifyDomainIdentity" => json!({"VerificationToken":value["VerificationToken"]}),
                "VerifyDomainDkim" => json!({"DkimTokens":value["DkimAttributes"]["Tokens"]}),
                "CreateEmailIdentity" => {
                    json!({"IdentityType":value["IdentityType"],"VerifiedForSendingStatus":true,"DkimAttributes":value["DkimAttributes"]})
                }
                _ => json!({}),
            })
        }
        "GetEmailIdentity" => {
            let mut v = load(db, ctx, "identity", required(input, "EmailIdentity")?)?;
            v.as_object_mut().unwrap().remove("VerificationToken");
            Ok(v)
        }
        "DeleteIdentity" | "DeleteVerifiedEmailAddress" | "DeleteEmailIdentity" => {
            let key = match action {
                "DeleteIdentity" => "Identity",
                "DeleteVerifiedEmailAddress" => "EmailAddress",
                _ => "EmailIdentity",
            };
            delete(db, ctx, "identity", required(input, key)?)?;
            Ok(json!({}))
        }
        "ListIdentities" | "ListVerifiedEmailAddresses" | "ListEmailIdentities" => {
            let mut query = input.clone();
            if action == "ListVerifiedEmailAddresses" {
                query["IdentityType"] = json!("EmailAddress");
                query["_verifiedOnly"] = json!(true);
            }
            let mut page = list(db, ctx, "identity", &query)?;
            let items = page.as_object_mut().unwrap().remove("Items").unwrap();
            let key = match action {
                "ListIdentities" => "Identities",
                "ListVerifiedEmailAddresses" => "VerifiedEmailAddresses",
                _ => "EmailIdentities",
            };
            page[key] = json!(items.as_array().unwrap().iter().map(|row| {
                let doc = &row["Document"];
                if action == "ListEmailIdentities" {
                    json!({"IdentityName":row["Name"],"IdentityType":doc["IdentityType"],
                        "SendingEnabled":doc["VerifiedForSendingStatus"],"VerificationStatus":doc["VerificationStatus"]})
                } else {
                    row["Name"].clone()
                }
            }).collect::<Vec<_>>());
            Ok(page)
        }
        "GetIdentityVerificationAttributes"
        | "GetIdentityDkimAttributes"
        | "GetIdentityMailFromDomainAttributes"
        | "GetIdentityNotificationAttributes" => {
            let key = match action {
                "GetIdentityVerificationAttributes" => "VerificationAttributes",
                "GetIdentityDkimAttributes" => "DkimAttributes",
                "GetIdentityMailFromDomainAttributes" => "MailFromDomainAttributes",
                _ => "NotificationAttributes",
            };
            let mut result = json!({});
            for id in strings(input, "Identities")? {
                let value = match load(db, ctx, "identity", id) {
                    Ok(v) => v,
                    Err(e) if e.code == "NotFoundException" => continue,
                    Err(e) => return Err(e),
                };
                let record = match action {
                    "GetIdentityVerificationAttributes" => {
                        if value["VerificationStatus"] == "PENDING" {
                            json!({"VerificationStatus":"Pending"})
                        } else {
                            json!({"VerificationStatus":"Success","VerificationToken":value["VerificationToken"]})
                        }
                    }
                    "GetIdentityDkimAttributes" => {
                        json!({"DkimEnabled":value["DkimAttributes"]["SigningEnabled"],"DkimVerificationStatus":"Success","DkimTokens":value["DkimAttributes"]["Tokens"]})
                    }
                    "GetIdentityMailFromDomainAttributes" => value
                        .get("MailFromAttributes")
                        .cloned()
                        .unwrap_or(json!({})),
                    _ => json!({"ForwardingEnabled":value["FeedbackForwardingStatus"]}),
                };
                result[id] = record;
            }
            Ok(json!({key:result}))
        }
        "SetIdentityDkimEnabled"
        | "PutEmailIdentityDkimAttributes"
        | "SetIdentityFeedbackForwardingEnabled"
        | "PutEmailIdentityFeedbackAttributes"
        | "SetIdentityMailFromDomain"
        | "PutEmailIdentityMailFromAttributes"
        | "PutEmailIdentityConfigurationSetAttributes" => {
            let id = required(
                input,
                if action.starts_with("Set") {
                    "Identity"
                } else {
                    "EmailIdentity"
                },
            )?;
            let mut v = load(db, ctx, "identity", id)?;
            match action {
                "SetIdentityDkimEnabled" | "PutEmailIdentityDkimAttributes" => {
                    let key = if action.starts_with("Set") {
                        "DkimEnabled"
                    } else {
                        "SigningEnabled"
                    };
                    v["DkimAttributes"]["SigningEnabled"] = json!(
                        input[key]
                            .as_bool()
                            .ok_or_else(|| invalid("Expected boolean"))?
                    );
                }
                "SetIdentityFeedbackForwardingEnabled" | "PutEmailIdentityFeedbackAttributes" => {
                    let key = if action.starts_with("Set") {
                        "ForwardingEnabled"
                    } else {
                        "EmailForwardingEnabled"
                    };
                    v["FeedbackForwardingStatus"] = json!(
                        input[key]
                            .as_bool()
                            .ok_or_else(|| invalid("Expected boolean"))?
                    );
                }
                "PutEmailIdentityConfigurationSetAttributes" => {
                    if let Some(n) = input["ConfigurationSetName"].as_str() {
                        load(db, ctx, "configuration-set", n)?;
                        v["ConfigurationSetName"] = json!(n);
                    } else {
                        v.as_object_mut().unwrap().remove("ConfigurationSetName");
                    }
                }
                _ => {
                    if let Some(host) = input["MailFromDomain"].as_str() {
                        let parent = id.rsplit_once('@').map_or(id, |(_, host)| host);
                        if !domain(host)
                            || !host
                                .to_ascii_lowercase()
                                .ends_with(&format!(".{}", parent.to_ascii_lowercase()))
                        {
                            return Err(invalid("MAIL FROM must be a subdomain of the identity"));
                        }
                        let behavior = match input.get("BehaviorOnMxFailure") {
                            None => "USE_DEFAULT_VALUE",
                            Some(v) if v == "USE_DEFAULT_VALUE" => "USE_DEFAULT_VALUE",
                            Some(v) if v == "REJECT_MESSAGE" => "REJECT_MESSAGE",
                            _ => return Err(invalid("Invalid MX failure behavior")),
                        };
                        v["MailFromAttributes"] = json!({
                            "MailFromDomain": host,
                            "MailFromDomainStatus": "SUCCESS",
                            "BehaviorOnMxFailure": behavior
                        });
                    } else {
                        v.as_object_mut().unwrap().remove("MailFromAttributes");
                    }
                }
            }
            save(db, ctx, "identity", id, &v)?;
            Ok(json!({}))
        }
        "CreateConfigurationSetEventDestination" | "UpdateConfigurationSetEventDestination"
        | "DeleteConfigurationSetEventDestination" | "GetConfigurationSetEventDestinations" => {
            destinations::handle(db, ctx, action, input)
        }
        "UpdateConfigurationSet" => {
            load(db, ctx, "configuration-set", required(input, "ConfigurationSetName")?)?;
            if input.get("MessageSecurityOptions").is_some() {
                return Err(Error::unsupported("SES MessageSecurityOptions"));
            }
            Ok(json!({}))
        }
        "CreateConfigurationSet" => {
            let n = input["ConfigurationSet"]["Name"]
                .as_str()
                .or_else(|| input["ConfigurationSetName"].as_str())
                .ok_or_else(|| invalid("Configuration set name is required"))?;
            name(n)?;
            let mut v = json!({"ConfigurationSetName":n,"Tags":tags(input.get("Tags"))?,"SendingOptions":{"SendingEnabled":true},"ReputationOptions":{"ReputationMetricsEnabled":false}});
            for key in [
                "SendingOptions",
                "ReputationOptions",
                "DeliveryOptions",
                "TrackingOptions",
                "VdmOptions",
                "ArchivingOptions",
            ] {
                if let Some(value) = input.get(key) {
                    configuration_option(db, ctx, key, value)?;
                    v[key] = value.clone();
                }
            }
            if let Some(options)=input.get("SuppressionOptions"){v["SuppressionOptions"]=suppression::attributes(options,false)?;}
            if input.get("MessageSecurityOptions").is_some() {
                return Err(Error::unsupported("SES MessageSecurityOptions"));
            }
            create(db, ctx, "configuration-set", n, &v)?;
            Ok(json!({}))
        }
        "GetConfigurationSet" | "DescribeConfigurationSet" => {
            let mut v = load(
                db,
                ctx,
                "configuration-set",
                required(input, "ConfigurationSetName")?,
            )?;
            if action == "GetConfigurationSet" {
                v.as_object_mut().unwrap().remove("EventDestinations");
            }
            if action == "DescribeConfigurationSet" {
                let n = v
                    .as_object_mut()
                    .unwrap()
                    .remove("ConfigurationSetName")
                    .unwrap();
                v["ConfigurationSet"] = json!({"Name":n});
                v["ReputationOptions"]["SendingEnabled"] =
                    v["SendingOptions"]["SendingEnabled"].clone();
                let attributes = if input.get("ConfigurationSetAttributeNames").is_some() {
                    strings(input, "ConfigurationSetAttributeNames")?
                } else { Vec::new() };
                v.as_object_mut().unwrap().retain(|key, _| key == "ConfigurationSet" || attributes.iter().any(|attribute| {
                    matches!((*attribute, key.as_str()),
                        ("eventDestinations", "EventDestinations") | ("trackingOptions", "TrackingOptions") |
                        ("deliveryOptions", "DeliveryOptions") | ("reputationOptions", "ReputationOptions"))
                }));
            }
            Ok(v)
        }
        "DeleteConfigurationSet" => {
            let n = required(input, "ConfigurationSetName")?;
            load(db, ctx, "configuration-set", n)?;
            delete(db, ctx, "configuration-set", n)?;
            Ok(json!({}))
        }
        "ListConfigurationSets" => {
            let mut v = list(db, ctx, "configuration-set", input)?;
            let rows = v.as_object_mut().unwrap().remove("Items").unwrap();
            v["ConfigurationSets"] = json!(
                rows.as_array()
                    .unwrap()
                    .iter()
                    .map(|r| json!({"Name":r["Name"]}))
                    .collect::<Vec<_>>()
            );
            Ok(v)
        }
        "UpdateConfigurationSetSendingEnabled"
        | "PutConfigurationSetSendingOptions"
        | "UpdateConfigurationSetReputationMetricsEnabled"
        | "PutConfigurationSetReputationOptions"
        | "PutConfigurationSetDeliveryOptions"
        | "PutConfigurationSetVdmOptions"
        | "PutConfigurationSetArchivingOptions"
        | "PutConfigurationSetTrackingOptions"
        | "CreateConfigurationSetTrackingOptions"
        | "UpdateConfigurationSetTrackingOptions"
        | "DeleteConfigurationSetTrackingOptions" => {
            let n = required(input, "ConfigurationSetName")?;
            let mut v = load(db, ctx, "configuration-set", n)?;
            let (field, key) = match action {
                "UpdateConfigurationSetSendingEnabled" | "PutConfigurationSetSendingOptions" => {
                    ("SendingOptions", "SendingEnabled")
                }
                "UpdateConfigurationSetReputationMetricsEnabled"
                | "PutConfigurationSetReputationOptions" => {
                    ("ReputationOptions", "ReputationMetricsEnabled")
                }
                "PutConfigurationSetVdmOptions" => ("VdmOptions", "VdmOptions"),
                "PutConfigurationSetArchivingOptions" => ("ArchivingOptions", "ArchiveArn"),
                "PutConfigurationSetDeliveryOptions" => ("DeliveryOptions", "TlsPolicy"),
                _ => ("TrackingOptions", "CustomRedirectDomain"),
            };
            let value = input
                .get("Enabled")
                .or_else(|| input.get(key))
                .or_else(|| input[field].get(key));
            if key.ends_with("Enabled") {
                v[field][key] = json!(
                    value
                        .and_then(Value::as_bool)
                        .ok_or_else(|| invalid("Expected boolean"))?
                );
            } else if matches!(action, "PutConfigurationSetDeliveryOptions" | "PutConfigurationSetTrackingOptions") {
                let keys: &[&str] = if field == "DeliveryOptions" {
                    &["TlsPolicy", "SendingPoolName", "MaxDeliverySeconds"]
                } else { &["CustomRedirectDomain", "HttpsPolicy"] };
                let mut options = json!({});
                for key in keys {
                    if let Some(value) = input.get(*key) { options[*key] = value.clone(); }
                }
                if options.as_object().unwrap().is_empty() {
                    v.as_object_mut().unwrap().remove(field);
                } else { v[field] = options; }
            } else if let Some(value) = value {
                v[field] = if field == key { value.clone() } else { json!({key:value}) };
            } else {
                v.as_object_mut().unwrap().remove(field);
            }
            if let Some(value) = v.get(field) {
                configuration_option(db, ctx, field, value)?;
            }
            save(db, ctx, "configuration-set", n, &v)?;
            Ok(json!({}))
        }
        "CreateTemplate" | "UpdateTemplate" | "CreateEmailTemplate" | "UpdateEmailTemplate" => {
            let mut v = if action.ends_with("EmailTemplate") {
                json!({"TemplateName":required(input,"TemplateName")?,"SubjectPart":input["TemplateContent"]["Subject"],"TextPart":input["TemplateContent"]["Text"],"HtmlPart":input["TemplateContent"]["Html"]})
            } else {
                input["Template"].clone()
            };
            v.as_object_mut()
                .ok_or_else(|| invalid("Template must be an object"))?
                .retain(|key, _| {
                    ["TemplateName", "SubjectPart", "TextPart", "HtmlPart"].contains(&key.as_str())
                });
            let n = required(&v, "TemplateName")?;
            name(n)?;
            if !v["SubjectPart"].is_string()
                || (!v["TextPart"].is_string() && !v["HtmlPart"].is_string())
            {
                return Err(invalid("Template needs a subject and text or HTML"));
            }
            for key in ["SubjectPart", "TextPart", "HtmlPart"] {
                if let Some(part) = v[key].as_str() {
                    handlebars::Template::compile(part).map_err(|e| invalid(e.to_string()))?;
                }
            }
            if action.starts_with("Create") {
                create(db, ctx, "template", n, &v)?;
            } else {
                load(db, ctx, "template", n)?;
                save(db, ctx, "template", n, &v)?;
            }
            Ok(json!({}))
        }
        "GetTemplate" | "GetEmailTemplate" => {
            let v = load(db, ctx, "template", required(input, "TemplateName")?)?;
            Ok(if action == "GetTemplate" {
                json!({"Template":v})
            } else {
                json!({"TemplateName":v["TemplateName"],"TemplateContent":{"Subject":v["SubjectPart"],"Text":v["TextPart"],"Html":v["HtmlPart"]}})
            })
        }
        "DeleteTemplate" | "DeleteEmailTemplate" => {
            delete(db, ctx, "template", required(input, "TemplateName")?)?;
            Ok(json!({}))
        }
        "ListTemplates" | "ListEmailTemplates" => {
            let mut v = list(db, ctx, "template", input)?;
            let rows = v.as_object_mut().unwrap().remove("Items").unwrap();
            v["TemplatesMetadata"] = json!(
                rows.as_array()
                    .unwrap()
                    .iter()
                    .map(|r| json!({if action=="ListEmailTemplates"{"TemplateName"}else{"Name"}:r["Name"],"CreatedTimestamp":r["Created"]}))
                    .collect::<Vec<_>>()
            );
            Ok(v)
        }
        "SendEmail" | "SendRawEmail" | "SendTemplatedEmail" => send(db, ctx, action, input),
        "SendBulkTemplatedEmail" | "SendBulkEmail" => bulk::send_bulk(db,ctx,action,input),
        "TestRenderTemplate" | "TestRenderEmailTemplate" => bulk::test_render(db,ctx,input),
        "GetSendQuota" => {
            let count:i64=db.query_row("SELECT COALESCE(sum(recipients),0) FROM ses_send_stats WHERE account=?1 AND region=?2 AND period>?3",params![ctx.account,ctx.region,now() as i64-86400],|r|r.get(0))?;
            Ok(json!({"Max24HourSend":50000.0,"MaxSendRate":14.0,"SentLast24Hours":count}))
        }
        "GetSendStatistics" => {
            let mut stmt=db.prepare("SELECT period,recipients FROM ses_send_stats WHERE account=?1 AND region=?2 AND period>?3 ORDER BY period")?;
            let points = stmt
                .query_map(
                    params![ctx.account, ctx.region, now() as i64 - 14 * 86400],
                    |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?)),
                )?
                .collect::<Result<Vec<_>, _>>()?;
            Ok(
                json!({"SendDataPoints":points.into_iter().map(|(period,count)|json!({"Timestamp":chrono::DateTime::from_timestamp(period,0).unwrap().to_rfc3339(),"DeliveryAttempts":count,"Bounces":0,"Complaints":0,"Rejects":0})).collect::<Vec<_>>()}),
            )
        }
        "CreateDedicatedIpPool" | "GetDedicatedIpPool" | "ListDedicatedIpPools"
        | "DeleteDedicatedIpPool" | "PutDedicatedIpPoolScalingAttributes"
        | "GetDedicatedIp" | "GetDedicatedIps" | "PutDedicatedIpInPool"
        | "PutDedicatedIpWarmupAttributes" => pools::handle(db,ctx,action,input),
        "GetAccountSendingEnabled" => Ok(json!({"Enabled":account::settings(db,ctx)?["SendingEnabled"]})),
        "UpdateAccountSendingEnabled" | "PutAccountSendingAttributes" | "PutAccountDetails"
        | "PutAccountPricingAttributes" | "PutAccountVdmAttributes" | "PutAccountDedicatedIpWarmupAttributes" =>
            account::handle(db,ctx,action,input),
        "GetDeliverabilityDashboardOptions" | "PutDeliverabilityDashboardOption" =>
            dashboard::handle(db,ctx,action,input),
        "GetAccount" => {
            let mut settings = account::settings(db,ctx)?;
            settings["SendQuota"] = dispatch(db, ctx, "GetSendQuota", &json!({}))?;
            settings["EnforcementStatus"] = json!("HEALTHY");
            settings["SuppressionAttributes"] = suppression::account(db,ctx)?;
            Ok(settings)
        }
        "ListTagsForResource" | "TagResource" | "UntagResource" => {
            let supplied = required(input, "ResourceArn")?;
            let prefix = format!(
                "arn:{}:ses:{}:{}:",
                ctx.partition(),
                ctx.region,
                ctx.account
            );
            let (kind, n) = supplied
                .strip_prefix(&prefix)
                .and_then(|s| s.split_once('/'))
                .filter(|(k, _)| ["identity", "configuration-set", "template", verification::KIND, "dedicated-ip-pool", "tenant", "multi-region-endpoint", "contact-list"].contains(k))
                .ok_or_else(|| invalid("Invalid resource ARN"))?;
            let n=if kind=="tenant" {n.split_once('/').map(|(name,_)|name).ok_or_else(||invalid("Invalid tenant ARN"))?}else{n};
            let mut v = load(db, ctx, kind, n)?;
            if kind=="tenant" && v["TenantArn"]!=supplied {return Err(Error::new("NotFoundException","Tenant ARN does not exist"));}
            let mut current = v.get("Tags").cloned().unwrap_or(json!([]));
            if action == "TagResource" {
                for row in tags(input.get("Tags"))?.as_array().unwrap() {
                    let values = current.as_array_mut().unwrap();
                    values.retain(|r| r["Key"] != row["Key"]);
                    values.push(row.clone());
                }
                tags(Some(&current))?;
            }
            if action == "UntagResource" {
                let remove = strings(input, "TagKeys")?;
                current
                    .as_array_mut()
                    .unwrap()
                    .retain(|r| !remove.contains(&r["Key"].as_str().unwrap_or_default()));
            }
            if action != "ListTagsForResource" {
                v["Tags"] = current;
                save(db, ctx, kind, n, &v)?;
                Ok(json!({}))
            } else {
                Ok(json!({"Tags":current}))
            }
        }
        _ => Err(Error::unsupported(&format!("SES {action}"))),
    }
}
fn configuration_option(db: &Connection, ctx: &Context, field: &str, value: &Value) -> Result<(), Error> {
    if field == "VdmOptions" {
        return account::vdm(value, false);
    }
    let values = value
        .as_object()
        .ok_or_else(|| invalid("Configuration option must be an object"))?;
    for (key, v) in values {
        match (field, key.as_str()) {
            ("ArchivingOptions", "ArchiveArn") => {
                let prefix = tenants::arn(ctx, "mailmanager-archive", "a-");
                if !v.as_str().and_then(|arn|arn.strip_prefix(&prefix)).is_some_and(|id|
                    (24..=62).contains(&id.len()) && id.bytes().all(|b|b.is_ascii_lowercase() || b.is_ascii_digit())) {
                    return Err(invalid("Invalid Mail Manager archive ARN"));
                }
            }
            ("SendingOptions", "SendingEnabled")
            | ("ReputationOptions", "ReputationMetricsEnabled")
                if v.is_boolean() => {}
            ("DeliveryOptions", "TlsPolicy")
                if v.as_str().is_some_and(|s| {
                    ["Require", "Optional", "REQUIRE", "OPTIONAL"].contains(&s)
                }) => {}
            ("DeliveryOptions", "SendingPoolName") => {
                let pool = required(value, key)?;
                if pool != "ses-shared-pool" {
                    pools::pool(db, ctx, pool)?;
                }
            }
            ("DeliveryOptions", "MaxDeliverySeconds") if v.as_u64().is_some_and(|n| (300..=50400).contains(&n)) => {}
            ("TrackingOptions", "HttpsPolicy") if v.as_str().is_some_and(|s| ["REQUIRE", "REQUIRE_OPEN_ONLY", "OPTIONAL"].contains(&s)) => {}
            ("TrackingOptions", "CustomRedirectDomain") if v.as_str().is_some_and(domain) => {}
            _ => return Err(invalid(format!("Unsupported or invalid {field}.{key}"))),
        }
    }
    Ok(())
}
fn selected_template(
    db: &Connection,
    ctx: &Context,
    input: &Value,
    key: &str,
) -> Result<Value, Error> {
    let reference = input["TemplateArn"].as_str();
    let name = if let Some(reference) = reference {
        let prefix = format!(
            "arn:{}:ses:{}:{}:template/",
            ctx.partition(),
            ctx.region,
            ctx.account
        );
        let n = reference
            .strip_prefix(&prefix)
            .ok_or_else(|| invalid("Template ARN belongs to another account or region"))?;
        if input[key].as_str().is_some_and(|name| name != n) {
            return Err(invalid("Template name and ARN disagree"));
        }
        n
    } else {
        required(input, key)?
    };
    load(db, ctx, "template", name).map_err(|mut e| {
        if e.code == "NotFoundException" {
            e.code = "TemplateDoesNotExist".into();
        }
        e
    })
}
fn verified(db: &Connection, ctx: &Context, address: &str) -> Result<Option<(Value, String)>, Error> {
    let (_, host) = address
        .rsplit_once('@')
        .ok_or_else(|| invalid("Invalid sender"))?;
    let mut names = vec![address.to_owned()];
    let mut domain = host.to_ascii_lowercase();
    loop {
        names.push(domain.clone());
        let Some((_, parent)) = domain.split_once('.') else {
            break;
        };
        domain = parent.to_owned();
    }
    for n in names {
        match load(db, ctx, "identity", &n) {
            Ok(v) if v["VerifiedForSendingStatus"] == false => continue,
            Ok(v) => return Ok(Some((v,n))),
            Err(e) if e.code == "NotFoundException" => {}
            Err(e) => return Err(e),
        }
    }
    Ok(None)
}
fn render(template: &Value, data: &str) -> Result<Value, Error> {
    let data: Value =
        serde_json::from_str(data).map_err(|_| invalid("Invalid TemplateData JSON"))?;
    if !data.is_object() {return Err(invalid("TemplateData must be a JSON object"));}
    let mut engine = handlebars::Handlebars::new();
    engine.set_strict_mode(true);
    engine.register_escape_fn(handlebars::no_escape);
    let mut message = json!({"Body":{}});
    for (source, target) in [
        ("SubjectPart", "Subject"),
        ("TextPart", "Text"),
        ("HtmlPart", "Html"),
    ] {
        if let Some(part) = template[source].as_str() {
            let rendered = engine
                .render_template(part, &data)
                .map_err(|e| Error::new("MissingRenderingAttributeException", e.to_string()))?;
            if target == "Subject" {
                message[target] = json!({"Data":rendered});
            } else {
                message["Body"][target] = json!({"Data":rendered});
            }
        }
    }
    Ok(message)
}
fn send(db: &Connection, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    let routed=endpoints::route(db,ctx,input)?;
    send_local(db,&routed,action,input)
}
fn send_local(db: &Connection, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    use mailparse::MailHeaderMap;
    let settings = account::settings(db,ctx)?;
    if settings["SendingEnabled"] == false {
        return Err(Error::new(
            "AccountSendingPausedException",
            "Sending is disabled",
        ));
    }
    for key in [
        "SourceArn",
        "FromEmailAddressIdentityArn",
        "ReturnPathArn",
        "FeedbackForwardingEmailAddressIdentityArn",
        "ListManagementOptions",
    ] {
        if input.get(key).is_some() {
            return Err(Error::unsupported(&format!("SES {key}")));
        }
    }
    if let Some(content) = input.get("Content") {
        let content = content
            .as_object()
            .ok_or_else(|| invalid("Content must be an object"))?;
        if content.len() != 1
            || !content
                .keys()
                .all(|k| ["Simple", "Raw", "Template"].contains(&k.as_str()))
        {
            return Err(invalid("Content must select exactly one message format"));
        }
    }
    let mut message = input.get("Message").cloned().unwrap_or(json!({}));
    let mut source = input
        .get("Source")
        .or_else(|| input.get("FromEmailAddress"))
        .and_then(Value::as_str)
        .map(str::to_owned);
    let mut destination = input.get("Destination").cloned().unwrap_or(json!({}));
    if !destination.is_object() {
        return Err(invalid("Destination must be an object"));
    }
    let raw = input
        .get("RawMessage")
        .or_else(|| input["Content"].get("Raw"));
    if let Some(simple) = input["Content"].get("Simple") {
        message = simple.clone();
    }
    if let Some(template) = input["Content"].get("Template") {
        let named = template.get("TemplateName").is_some() || template.get("TemplateArn").is_some();
        if named == template.get("TemplateContent").is_some() {
            return Err(invalid(
                "Specify either a named template or inline template content",
            ));
        }
        let value = if let Some(content) = template.get("TemplateContent") {
            json!({"SubjectPart":content["Subject"],"TextPart":content["Text"],"HtmlPart":content["Html"]})
        } else {
            selected_template(db, ctx, template, "TemplateName")?
        };
        message = render(&value, required(template, "TemplateData")?)?;
    } else if action == "SendTemplatedEmail" {
        message = render(
            &selected_template(db, ctx, input, "Template")?,
            required(input, "TemplateData")?,
        )?;
    }
    let mut record = json!({"Region":ctx.region,"Timestamp":chrono::Utc::now().to_rfc3339()});
    if let Some(raw) = raw {
        let bytes = STANDARD
            .decode(required(raw, "Data")?)
            .map_err(|_| invalid("Invalid raw email encoding"))?;
        if bytes.len()
            > if input.get("Content").is_some() {
                40 * 1024 * 1024
            } else {
                10 * 1024 * 1024
            }
        {
            return Err(invalid("Email exceeds the service size limit"));
        }
        let parsed = mailparse::parse_mail(&bytes).map_err(|_| invalid("Invalid MIME message"))?;
        if source.is_none() {
            source = parsed.headers.get_first_value("From");
        }
        if let Some(addresses) = input.get("Destinations") {
            destination["ToAddresses"] = addresses.clone();
        }
        if destination.as_object().is_some_and(|o| o.is_empty()) {
            for (header, key) in [
                ("To", "ToAddresses"),
                ("Cc", "CcAddresses"),
                ("Bcc", "BccAddresses"),
            ] {
                if let Some(value) = parsed.headers.get_first_value(header) {
                    let values = mailparse::addrparse(&value)
                        .map_err(|_| invalid("Invalid MIME recipient"))?;
                    let mut addresses = Vec::new();
                    for value in values.iter() {
                        match value {
                            mailparse::MailAddr::Single(a) => addresses.push(a.addr.clone()),
                            mailparse::MailAddr::Group(g) => {
                                addresses.extend(g.addrs.iter().map(|a| a.addr.clone()))
                            }
                        }
                    }
                    destination[key] = json!(addresses);
                }
            }
        }
        if let Some(subject) = parsed.headers.get_first_value("Subject") {
            record["Subject"] = json!(subject);
        }
        record["RawData"] = json!(STANDARD.encode(bytes));
    } else {
        for key in ["Attachments", "Headers"] {
            if message.get(key).is_some() {
                return Err(Error::unsupported(&format!(
                    "SES Simple {key}; use a raw MIME message"
                )));
            }
        }
        let subject = message["Subject"]["Data"]
            .as_str()
            .ok_or_else(|| invalid("Message subject is required"))?;
        let text = message["Body"]["Text"]["Data"].as_str();
        let html = message["Body"]["Html"]["Data"].as_str();
        if text.is_none() && html.is_none() {
            return Err(invalid("Message requires text or HTML"));
        }
        let limit = if input.get("Content").is_some() {
            40 * 1024 * 1024
        } else {
            10 * 1024 * 1024
        };
        if subject.len() + text.map_or(0, str::len) + html.map_or(0, str::len) > limit {
            return Err(invalid("Email exceeds the service size limit"));
        }
        if subject.contains(['\r', '\n']) {
            return Err(invalid("Subject cannot contain line breaks"));
        }
        for part in [
            &message["Subject"],
            &message["Body"]["Text"],
            &message["Body"]["Html"],
        ] {
            if let Some(charset) = part["Charset"].as_str()
                && !["UTF-8", "US-ASCII", "ASCII"].contains(&charset.to_ascii_uppercase().as_str())
            {
                return Err(Error::unsupported("SES non-UTF8 Simple message charset"));
            }
        }
        record["Subject"] = json!(subject);
        record["Body"] = json!({"text_part":text,"html_part":html});
    }
    let source = source.ok_or_else(|| invalid("Sender is required"))?;
    let sender = mailbox(&source)?;
    let (identity,identity_name) = verified(db, ctx, &sender)?.ok_or_else(|| {
        Error::new(
            "MessageRejected",
            "Email address is not verified in this account and region",
        )
    })?;
    let mut recipients = 0;
    for key in ["ToAddresses", "CcAddresses", "BccAddresses"] {
        if destination.get(key).is_some() {
            for address in strings(&destination, key)? {
                let recipient = mailbox(address)?;
                if settings["ProductionAccessEnabled"] == false
                    && !recipient.rsplit_once('@').is_some_and(|(_,host)| host.eq_ignore_ascii_case("simulator.amazonses.com"))
                    && verified(db,ctx,&recipient)?.is_none() {
                    return Err(Error::new("MessageRejected", "Sandbox recipients must be verified"));
                }
                recipients += 1;
            }
        }
    }
    if !(1..=50).contains(&recipients) {
        return Err(invalid("A message requires 1 to 50 recipients"));
    }
    if let Some(addresses) = input.get("ReplyToAddresses") {
        for a in strings(input, "ReplyToAddresses")? {
            mailbox(a)?;
        }
        record["ReplyToAddresses"] = addresses.clone();
    }
    if let Some(value) = input
        .get("ReturnPath")
        .or_else(|| input.get("FeedbackForwardingEmailAddress"))
    {
        mailbox(
            value
                .as_str()
                .ok_or_else(|| invalid("Invalid return path"))?,
        )?;
        record["ReturnPath"] = value.clone();
    }
    let config = input["ConfigurationSetName"]
        .as_str()
        .or_else(|| identity["ConfigurationSetName"].as_str());
    let configuration = if let Some(n) = config {
        let v = load(db, ctx, "configuration-set", n).map_err(|mut e| {
            if e.code == "NotFoundException" {
                e.code = "ConfigurationSetDoesNotExist".into();
            }
            e
        })?;
        if v["SendingOptions"]["SendingEnabled"] == false {
            return Err(Error::new(
                "ConfigurationSetSendingPausedException",
                "Configuration set sending is disabled",
            ));
        }
        record["ConfigurationSetName"] = json!(n);
        Some(v)
    } else { None };
    let tenant=tenants::sending(db,ctx,input,&identity_name,config)?;
    if let Some(tenant)=tenant.as_ref(){record["TenantName"]=tenant["TenantName"].clone();record["TenantId"]=tenant["TenantId"].clone();}
    suppression::apply(db,ctx,tenant.as_ref(),config,&destination,&mut record)?;
    if let Some(id)=input.get("EndpointId"){record["EndpointId"]=id.clone();record["SendingRegion"]=json!(ctx.region);}
    record["Tags"]=bulk::email_tags(input.get("EmailTags").or_else(||input.get("Tags")).unwrap_or(&Value::Null))?;
    // A later account change must not retroactively enroll captured messages.
    if settings["VdmAttributes"]["VdmEnabled"] == "DISABLED" {
        record["VdmEnabled"] = json!(false);
    }
    record["Source"] = json!(source);
    if raw.is_none() {
        record["Destination"] = destination;
    }
    let id = uuid::Uuid::new_v4().to_string();
    record["Id"] = json!(id);
    if let Some(pool) = configuration.as_ref().and_then(|set| set["DeliveryOptions"]["SendingPoolName"].as_str())
        && record["AcceptedRecipients"].as_array().is_some_and(|addresses| !addresses.is_empty())
    {
        record["SendingPoolName"] = json!(pool);
        if let Some(ip) = pools::select(db,ctx,pool)? {
            record["OutgoingIp"] = json!(ip);
        }
    }
    let encoded = record.to_string();
    if encoded.len()
        > if input.get("Content").is_some() {
            56 * 1024 * 1024
        } else {
            14 * 1024 * 1024
        }
    {
        return Err(invalid("Email exceeds the service size limit"));
    }
    db.execute(
        "INSERT INTO ses_messages(id,account,region,document) VALUES(?1,?2,?3,?4)",
        params![id, ctx.account, ctx.region, encoded],
    )?;
    db.execute("INSERT INTO ses_send_stats(account,region,period,recipients) VALUES(?1,?2,?3,?4) ON CONFLICT(account,region,period) DO UPDATE SET recipients=recipients+excluded.recipients",params![ctx.account,ctx.region,(now() as i64/900)*900,recipients])?;
    #[cfg(any(feature="eventbridge",feature="cloudwatch",feature="firehose"))]
    if let Some(destinations) = configuration.as_ref().and_then(|set| set["EventDestinations"].as_array()) {
        publishing::emit(db,ctx,&record,destinations)?;
    }
    #[cfg(not(any(feature="eventbridge",feature="cloudwatch",feature="firehose")))]
    let _ = configuration;
    Ok(json!({"MessageId":id}))
}

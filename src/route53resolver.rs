//! Regional Route 53 Resolver resources, DNS rules and independently owned endpoints.
mod endpoints;
mod config;
mod outpost;
mod query_logs;
mod query_s3;
mod query_firehose;
pub use query_firehose::flush_firehose;
pub use query_s3::flush_remote;
#[cfg(feature = "s3")]
pub use query_s3::flush_query_logs;
pub mod dns;
pub mod wire;
use crate::{Context, Error, Store, discovery::Discovery};
pub use endpoints::recover;
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
pub use wire::router;

pub(crate) fn schema(db: &Connection) -> Result<(), Error> {
    query_firehose::schema(db)?;
    db.execute_batch("CREATE TABLE IF NOT EXISTS resolver_query_batches(
        id INTEGER PRIMARY KEY AUTOINCREMENT, account TEXT, region TEXT, bucket TEXT, prefix TEXT, message TEXT);
        CREATE TABLE IF NOT EXISTS resolver_query_uploads(
            first_id INTEGER PRIMARY KEY REFERENCES resolver_query_batches(id) ON DELETE CASCADE,
            last_id INTEGER NOT NULL, object_key TEXT NOT NULL);
        CREATE INDEX IF NOT EXISTS resolver_batch_prefix ON resolver_query_batches(account,region,bucket,prefix,id);")?;
    if !db.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('resolver_query_batches') WHERE name='remote')", [], |r| r.get::<_,bool>(0))? {
        db.execute_batch("ALTER TABLE resolver_query_batches ADD COLUMN remote INTEGER NOT NULL DEFAULT 0")?;
    }
    db.execute_batch("CREATE TABLE IF NOT EXISTS resolver_resources(
        account TEXT NOT NULL,region TEXT NOT NULL,kind TEXT NOT NULL,id TEXT NOT NULL,
        document TEXT NOT NULL,tags TEXT NOT NULL DEFAULT '{}',request TEXT NOT NULL DEFAULT '{}',
        token TEXT,network_owner TEXT NOT NULL DEFAULT '',network TEXT NOT NULL DEFAULT '{}',
        PRIMARY KEY(account,region,kind,id));
        CREATE UNIQUE INDEX IF NOT EXISTS resolver_creator_token ON resolver_resources(account,region,kind,token) WHERE token IS NOT NULL;
        CREATE UNIQUE INDEX IF NOT EXISTS resolver_association ON resolver_resources(account,region,json_extract(document,'$.ResolverRuleId'),json_extract(document,'$.VPCId')) WHERE kind='association';
        CREATE INDEX IF NOT EXISTS resolver_query_log_vpc ON resolver_resources(account,region,json_extract(document,'$.ResourceId')) WHERE kind='query-log-config-association';
        CREATE TABLE IF NOT EXISTS resolver_firewall_domains(account TEXT NOT NULL,region TEXT NOT NULL,list_id TEXT NOT NULL,domain TEXT NOT NULL,PRIMARY KEY(account,region,list_id,domain));
        CREATE TABLE IF NOT EXISTS resolver_pages(token TEXT PRIMARY KEY,account TEXT NOT NULL,region TEXT NOT NULL,action TEXT NOT NULL,binding TEXT NOT NULL,last TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS resolver_network_intents(account TEXT NOT NULL,region TEXT NOT NULL,id TEXT NOT NULL,owner TEXT NOT NULL,request TEXT NOT NULL,release INTEGER NOT NULL DEFAULT 0,PRIMARY KEY(account,region,id));")?;
    Ok(())
}
fn invalid(message: impl Into<String>) -> Error {
    Error::new("InvalidParameterException", message)
}
fn missing() -> Error {
    Error::new(
        "ResourceNotFoundException",
        "Resource does not exist in this account and region",
    )
}
fn required<'a>(value: &'a Value, key: &str) -> Result<&'a str, Error> {
    value[key]
        .as_str()
        .filter(|v| !v.trim().is_empty())
        .ok_or_else(|| invalid(format!("{key} is required")))
}
fn text<'a>(value: &'a Value, key: &str) -> &'a str {
    value[key].as_str().unwrap_or_default()
}
fn now() -> String {
    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}
fn id(prefix: &str) -> String {
    format!(
        "{prefix}-{}",
        &uuid::Uuid::new_v4().simple().to_string()[..17]
    )
}
fn arn(ctx: &Context, kind: &str, id: &str) -> String {
    format!(
        "arn:{}:route53resolver:{}:{}:{kind}/{id}",
        ctx.partition(),
        ctx.region,
        ctx.account
    )
}
fn load(db: &Connection, ctx: &Context, kind: &str, id: &str) -> Result<Value, Error> {
    let raw:Option<String>=db.query_row("SELECT document FROM resolver_resources WHERE account=?1 AND region=?2 AND kind=?3 AND id=?4",params![ctx.account,ctx.region,kind,id],|r|r.get(0)).optional()?;
    Ok(serde_json::from_str(&raw.ok_or_else(missing)?)?)
}
fn save(
    db: &Connection,
    ctx: &Context,
    kind: &str,
    id: &str,
    document: &Value,
) -> Result<(), Error> {
    db.execute("UPDATE resolver_resources SET document=?5 WHERE account=?1 AND region=?2 AND kind=?3 AND id=?4",params![ctx.account,ctx.region,kind,id,document.to_string()])?;
    Ok(())
}
fn remove(db: &Connection, ctx: &Context, kind: &str, id: &str) -> Result<(), Error> {
    db.execute(
        "DELETE FROM resolver_resources WHERE account=?1 AND region=?2 AND kind=?3 AND id=?4",
        params![ctx.account, ctx.region, kind, id],
    )?;
    Ok(())
}
fn rows(db: &Connection, ctx: &Context, kind: &str) -> Result<Vec<Value>, Error> {
    let mut stmt=db.prepare("SELECT document FROM resolver_resources WHERE account=?1 AND region=?2 AND kind=?3 ORDER BY id")?;
    stmt.query_map(params![ctx.account, ctx.region, kind], |r| {
        r.get::<_, String>(0)
    })?
    .map(|r| Ok(serde_json::from_str(&r?)?))
    .collect()
}
fn tags(value: Option<&Value>, code: &str) -> Result<Value, Error> {
    let Some(value) = value else {
        return Ok(json!({}));
    };
    let values = value
        .as_array()
        .filter(|v| v.len() <= 200)
        .ok_or_else(|| Error::new(code, "Tags must contain at most 200 entries"))?;
    let mut result = serde_json::Map::new();
    for value in values {
        let key = value["Key"]
            .as_str()
            .filter(|v| !v.is_empty() && v.chars().count() <= 128);
        let content = value["Value"].as_str().filter(|v| v.chars().count() <= 256);
        let (Some(key), Some(content)) = (key, content) else {
            return Err(Error::new(
                code,
                "Each tag needs a Key of 1–128 characters and a Value of at most 256 characters",
            ));
        };
        result.insert(key.into(), json!(content));
    }
    Ok(Value::Object(result))
}
fn token(input: &Value) -> Result<Option<&str>, Error> {
    input
        .get("CreatorRequestId")
        .map(|v| {
            v.as_str()
                .filter(|v| !v.is_empty() && v.len() <= 255)
                .ok_or_else(|| invalid("Invalid CreatorRequestId"))
        })
        .transpose()
}
fn replay(
    db: &Connection,
    ctx: &Context,
    kind: &str,
    input: &Value,
    request: &Value,
) -> Result<Option<Value>, Error> {
    let Some(token) = token(input)? else {
        return Ok(None);
    };
    let old:Option<(String,String)>=db.query_row("SELECT document,request FROM resolver_resources WHERE account=?1 AND region=?2 AND kind=?3 AND token=?4",params![ctx.account,ctx.region,kind,token],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    old.map(|(document, old)| {
        if kind != "firewall-domain-list" && serde_json::from_str::<Value>(&old)? != *request {
            return Err(Error::new(
                "ResourceExistsException",
                "CreatorRequestId was used with different parameters",
            ));
        }
        Ok(serde_json::from_str(&document)?)
    })
    .transpose()
}
fn insert(
    db: &Connection,
    ctx: &Context,
    kind: &str,
    id: &str,
    doc: &Value,
    tags: &Value,
    input: &Value,
    request: &Value,
) -> Result<(), Error> {
    db.execute("INSERT INTO resolver_resources(account,region,kind,id,document,tags,token,request) VALUES(?1,?2,?3,?4,?5,?6,?7,?8)",params![ctx.account,ctx.region,kind,id,doc.to_string(),tags.to_string(),token(input)?,request.to_string()])?;
    Ok(())
}
fn selected(input: &Value, fields: &[&str]) -> Value {
    let mut result = json!({});
    for field in fields {
        if let Some(value) = input.get(field) {
            result[*field] = value.clone();
        }
    }
    result
}
fn domain(value: &str) -> Result<String, Error> {
    if value == "." {
        return Ok(".".into());
    }
    let name = value.trim_end_matches('.').to_ascii_lowercase();
    if name.is_empty()
        || name.len() > 253
        || name.split('.').any(|label| {
            label.is_empty()
                || label.len() > 63
                || label.starts_with('-')
                || label.ends_with('-')
                || !label
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
        })
    {
        return Err(invalid("Invalid DomainName"));
    }
    Ok(format!("{name}."))
}
fn targets(value: &Value) -> Result<(), Error> {
    let targets = value
        .as_array()
        .filter(|v| !v.is_empty() && v.len() <= 6)
        .ok_or_else(|| invalid("TargetIps requires one to six addresses"))?;
    for target in targets {
        let ipv4 = target
            .get("Ip")
            .map(|v| {
                v.as_str()
                    .and_then(|v| v.parse::<std::net::Ipv4Addr>().ok())
                    .ok_or_else(|| invalid("Invalid target IPv4 address"))
            })
            .transpose()?;
        let ipv6 = target
            .get("Ipv6")
            .map(|v| {
                v.as_str()
                    .and_then(|v| v.parse::<std::net::Ipv6Addr>().ok())
                    .ok_or_else(|| invalid("Invalid target IPv6 address"))
            })
            .transpose()?;
        if ipv4.is_none() && ipv6.is_none() {
            return Err(invalid("A target IP address is required"));
        }
        if target
            .get("Port")
            .is_some_and(|v| v.as_u64().is_none_or(|v| v == 0 || v > 65535))
        {
            return Err(invalid("Invalid target port"));
        }
        if target.get("Protocol").is_some_and(|v| v != "Do53") {
            return Err(Error::unsupported("Resolver target DNS over HTTPS"));
        }
    }
    Ok(())
}
fn filtered(mut rows: Vec<Value>, input: &Value) -> Result<Vec<Value>, Error> {
    let Some(filters) = input.get("Filters") else {
        return Ok(rows);
    };
    let filters = filters
        .as_array()
        .ok_or_else(|| invalid("Filters must be a list"))?;
    for filter in filters {
        let name = required(filter, "Name")?
            .replace('_', "")
            .to_ascii_lowercase();
        let values = filter["Values"]
            .as_array()
            .filter(|v| !v.is_empty() && v.iter().all(Value::is_string))
            .ok_or_else(|| invalid("Filter Values must contain strings"))?;
        let field = match name.as_str() {
            "id" => "Id",
            "name" => "Name",
            "creatorrequestid" => "CreatorRequestId",
            "domainname" => "DomainName",
            "resolverendpointid" => "ResolverEndpointId",
            "status" => "Status",
            "type" => "RuleType",
            "direction" => "Direction",
            "hostvpcid" => "HostVPCId",
            "vpcid" => "VPCId",
            "resolverruleid" => "ResolverRuleId",
            "ownerid" => "OwnerId",
            "resourceid" => "ResourceId",
            "validationstatus" => "ValidationStatus",
            _ => continue,
        };
        rows.retain(|row| {
            values.iter().any(|v| {
                if field == "DomainName" {
                    domain(text(row, field)).ok() == domain(v.as_str().unwrap()).ok()
                } else {
                    row[field] == *v
                }
            })
        });
    }
    Ok(rows)
}
fn page(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
    member: &str,
    key: &str,
    mut rows: Vec<Value>,
) -> Result<Value, Error> {
    let max = input
        .get("MaxResults")
        .map(|v| {
            v.as_u64()
                .filter(|v| *v >= 1 && *v <= 100)
                .ok_or_else(|| invalid("MaxResults must be between 1 and 100"))
        })
        .transpose()?
        .unwrap_or(100) as usize;
    let mut binding = input.clone();
    if let Some(map) = binding.as_object_mut() {
        map.remove("MaxResults");
        map.remove("NextToken");
    }
    let last = if let Some(token) = input.get("NextToken") {
        let saved:Option<String>=db.query_row("SELECT last FROM resolver_pages WHERE token=?1 AND account=?2 AND region=?3 AND action=?4 AND binding=?5",params![token.as_str().ok_or_else(||invalid("Invalid NextToken"))?,ctx.account,ctx.region,action,binding.to_string()],|r|r.get(0)).optional()?;
        saved.ok_or_else(|| {
            Error::new(
                "InvalidNextTokenException",
                "NextToken does not match this request",
            )
        })?
    } else {
        String::new()
    };
    let query_logs = matches!(action, "ListResolverQueryLogConfigs" | "ListResolverQueryLogConfigAssociations");
    let descending = query_logs && input["SortOrder"] == "DESCENDING";
    // A non-unique sort field needs the resource ID as a stable tie breaker.
    let cursor = |row: &Value| {
        if query_logs && key != "Id" {
            let id = text(row, "Id");
            if key == "AssociationCount" {
                format!("{:020}\0{id}", row[key].as_u64().unwrap_or_default())
            } else {
                format!("{}\0{id}", text(row, key))
            }
        } else {
            text(row, key).to_owned()
        }
    };
    if query_logs {
        rows.sort_by_cached_key(cursor);
    } else {
        rows.sort_by(|a, b| text(a, key).cmp(text(b, key)));
    }
    if descending {
        rows.reverse();
    }
    if !last.is_empty() {
        rows.retain(|r| if descending { cursor(r) < last } else { cursor(r) > last });
    }
    let more = rows.len() > max;
    rows.truncate(max);
    let mut output = json!({});
    if more {
        let token = uuid::Uuid::new_v4().simple().to_string();
        let last = cursor(rows.last().unwrap());
        db.execute("INSERT INTO resolver_pages(token,account,region,action,binding,last) VALUES(?1,?2,?3,?4,?5,?6)",params![token,ctx.account,ctx.region,action,binding.to_string(),last])?;
        output["NextToken"] = json!(token);
    }
    output[member] = json!(rows);
    Ok(output)
}
fn managed(ctx: &Context) -> Vec<Value> {
    ["AWSManagedDomainsAggregateThreatList","AWSManagedDomainsAmazonGuardDutyThreatList","AWSManagedDomainsBotnetCommandandControl","AWSManagedDomainsMalwareDomainList"].iter().map(|name|{
        let digest=format!("{:x}",Sha256::digest(format!("{}|{name}",ctx.region)));let id=format!("rslvr-fdl-{}",&digest[..17]);
        json!({"Id":id,"Arn":format!("arn:{}:route53resolver:{}::firewall-domain-list/{id}",ctx.partition(),ctx.region),"Name":name,"CreatorRequestId":"AWSManaged","ManagedOwnerName":"Route 53 Resolver DNS Firewall","Status":"COMPLETE","DomainCount":0})
    }).collect()
}

pub async fn handle(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
    services: Option<&Discovery>,
) -> Result<Value, Error> {
    if matches!(action, "GetResolverConfig" | "ListResolverConfigs" | "UpdateResolverConfig") {
        return config::handle(store, ctx, action, input, services).await;
    }
    if action == "CreateResolverQueryLogConfig" {
        return query_logs::create(store, ctx, input, services).await;
    }
    if action.contains("ResolverEndpoint") {
        return endpoints::handle(store, ctx, action, input, services).await;
    }
    if matches!(
        action,
        "GetResolverDnssecConfig" | "UpdateResolverDnssecConfig" | "AssociateResolverRule"
            | "AssociateResolverQueryLogConfig"
    ) {
        endpoints::vpc(
            store,
            ctx,
            required(
                input,
                if action == "AssociateResolverRule" {
                    "VPCId"
                } else {
                    "ResourceId"
                },
            )?,
            services,
        )
        .await?;
    }
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let result = control(&tx, ctx, action, input)?;
    tx.commit()?;
    Ok(result)
}
fn control(db: &Connection, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    match action {
        "CreateOutpostResolver" | "GetOutpostResolver" | "ListOutpostResolvers"
        | "UpdateOutpostResolver" | "DeleteOutpostResolver" => outpost::handle(db, ctx, action, input),
        "GetResolverQueryLogConfig"
        | "DeleteResolverQueryLogConfig" | "ListResolverQueryLogConfigs"
        | "AssociateResolverQueryLogConfig" | "DisassociateResolverQueryLogConfig"
        | "GetResolverQueryLogConfigAssociation" | "ListResolverQueryLogConfigAssociations" => {
            query_logs::handle(db, ctx, action, input)
        }
        "CreateFirewallDomainList" | "CreateResolverRule" => {
            let firewall = action == "CreateFirewallDomainList";
            let kind = if firewall {
                "firewall-domain-list"
            } else {
                "resolver-rule"
            };
            let parsed_tags = tags(
                input.get("Tags"),
                if firewall {
                    "ValidationException"
                } else {
                    "InvalidParameterException"
                },
            )?;
            if firewall {
                required(input, "Name")
                    .map_err(|e| Error::new("ValidationException", e.message))?;
            } else {
                if !["FORWARD", "SYSTEM", "RECURSIVE", "DELEGATE"]
                    .contains(&required(input, "RuleType")?)
                {
                    return Err(invalid("Invalid RuleType"));
                }
                domain(required(input, "DomainName")?)?;
                if let Some(value) = input.get("TargetIps") {
                    targets(value)?;
                }
                if input["RuleType"] == "FORWARD" {
                    required(input, "ResolverEndpointId")?;
                    targets(&input["TargetIps"])?;
                }
            }
            let request = selected(
                input,
                if firewall {
                    &["Name"][..]
                } else {
                    &[
                        "Name",
                        "RuleType",
                        "DomainName",
                        "TargetIps",
                        "ResolverEndpointId",
                    ][..]
                },
            );
            if let Some(old) = replay(db, ctx, kind, input, &request)? {
                return Ok(json!({if firewall{"FirewallDomainList"}else{"ResolverRule"}:old}));
            }
            let id = id(if firewall { "rslvr-fdl" } else { "rslvr-rr" });
            let time = now();
            let mut doc = json!({"Id":id,"Arn":arn(ctx,kind,&id),"Status":"COMPLETE","CreationTime":time,"ModificationTime":time});
            for (key, value) in request.as_object().unwrap() {
                doc[key] = value.clone();
            }
            if let Some(token) = token(input)? {
                doc["CreatorRequestId"] = json!(token);
            }
            if firewall {
                doc["DomainCount"] = json!(0);
            } else {
                doc["OwnerId"] = json!(ctx.account);
                doc["ShareStatus"] = json!("NOT_SHARED");
            }
            insert(db, ctx, kind, &id, &doc, &parsed_tags, input, &request)?;
            Ok(json!({if firewall{"FirewallDomainList"}else{"ResolverRule"}:doc}))
        }
        "GetFirewallDomainList" | "GetResolverRule" | "GetResolverRuleAssociation" => {
            let (kind, field, member) = match action {
                "GetFirewallDomainList" => (
                    "firewall-domain-list",
                    "FirewallDomainListId",
                    "FirewallDomainList",
                ),
                "GetResolverRule" => ("resolver-rule", "ResolverRuleId", "ResolverRule"),
                _ => (
                    "association",
                    "ResolverRuleAssociationId",
                    "ResolverRuleAssociation",
                ),
            };
            let id = required(input, field)?;
            let doc = if kind == "firewall-domain-list" {
                managed(ctx)
                    .into_iter()
                    .find(|v| v["Id"] == id)
                    .map(Ok)
                    .unwrap_or_else(|| load(db, ctx, kind, id))?
            } else {
                load(db, ctx, kind, id)?
            };
            Ok(json!({member:doc}))
        }
        "ListFirewallDomainLists"
        | "ListResolverRules"
        | "ListResolverRuleAssociations"
        | "ListResolverDnssecConfigs" => {
            let (kind, member) = match action {
                "ListFirewallDomainLists" => ("firewall-domain-list", "FirewallDomainLists"),
                "ListResolverRules" => ("resolver-rule", "ResolverRules"),
                "ListResolverRuleAssociations" => ("association", "ResolverRuleAssociations"),
                _ => ("dnssec", "ResolverDnssecConfigs"),
            };
            let mut values = rows(db, ctx, kind)?;
            if kind == "firewall-domain-list" {
                values.extend(managed(ctx));
            }
            if kind == "dnssec" {
                values.retain(|v| v["ValidationStatus"] != "DISABLED");
            }
            page(
                db,
                ctx,
                action,
                input,
                member,
                "Id",
                filtered(values, input)?,
            )
        }
        "ListFirewallDomains" => {
            let id = required(input, "FirewallDomainListId")?;
            if !managed(ctx).iter().any(|v| v["Id"] == id) {
                load(db, ctx, "firewall-domain-list", id)?;
            }
            let mut stmt = db.prepare("SELECT domain FROM resolver_firewall_domains WHERE account=?1 AND region=?2 AND list_id=?3 ORDER BY domain")?;
            let values = stmt
                .query_map(params![ctx.account, ctx.region, id], |r| {
                    r.get::<_, String>(0)
                })?
                .map(|v| v.map(|v| json!({"Domain":v})))
                .collect::<Result<Vec<_>, _>>()?;
            let mut result = page(db, ctx, action, input, "Domains", "Domain", values)?;
            result["Domains"] = result["Domains"]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| v["Domain"].clone())
                .collect();
            Ok(result)
        }
        "UpdateFirewallDomains" => {
            let id = required(input, "FirewallDomainListId")?;
            let mut doc = load(db, ctx, "firewall-domain-list", id)?;
            let operation = required(input, "Operation")?;
            if !["ADD", "REMOVE", "REPLACE"].contains(&operation) {
                return Err(Error::new(
                    "ValidationException",
                    "Operation must be ADD, REMOVE or REPLACE",
                ));
            }
            let values = input["Domains"]
                .as_array()
                .filter(|v| v.len() <= 1000)
                .ok_or_else(|| {
                    Error::new(
                        "ValidationException",
                        "Domains must contain at most 1000 domain names",
                    )
                })?;
            let mut domains = Vec::new();
            for value in values {
                let value = value
                    .as_str()
                    .ok_or_else(|| Error::new("ValidationException", "Invalid domain name"))?;
                let wildcard = value.starts_with("*.");
                let name = domain(value.strip_prefix("*.").unwrap_or(value))
                    .map_err(|e| Error::new("ValidationException", e.message))?;
                if name == "." {
                    return Err(Error::new("ValidationException", "Invalid domain name"));
                }
                domains.push(format!(
                    "{}{}",
                    if wildcard { "*." } else { "" },
                    name.trim_end_matches('.')
                ));
            }
            if operation == "REPLACE" {
                db.execute("DELETE FROM resolver_firewall_domains WHERE account=?1 AND region=?2 AND list_id=?3",params![ctx.account,ctx.region,id])?;
            }
            for domain in domains {
                db.execute(if operation == "REMOVE" {
                    "DELETE FROM resolver_firewall_domains WHERE account=?1 AND region=?2 AND list_id=?3 AND domain=?4"
                } else {
                    "INSERT OR IGNORE INTO resolver_firewall_domains(account,region,list_id,domain) VALUES(?1,?2,?3,?4)"
                },params![ctx.account,ctx.region,id,domain])?;
            }
            let count:i64 = db.query_row("SELECT count(*) FROM resolver_firewall_domains WHERE account=?1 AND region=?2 AND list_id=?3",params![ctx.account,ctx.region,id],|r|r.get(0))?;
            doc["DomainCount"] = json!(count);
            doc["ModificationTime"] = json!(now());
            save(db, ctx, "firewall-domain-list", id, &doc)?;
            Ok(selected(&doc, &["Id", "Name", "Status", "StatusMessage"]))
        }
        "DeleteFirewallDomainList" | "DeleteResolverRule" => {
            let (kind, field, member) = if action == "DeleteResolverRule" {
                ("resolver-rule", "ResolverRuleId", "ResolverRule")
            } else {
                (
                    "firewall-domain-list",
                    "FirewallDomainListId",
                    "FirewallDomainList",
                )
            };
            let id = required(input, field)?;
            let mut doc = load(db, ctx, kind, id)?;
            if kind == "resolver-rule"
                && rows(db, ctx, "association")?
                    .iter()
                    .any(|v| v["ResolverRuleId"] == id)
            {
                return Err(Error::new(
                    "ResourceInUseException",
                    "Disassociate the rule from every VPC before deleting it",
                ));
            }
            if kind == "firewall-domain-list" {
                db.execute("DELETE FROM resolver_firewall_domains WHERE account=?1 AND region=?2 AND list_id=?3",params![ctx.account,ctx.region,id])?;
            }
            remove(db, ctx, kind, id)?;
            doc["Status"] = json!("DELETING");
            Ok(json!({member:doc}))
        }
        "UpdateResolverRule" => {
            let id = required(input, "ResolverRuleId")?;
            let mut doc = load(db, ctx, "resolver-rule", id)?;
            let config = input["Config"]
                .as_object()
                .ok_or_else(|| invalid("Config is required"))?;
            if let Some(value) = config.get("TargetIps") {
                targets(value)?;
            }
            for field in ["Name", "TargetIps", "ResolverEndpointId"] {
                if let Some(value) = config.get(field) {
                    doc[field] = value.clone();
                }
            }
            doc["ModificationTime"] = json!(now());
            save(db, ctx, "resolver-rule", id, &doc)?;
            Ok(json!({"ResolverRule":doc}))
        }
        "AssociateResolverRule" => {
            let rule = required(input, "ResolverRuleId")?;
            let vpc = required(input, "VPCId")?;
            load(db, ctx, "resolver-rule", rule)?;
            if let Some(old) = rows(db, ctx, "association")?
                .into_iter()
                .find(|r| r["ResolverRuleId"] == rule && r["VPCId"] == vpc)
            {
                return Ok(json!({"ResolverRuleAssociation":old}));
            }
            let id = id("rslvr-rrassoc");
            let mut doc = json!({"Id":id,"ResolverRuleId":rule,"VPCId":vpc,"Status":"COMPLETE"});
            if let Some(name) = input.get("Name") {
                doc["Name"] = name.clone();
            }
            insert(
                db,
                ctx,
                "association",
                &id,
                &doc,
                &json!({}),
                &json!({}),
                &json!({}),
            )?;
            Ok(json!({"ResolverRuleAssociation":doc}))
        }
        "DisassociateResolverRule" => {
            let rule = required(input, "ResolverRuleId")?;
            let vpc = required(input, "VPCId")?;
            let mut doc = rows(db, ctx, "association")?
                .into_iter()
                .find(|r| r["ResolverRuleId"] == rule && r["VPCId"] == vpc)
                .ok_or_else(missing)?;
            remove(db, ctx, "association", required(&doc, "Id")?)?;
            doc["Status"] = json!("DELETING");
            Ok(json!({"ResolverRuleAssociation":doc}))
        }
        "GetResolverDnssecConfig" | "UpdateResolverDnssecConfig" => {
            let vpc = required(input, "ResourceId")?;
            let validation = if action == "UpdateResolverDnssecConfig" {
                Some(match required(input, "Validation")? {
                    "ENABLE" => "ENABLED",
                    "DISABLE" => "DISABLED",
                    "USE_LOCAL_RESOURCE_SETTING" => "USE_LOCAL_RESOURCE_SETTING",
                    _ => return Err(invalid("Invalid Validation")),
                })
            } else {
                None
            };
            let mut doc = match load(db, ctx, "dnssec", vpc) {
                Ok(doc) => doc,
                Err(e) if e.code == "ResourceNotFoundException" => {
                    let doc = json!({"Id":id("rdsc"),"OwnerId":ctx.account,"ResourceId":vpc,"ValidationStatus":"DISABLED"});
                    insert(
                        db,
                        ctx,
                        "dnssec",
                        vpc,
                        &doc,
                        &json!({}),
                        &json!({}),
                        &json!({}),
                    )?;
                    doc
                }
                Err(e) => return Err(e),
            };
            if let Some(status) = validation {
                doc["ValidationStatus"] = json!(status);
                save(db, ctx, "dnssec", vpc, &doc)?;
            }
            Ok(json!({"ResolverDNSSECConfig":doc}))
        }
        "TagResource" | "UntagResource" | "ListTagsForResource" => {
            let resource = required(input, "ResourceArn")?;
            let prefix = arn(ctx, "", "").trim_end_matches('/').to_owned();
            let (kind, id) = resource
                .strip_prefix(&prefix)
                .and_then(|s| s.split_once('/'))
                .filter(|(kind, _)| {
                    ["resolver-rule", "resolver-endpoint", "firewall-domain-list", "resolver-query-log-config", "outpost-resolver"].contains(kind)
                })
                .ok_or_else(missing)?;
            if load(db, ctx, kind, id)?["Arn"] != resource {
                return Err(missing());
            }
            let raw:String=db.query_row("SELECT tags FROM resolver_resources WHERE account=?1 AND region=?2 AND kind=?3 AND id=?4",params![ctx.account,ctx.region,kind,id],|r|r.get(0))?;
            let mut saved: Value = serde_json::from_str(&raw)?;
            if action == "TagResource" {
                let value = input
                    .get("Tags")
                    .ok_or_else(|| invalid("Tags is required"))?;
                if value.as_array().is_some_and(|v| v.len() > 200) {
                    return Err(invalid("At most 200 tags per request"));
                }
                let added = tags(Some(value), "InvalidTagException")?;
                for (key, value) in added.as_object().unwrap() {
                    saved[key] = value.clone();
                }
            } else if action == "UntagResource" {
                let keys = input["TagKeys"]
                    .as_array()
                    .filter(|v| v.len() <= 200)
                    .ok_or_else(|| invalid("TagKeys must contain at most 200 strings"))?;
                for key in keys {
                    saved.as_object_mut().unwrap().remove(
                        key.as_str()
                            .ok_or_else(|| invalid("Tag keys must be strings"))?,
                    );
                }
            } else {
                let values = saved
                    .as_object()
                    .unwrap()
                    .iter()
                    .map(|(key, value)| json!({"Key":key,"Value":value}))
                    .collect();
                return page(db, ctx, action, input, "Tags", "Key", values);
            }
            db.execute("UPDATE resolver_resources SET tags=?5 WHERE account=?1 AND region=?2 AND kind=?3 AND id=?4",params![ctx.account,ctx.region,kind,id,saved.to_string()])?;
            Ok(json!({}))
        }
        _ => Err(Error::unsupported(action)),
    }
}

//! Persistent EFS metadata and native directory replication. Mount targets do not serve NFS.
use crate::{Context, Error, Store};
use axum::http::StatusCode;
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
mod wire;
mod replication;
pub use replication::{native_path,reconcile};
pub use wire::{http, is_request, router};

pub(crate) fn migrate(db: &Connection) -> Result<(), Error> {
    db.execute_batch("CREATE TABLE IF NOT EXISTS efs_resources(account TEXT NOT NULL,region TEXT NOT NULL,id TEXT NOT NULL,kind TEXT NOT NULL,parent TEXT,token TEXT,document TEXT NOT NULL,settings TEXT NOT NULL,PRIMARY KEY(account,region,id),UNIQUE(account,region,kind,token));
        CREATE INDEX IF NOT EXISTS efs_children ON efs_resources(account,region,parent);
        CREATE TABLE IF NOT EXISTS efs_cursors(token TEXT PRIMARY KEY,scope TEXT NOT NULL,cursor TEXT NOT NULL);")?;
    db.execute_batch("CREATE TABLE IF NOT EXISTS efs_replications(account TEXT NOT NULL,source_region TEXT NOT NULL,source_id TEXT NOT NULL,destination_region TEXT NOT NULL,destination_id TEXT NOT NULL,document TEXT NOT NULL,signature TEXT NOT NULL DEFAULT '',PRIMARY KEY(account,source_region,source_id),UNIQUE(account,destination_region,destination_id));
        CREATE TABLE IF NOT EXISTS efs_deletions(account TEXT NOT NULL,region TEXT NOT NULL,id TEXT NOT NULL,PRIMARY KEY(account,region,id));
        CREATE TABLE IF NOT EXISTS efs_preferences(account TEXT NOT NULL,region TEXT NOT NULL,document TEXT NOT NULL,PRIMARY KEY(account,region));")?;
    Ok(())
}
fn bad(message: impl Into<String>) -> Error {
    Error::new("BadRequest", message)
}
fn error(code: &str, status: StatusCode, message: impl Into<String>) -> Error {
    let mut e = Error::new(code, message);
    e.status = status;
    e
}
fn text<'a>(v: &'a Value, key: &str) -> Result<Option<&'a str>, Error> {
    match v.get(key).filter(|v| !v.is_null()) {
        None => Ok(None),
        Some(v) => v
            .as_str()
            .map(Some)
            .ok_or_else(|| bad(format!("{key} must be a string."))),
    }
}
fn required<'a>(v: &'a Value, key: &str) -> Result<&'a str, Error> {
    text(v, key)?
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| bad(format!("{key} is required.")))
}
fn enumeration<'a>(v: &'a Value, key: &str, allowed: &[&str]) -> Result<Option<&'a str>, Error> {
    let value = text(v, key)?;
    if value.is_some_and(|s| !allowed.contains(&s)) {
        return Err(bad(format!("Invalid {key}.")));
    }
    Ok(value)
}
fn array(v: &Value, key: &str) -> Result<Vec<Value>, Error> {
    match v.get(key).filter(|v| !v.is_null()) {
        None => Ok(vec![]),
        Some(v) => v
            .as_array()
            .cloned()
            .ok_or_else(|| bad(format!("{key} must be an array."))),
    }
}
fn strings(v: &Value, key: &str) -> Result<Vec<Value>, Error> {
    let values = array(v, key)?;
    if values.iter().any(|v| !v.is_string()) {
        return Err(bad(format!("{key} must contain strings.")));
    }
    Ok(values)
}
fn tags(v: &Value) -> Result<Vec<Value>, Error> {
    let mut result: Vec<Value> = vec![];
    for tag in array(v, "Tags")? {
        let key = required(&tag, "Key")?;
        let value = text(&tag, "Value")?.unwrap_or("");
        if key.chars().count() > 128 || value.chars().count() > 256 {
            return Err(bad("Invalid tag length."));
        }
        result.retain(|v| v["Key"] != key);
        result.push(json!({"Key":key,"Value":value}));
    }
    Ok(result)
}
fn name(doc: &mut Value) {
    let name = doc["Tags"]
        .as_array()
        .and_then(|ts| ts.iter().find(|t| t["Key"] == "Name"))
        .map(|t| t["Value"].clone());
    doc.as_object_mut().unwrap().remove("Name");
    if let Some(name) = name {
        doc["Name"] = name;
    }
}
fn absent(id: &str) -> Error {
    let (code, kind) = if id.starts_with("fsap-") {
        ("AccessPointNotFound", "Access point")
    } else if id.starts_with("fsmt-") {
        ("MountTargetNotFound", "Mount target")
    } else {
        ("FileSystemNotFound", "File system")
    };
    error(
        code,
        StatusCode::NOT_FOUND,
        format!("{kind} {id} does not exist."),
    )
}
fn get(db: &Connection, ctx: &Context, id: &str) -> Result<(Value, Value), Error> {
    let row: Option<(String, String)> = db
        .query_row(
            "SELECT document,settings FROM efs_resources WHERE account=?1 AND region=?2 AND id=?3",
            params![ctx.account, ctx.region, id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let (doc, settings) = row.ok_or_else(|| absent(id))?;
    let mut doc: Value = serde_json::from_str(&doc)?;
    if doc.get("Tags").is_some() {
        name(&mut doc);
    }
    Ok((doc, serde_json::from_str(&settings)?))
}
fn filesystem(db: &Connection, ctx: &Context, id: &str) -> Result<(Value, Value), Error> {
    if !id.starts_with("fs-") {
        return Err(absent(id));
    }
    get(db, ctx, id)
}
fn save(
    db: &Connection,
    ctx: &Context,
    id: &str,
    doc: &Value,
    settings: &Value,
) -> Result<(), Error> {
    db.execute(
        "UPDATE efs_resources SET document=?4,settings=?5 WHERE account=?1 AND region=?2 AND id=?3",
        params![
            ctx.account,
            ctx.region,
            id,
            doc.to_string(),
            settings.to_string()
        ],
    )?;
    Ok(())
}
fn insert(
    db: &Connection,
    ctx: &Context,
    kind: &str,
    doc: &Value,
    settings: Value,
) -> Result<(), Error> {
    let (id, token, parent) = match kind {
        "fs" => (
            doc["FileSystemId"].as_str(),
            doc["CreationToken"].as_str(),
            None,
        ),
        "ap" => (
            doc["AccessPointId"].as_str(),
            doc["ClientToken"].as_str(),
            doc["FileSystemId"].as_str(),
        ),
        _ => (
            doc["MountTargetId"].as_str(),
            None,
            doc["FileSystemId"].as_str(),
        ),
    };
    db.execute("INSERT INTO efs_resources(account,region,id,kind,parent,token,document,settings) VALUES(?1,?2,?3,?4,?5,?6,?7,?8)",params![ctx.account,ctx.region,id,kind,parent,token,doc.to_string(),settings.to_string()])?;
    Ok(())
}
fn duplicate(db: &Connection, ctx: &Context, kind: &str, token: &str) -> Result<(), Error> {
    let id: Option<String> = db
        .query_row(
            "SELECT id FROM efs_resources WHERE account=?1 AND region=?2 AND kind=?3 AND token=?4",
            params![ctx.account, ctx.region, kind, token],
            |r| r.get(0),
        )
        .optional()?;
    if let Some(id) = id {
        let (code, member, message) = if kind == "fs" {
            (
                "FileSystemAlreadyExists",
                "FileSystemId",
                format!("File system with creation token {token} already exists."),
            )
        } else {
            (
                "AccessPointAlreadyExists",
                "AccessPointId",
                format!("Access point with client token {token} already exists."),
            )
        };
        let mut e = error(code, StatusCode::CONFLICT, message);
        e.details.insert(member.into(), json!(id));
        return Err(e);
    }
    Ok(())
}
fn identifier(prefix: &str) -> String {
    format!(
        "{prefix}-{}",
        &uuid::Uuid::new_v4().simple().to_string()[..17]
    )
}
fn zone_id(region: &str, zone: &str) -> String {
    let parts: Vec<_> = region.split('-').collect();
    let mut prefix = parts[0].to_owned();
    let mut known = parts.len() >= 3;
    if known {
        for part in &parts[1..parts.len() - 1] {
            prefix.push_str(match *part {
                "north" => "n",
                "south" => "s",
                "east" => "e",
                "west" => "w",
                "central" => "c",
                "northeast" => "ne",
                "northwest" => "nw",
                "southeast" => "se",
                "southwest" => "sw",
                "gov" => "g",
                _ => {
                    known = false;
                    ""
                }
            });
        }
        prefix.push_str(parts.last().unwrap());
    }
    if !known {
        prefix = region.into();
    }
    let index = zone
        .strip_prefix(region)
        .filter(|s| s.len() == 1)
        .and_then(|s| s.bytes().next())
        .map(|b| b.to_ascii_lowercase())
        .filter(u8::is_ascii_lowercase)
        .map(|b| b - b'a' + 1)
        .unwrap_or(1);
    format!("{prefix}-az{index}")
}
fn copy(input: &Value, doc: &mut Value, fields: &[&str]) {
    for key in fields {
        if let Some(v) = input.get(*key).filter(|v| !v.is_null()) {
            doc[*key] = v.clone();
        }
    }
}
fn throughput(input: &Value, doc: &mut Value) -> Result<(), Error> {
    if let Some(mode) = enumeration(
        input,
        "ThroughputMode",
        &["bursting", "provisioned", "elastic"],
    )? {
        doc["ThroughputMode"] = json!(mode);
        if mode != "provisioned" {
            doc.as_object_mut()
                .unwrap()
                .remove("ProvisionedThroughputInMibps");
        }
    }
    if let Some(value) = input
        .get("ProvisionedThroughputInMibps")
        .filter(|v| !v.is_null())
    {
        if doc["ThroughputMode"] != "provisioned" {
            return Err(bad(
                "ProvisionedThroughputInMibps is only valid with PROVISIONED throughput mode.",
            ));
        }
        if !value.as_f64().is_some_and(|v| v > 0.0 && v.is_finite()) {
            return Err(bad("ProvisionedThroughputInMibps must be positive."));
        }
        doc["ProvisionedThroughputInMibps"] = value.clone();
    }
    Ok(())
}
fn listing(db: &Connection, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    let (kind, member, id_key) = match action {
        "DescribeFileSystems" => ("fs", "FileSystems", "FileSystemId"),
        "DescribeMountTargets" => ("mt", "MountTargets", "MountTargetId"),
        _ => ("ap", "AccessPoints", "AccessPointId"),
    };
    let fs = text(input, "FileSystemId")?;
    let id = text(input, id_key)?;
    let token = text(input, "CreationToken")?;
    let ap = text(input, "AccessPointId")?;
    if kind == "mt" && fs.is_none() && id.is_none() && ap.is_none() {
        return Err(bad(
            "One of FileSystemId, MountTargetId, or AccessPointId must be specified.",
        ));
    }
    let ap_fs = if kind == "mt" {
        ap.map(|id| {
            get(db, ctx, id).map(|(v, _)| v["FileSystemId"].as_str().unwrap_or("").to_owned())
        })
        .transpose()
    } else {
        Ok(None)
    };
    let ap_fs = match ap_fs {
        Ok(v) => v,
        Err(e) if e.code == "AccessPointNotFound" => Some(String::new()),
        Err(e) => return Err(e),
    };
    let rows=db.prepare("SELECT document FROM efs_resources WHERE account=?1 AND region=?2 AND kind=?3 ORDER BY id")?.query_map(params![ctx.account,ctx.region,kind],|r|r.get::<_,String>(0))?.collect::<Result<Vec<_>,_>>()?;
    let mut items = Vec::new();
    for raw in rows {
        let mut doc: Value = serde_json::from_str(&raw)?;
        if fs.is_some_and(|s| doc["FileSystemId"] != s)
            || id.is_some_and(|s| doc[id_key] != s)
            || (kind == "fs" && token.is_some_and(|s| doc["CreationToken"] != s))
            || ap_fs.as_ref().is_some_and(|s| doc["FileSystemId"] != *s)
        {
            continue;
        }
        if doc.get("Tags").is_some() {
            name(&mut doc);
        }
        items.push(doc);
    }
    if kind == "fs"
        && items.is_empty()
        && let Some(id) = fs.or(token)
    {
        return Err(absent(id));
    }
    page(db, ctx, action, input, items, id_key, member, kind == "ap")
}
fn page(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
    mut items: Vec<Value>,
    key: &str,
    member: &str,
    opaque: bool,
) -> Result<Value, Error> {
    let limit_key = if opaque { "MaxResults" } else { "MaxItems" };
    let limit = input
        .get(limit_key)
        .filter(|v| !v.is_null())
        .map(|v| {
            v.as_u64()
                .filter(|v| *v > 0 && *v <= i32::MAX as u64)
                .ok_or_else(|| bad(format!("{limit_key} must be at least 1.")))
        })
        .transpose()?
        .unwrap_or(if action == "DescribeMountTargets" {
            1000
        } else {
            100
        }) as usize;
    let token_key = if opaque { "NextToken" } else { "Marker" };
    let token = text(input, token_key)?;
    let scope = json!([
        ctx.account,
        ctx.region,
        action,
        input["FileSystemId"],
        input["AccessPointId"],
        input["ResourceId"]
    ])
    .to_string();
    let after = if opaque {
        if let Some(token) = token {
            if token.is_empty() || token.len() > 128 {
                return Err(bad("NextToken must be between 1 and 128 characters."));
            }
            db.query_row(
                "SELECT cursor FROM efs_cursors WHERE token=?1 AND scope=?2",
                params![token, scope],
                |r| r.get::<_, String>(0),
            )
            .optional()?
            .ok_or_else(|| bad("Invalid NextToken."))?
        } else {
            String::new()
        }
    } else {
        token.unwrap_or("").to_owned()
    };
    if opaque {
        items.sort_by(|a, b| a[key].as_str().cmp(&b[key].as_str()));
    }
    if action == "DescribeTags" {
        let start = items
            .iter()
            .position(|v| v[key] == after)
            .map(|i| i + 1)
            .unwrap_or(0);
        items.drain(..start);
    } else {
        items.retain(|v| v[key].as_str().unwrap_or("") > after.as_str());
    }
    let more = items.len() > limit;
    items.truncate(limit);
    let mut result = json!({member:items});
    if !opaque && let Some(token) = token {
        result["Marker"] = json!(token);
    }
    if more {
        let after = result[member].as_array().unwrap().last().unwrap()[key]
            .as_str()
            .unwrap();
        let next = if opaque {
            let token = uuid::Uuid::new_v4().to_string();
            db.execute(
                "INSERT INTO efs_cursors(token,scope,cursor) VALUES(?1,?2,?3)",
                params![token, scope, after],
            )?;
            token
        } else {
            after.to_owned()
        };
        result[if opaque { "NextToken" } else { "NextMarker" }] = json!(next);
    }
    Ok(result)
}
/// Execute one EFS operation, committing dependencies, counters and metadata together.
pub fn handle(store: &Store, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    if !input.is_object() {
        return Err(bad("Request must be a JSON object."));
    }
    if matches!(action,"CreateReplicationConfiguration"|"DeleteReplicationConfiguration"|"DescribeReplicationConfigurations") {return replication::handle(store,ctx,action,input);}
    let _replication_lock=if matches!(action,"DeleteFileSystem"|"UpdateFileSystemProtection") {replication::lock(store,true)?}else{None};
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let output = match action {
        "DescribeAccountPreferences" | "PutAccountPreferences" => {
            if action=="PutAccountPreferences" {
                if required(input,"ResourceIdType")?!="LONG_ID" {return Err(bad("SHORT_ID preferences are no longer supported; use LONG_ID"));}
                tx.execute("INSERT INTO efs_preferences(account,region,document) VALUES(?1,?2,?3) ON CONFLICT(account,region) DO UPDATE SET document=excluded.document",params![ctx.account,ctx.region,json!({"ResourceIdType":"LONG_ID","Resources":["FILE_SYSTEM","MOUNT_TARGET"]}).to_string()])?;
            }
            if text(input,"NextToken")?.is_some() {return Err(bad("Invalid NextToken"));}
            if input.get("MaxResults").is_some_and(|v|!v.as_u64().is_some_and(|n|n>0)) {return Err(bad("Invalid MaxResults"));}
            let stored:Option<String>=tx.query_row("SELECT document FROM efs_preferences WHERE account=?1 AND region=?2",params![ctx.account,ctx.region],|r|r.get(0)).optional()?;
            json!({"ResourceIdPreference":stored.map(|s|serde_json::from_str::<Value>(&s)).transpose()?.unwrap_or(json!({"ResourceIdType":"LONG_ID","Resources":["FILE_SYSTEM","MOUNT_TARGET"]}))})
        }
        "CreateFileSystem" => {
            let token = text(input, "CreationToken")?
                .map(str::to_owned)
                .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
            duplicate(&tx, ctx, "fs", &token)?;
            let id = identifier("fs");
            let performance = enumeration(input, "PerformanceMode", &["generalPurpose", "maxIO"])?
                .unwrap_or("generalPurpose");
            let encrypted = input
                .get("Encrypted")
                .filter(|v| !v.is_null())
                .map(|v| {
                    v.as_bool()
                        .ok_or_else(|| bad("Encrypted must be a boolean."))
                })
                .transpose()?
                .unwrap_or(false);
            let mut doc = json!({"FileSystemId":id,"FileSystemArn":format!("arn:{}:elasticfilesystem:{}:{}:file-system/{id}",ctx.partition(),ctx.region,ctx.account),"CreationToken":token,"CreationTime":std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default().as_secs(),"OwnerId":ctx.account,"LifeCycleState":"available","NumberOfMountTargets":0,"PerformanceMode":performance,"ThroughputMode":"bursting","Encrypted":encrypted,"SizeInBytes":{"Value":0,"ValueInIA":0,"ValueInStandard":0},"FileSystemProtection":{"ReplicationOverwriteProtection":"ENABLED"},"Tags":tags(input)?});
            throughput(input, &mut doc)?;
            if let Some(key) = text(input, "KmsKeyId")? {
                doc["KmsKeyId"] = json!(key);
            }
            if let Some(zone) = text(input, "AvailabilityZoneName")? {
                doc["AvailabilityZoneName"] = json!(zone);
                doc["AvailabilityZoneId"] = json!(zone_id(&ctx.region, zone));
            }
            let backup = input
                .get("Backup")
                .filter(|v| !v.is_null())
                .map(|v| v.as_bool().ok_or_else(|| bad("Backup must be a boolean.")))
                .transpose()?
                .unwrap_or(true);
            name(&mut doc);
            insert(
                &tx,
                ctx,
                "fs",
                &doc,
                json!({"BackupPolicy":{"Status":if backup {"ENABLED"} else {"DISABLED"}},"LifecyclePolicies":[]}),
            )?;
            replication::create_root(&tx,ctx,&id)?;
            doc
        }
        "DescribeFileSystems" | "DescribeMountTargets" | "DescribeAccessPoints" => {
            listing(&tx, ctx, action, input)?
        }
        "UpdateFileSystem" | "UpdateFileSystemProtection" => {
            let id = required(input, "FileSystemId")?;
            let (mut doc, settings) = filesystem(&tx, ctx, id)?;
            let output = if action == "UpdateFileSystem" {
                throughput(input, &mut doc)?;
                doc.clone()
            } else {
                if let Some(value) = enumeration(
                    input,
                    "ReplicationOverwriteProtection",
                    &["ENABLED", "DISABLED"],
                )? {
                    if doc["FileSystemProtection"]["ReplicationOverwriteProtection"]=="REPLICATING" {return Err(error("FileSystemInUse",StatusCode::CONFLICT,"Delete replication before changing destination protection"));}
                    doc["FileSystemProtection"] = json!({"ReplicationOverwriteProtection":value});
                }
                doc["FileSystemProtection"].clone()
            };
            save(&tx, ctx, id, &doc, &settings)?;
            output
        }
        "DeleteFileSystem" => {
            let id = required(input, "FileSystemId")?;
            if replication::in_use(&tx,ctx,id)? || replication::mounted(&tx,ctx,id)? {return Err(error("FileSystemInUse",StatusCode::CONFLICT,"File system participates in replication or is mounted by an active native task"));}
            filesystem(&tx, ctx, id)?;
            if tx.query_row("SELECT EXISTS(SELECT 1 FROM efs_resources WHERE account=?1 AND region=?2 AND kind='mt' AND parent=?3)",params![ctx.account,ctx.region,id],|r|r.get::<_,bool>(0))? {return Err(error("FileSystemInUse",StatusCode::CONFLICT,format!("File system {id} is in use.")));}
            tx.execute("INSERT OR IGNORE INTO efs_deletions(account,region,id) VALUES(?1,?2,?3)",params![ctx.account,ctx.region,id])?;
            tx.execute(
                "DELETE FROM efs_resources WHERE account=?1 AND region=?2 AND (id=?3 OR parent=?3)",
                params![ctx.account, ctx.region, id],
            )?;
            json!({})
        }
        "CreateMountTarget" => {
            let subnet = required(input, "SubnetId")?;
            let mode = enumeration(
                input,
                "IpAddressType",
                &["IPV4_ONLY", "IPV6_ONLY", "DUAL_STACK"],
            )?
            .unwrap_or("IPV4_ONLY");
            let ipv4 = text(input, "IpAddress")?;
            let ipv6 = text(input, "Ipv6Address")?;
            if mode == "IPV6_ONLY" && ipv4.is_some() {
                return Err(bad(
                    "IpAddress cannot be specified when IpAddressType is IPV6_ONLY.",
                ));
            }
            if mode == "IPV4_ONLY" && ipv6.is_some() {
                return Err(bad(
                    "Ipv6Address cannot be specified when IpAddressType is IPV4_ONLY.",
                ));
            }
            let fs = required(input, "FileSystemId")?;
            let (mut parent, settings) = filesystem(&tx, ctx, fs)?;
            if tx.query_row("SELECT EXISTS(SELECT 1 FROM efs_resources WHERE account=?1 AND region=?2 AND kind='mt' AND parent=?3 AND json_extract(document,'$.SubnetId')=?4)",params![ctx.account,ctx.region,fs,subnet],|r|r.get::<_,bool>(0))? {return Err(error("MountTargetConflict",StatusCode::CONFLICT,"Mount target already exists in this subnet"));}
            let zone = format!("{}a", ctx.region);
            let mut doc = json!({"MountTargetId":identifier("fsmt"),"FileSystemId":fs,"SubnetId":subnet,"LifeCycleState":"available","VpcId":"vpc-12345678","AvailabilityZoneName":zone,"AvailabilityZoneId":zone_id(&ctx.region,&zone),"NetworkInterfaceId":identifier("eni"),"OwnerId":ctx.account,"SecurityGroups":strings(input,"SecurityGroups")?});
            if mode != "IPV6_ONLY" {
                doc["IpAddress"] = json!(ipv4.unwrap_or("10.0.0.10"));
            }
            if mode != "IPV4_ONLY" {
                doc["Ipv6Address"] = json!(ipv6.unwrap_or("2001:db8::10"));
            }
            copy(input, &mut doc, &["IpAddressType"]);
            parent["NumberOfMountTargets"] =
                json!(parent["NumberOfMountTargets"].as_u64().unwrap_or(0) + 1);
            save(&tx, ctx, fs, &parent, &settings)?;
            insert(&tx, ctx, "mt", &doc, json!({}))?;
            doc
        }
        "DeleteMountTarget"
        | "DescribeMountTargetSecurityGroups"
        | "ModifyMountTargetSecurityGroups" => {
            let id = required(input, "MountTargetId")?;
            if !id.starts_with("fsmt-") {
                return Err(bad("Invalid MountTargetId."));
            }
            let (mut doc, settings) = get(&tx, ctx, id)?;
            match action {
                "DeleteMountTarget" => {
                    let fs = required(&doc, "FileSystemId")?;
                    let (mut parent, settings) = filesystem(&tx, ctx, fs)?;
                    parent["NumberOfMountTargets"] = json!(
                        parent["NumberOfMountTargets"]
                            .as_u64()
                            .unwrap_or(0)
                            .saturating_sub(1)
                    );
                    save(&tx, ctx, fs, &parent, &settings)?;
                    tx.execute(
                        "DELETE FROM efs_resources WHERE account=?1 AND region=?2 AND id=?3",
                        params![ctx.account, ctx.region, id],
                    )?;
                    json!({})
                }
                "DescribeMountTargetSecurityGroups" => {
                    json!({"SecurityGroups":doc["SecurityGroups"]})
                }
                _ => {
                    if input.get("SecurityGroups").is_some_and(|v| !v.is_null()) {
                        doc["SecurityGroups"] = json!(strings(input, "SecurityGroups")?);
                    }
                    save(&tx, ctx, id, &doc, &settings)?;
                    json!({})
                }
            }
        }
        "CreateAccessPoint" => {
            let fs = required(input, "FileSystemId")?;
            filesystem(&tx, ctx, fs)?;
            let token = text(input, "ClientToken")?
                .map(str::to_owned)
                .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
            duplicate(&tx, ctx, "ap", &token)?;
            let id = identifier("fsap");
            let mut doc = json!({"AccessPointId":id,"AccessPointArn":format!("arn:{}:elasticfilesystem:{}:{}:access-point/{id}",ctx.partition(),ctx.region,ctx.account),"ClientToken":token,"FileSystemId":fs,"LifeCycleState":"available","OwnerId":ctx.account,"Tags":tags(input)?});
            for key in ["PosixUser", "RootDirectory"] {
                if input
                    .get(key)
                    .is_some_and(|v| !v.is_null() && !v.is_object())
                {
                    return Err(bad(format!("{key} must be an object.")));
                }
            }
            copy(input, &mut doc, &["PosixUser", "RootDirectory"]);
            name(&mut doc);
            insert(&tx, ctx, "ap", &doc, json!({}))?;
            doc
        }
        "DeleteAccessPoint" => {
            let id = required(input, "AccessPointId")?;
            if !id.starts_with("fsap-") {
                return Err(bad("Invalid AccessPointId."));
            }
            get(&tx, ctx, id)?;
            tx.execute(
                "DELETE FROM efs_resources WHERE account=?1 AND region=?2 AND id=?3",
                params![ctx.account, ctx.region, id],
            )?;
            json!({})
        }
        "CreateTags"
        | "DeleteTags"
        | "DescribeTags"
        | "TagResource"
        | "UntagResource"
        | "ListTagsForResource" => {
            let legacy = matches!(action, "CreateTags" | "DeleteTags" | "DescribeTags");
            let id = required(input, if legacy { "FileSystemId" } else { "ResourceId" })?;
            let (mut doc, settings) = if legacy {
                filesystem(&tx, ctx, id)?
            } else {
                get(&tx, ctx, id)?
            };
            let mut current = doc["Tags"].as_array().cloned().unwrap_or_default();
            match action {
                "DescribeTags" | "ListTagsForResource" => {
                    page(&tx, ctx, action, input, current, "Key", "Tags", !legacy)?
                }
                _ => {
                    if matches!(action, "CreateTags" | "TagResource") {
                        for tag in tags(input)? {
                            current.retain(|v| v["Key"] != tag["Key"]);
                            current.push(tag);
                        }
                    } else {
                        let keys = strings(input, "TagKeys")?;
                        current.retain(|v| !keys.contains(&v["Key"]));
                    }
                    if !id.starts_with("fsmt-") {
                        doc["Tags"] = json!(current);
                        name(&mut doc);
                        save(&tx, ctx, id, &doc, &settings)?;
                    }
                    json!({})
                }
            }
        }
        "PutFileSystemPolicy"
        | "DescribeFileSystemPolicy"
        | "DeleteFileSystemPolicy"
        | "PutBackupPolicy"
        | "DescribeBackupPolicy"
        | "PutLifecycleConfiguration"
        | "DescribeLifecycleConfiguration" => {
            let id = required(input, "FileSystemId")?;
            let (doc, mut settings) = filesystem(&tx, ctx, id)?;
            let member = if action.ends_with("FileSystemPolicy") {
                "Policy"
            } else if action.ends_with("BackupPolicy") {
                "BackupPolicy"
            } else {
                "LifecyclePolicies"
            };
            if action.starts_with("Delete") {
                settings.as_object_mut().unwrap().remove(member);
            } else if action.starts_with("Put") {
                settings[member] = match member {
                    "Policy" => json!(required(input, "Policy")?),
                    "BackupPolicy" => {
                        let status = enumeration(
                            &input[member],
                            "Status",
                            &["ENABLED", "DISABLED", "ENABLING", "DISABLING"],
                        )?
                        .ok_or_else(|| bad("BackupPolicy.Status is required."))?;
                        json!({"Status":status})
                    }
                    _ => json!(array(input, member)?),
                };
            }
            if !action.starts_with("Describe") {
                save(&tx, ctx, id, &doc, &settings)?;
            }
            if action.starts_with("Delete") {
                json!({})
            } else if member == "Policy" {
                let policy = settings.get("Policy").ok_or_else(|| {
                    error(
                        "PolicyNotFound",
                        StatusCode::NOT_FOUND,
                        format!("Policy for file system {id} does not exist."),
                    )
                })?;
                json!({"FileSystemId":id,"Policy":policy})
            } else {
                json!({member:settings[member]})
            }
        }
        _ => return Err(Error::unsupported(&format!("EFS {action}"))),
    };
    tx.commit()?;
    drop(db);
    if action=="DeleteFileSystem" {replication::delete_root(store,ctx,required(input,"FileSystemId")?)?;}
    Ok(output)
}

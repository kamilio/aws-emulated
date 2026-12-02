//! EKS cluster control plane backed by real, persistent k3s containers.
use crate::{Context, Error, Store};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};

/// Private local IPC returns only this issuer's published verification keys.
pub fn signing_keys(store: &Store, input: &Value) -> Result<Value, Error> {
    Ok(crate::eks_catalog::keys(store, required(input, "Issuer")?)?.unwrap_or(Value::Null))
}
use std::collections::BTreeSet;

mod access;
#[cfg(feature = "discovery")]
mod discovered;
#[cfg(feature = "discovery")]
pub use discovered::handle as handle_discovered;
mod auth;
mod compute;
mod nodegroups;
mod oidc;
mod runtime;
pub(crate) mod security;
mod wire;
pub use runtime::Clusters;
pub use wire::{http, is_request};

fn invalid(message: impl Into<String>) -> Error {
    Error::new("InvalidParameterException", message)
}
fn in_use(message: &str) -> Error {
    let mut error = Error::new("ResourceInUseException", message);
    error.status = axum::http::StatusCode::CONFLICT;
    error
}
fn missing() -> Error {
    let mut error = Error::new(
        "ResourceNotFoundException",
        "EKS resource not found in this account and region",
    );
    error.status = axum::http::StatusCode::NOT_FOUND;
    error
}
fn required<'a>(value: &'a Value, key: &str) -> Result<&'a str, Error> {
    value[key]
        .as_str()
        .filter(|v| !v.is_empty())
        .ok_or_else(|| invalid(format!("{key} is required")))
}
fn now() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_secs_f64()
}
fn name(value: &str) -> Result<(), Error> {
    if value.is_empty()
        || value.len() > 100
        || !value.as_bytes()[0].is_ascii_alphanumeric()
        || !value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    {
        return Err(invalid("Invalid cluster name"));
    }
    Ok(())
}
fn fields(input: &Value, allowed: &[&str]) -> Result<(), Error> {
    for key in input
        .as_object()
        .ok_or_else(|| invalid("Expected a JSON object"))?
        .keys()
    {
        if !allowed.contains(&key.as_str()) {
            return Err(Error::unsupported(&format!("EKS field {key}")));
        }
    }
    Ok(())
}
fn boolean(input: &Value, key: &str, default: bool) -> Result<bool, Error> {
    input.get(key).map_or(Ok(default), |v| {
        v.as_bool()
            .ok_or_else(|| invalid(format!("{key} must be boolean")))
    })
}
fn strings(value: &Value, min: usize, max: usize) -> Result<Vec<&str>, Error> {
    let array = value
        .as_array()
        .filter(|v| (min..=max).contains(&v.len()))
        .ok_or_else(|| invalid("Invalid list length"))?;
    let result = array
        .iter()
        .map(|v| {
            v.as_str()
                .filter(|s| !s.is_empty())
                .ok_or_else(|| invalid("Expected nonempty strings"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    if result.iter().collect::<BTreeSet<_>>().len() != result.len() {
        return Err(invalid("Duplicate list values"));
    }
    Ok(result)
}
fn tags(value: &Value) -> Result<Value, Error> {
    let tags = value
        .as_object()
        .filter(|v| v.len() <= 50)
        .ok_or_else(|| invalid("Expected at most 50 tags"))?;
    for (k, v) in tags {
        if k.is_empty()
            || k.chars().count() > 128
            || k.starts_with("aws:")
            || v.as_str().is_none_or(|s| s.chars().count() > 256)
        {
            return Err(invalid("Invalid tag"));
        }
    }
    Ok(value.clone())
}
fn cluster(db: &Connection, ctx: &Context, name: &str) -> Result<(Value, Value), Error> {
    let row: Option<(String, String)> = db
        .query_row(
            "SELECT document,internal FROM eks_clusters WHERE account=?1 AND region=?2 AND name=?3",
            params![ctx.account, ctx.region, name],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let (doc, internal) = row.ok_or_else(missing)?;
    Ok((
        serde_json::from_str(&doc)?,
        serde_json::from_str(&internal)?,
    ))
}
fn save(db: &Connection, ctx: &Context, doc: &Value) -> Result<(), Error> {
    db.execute(
        "UPDATE eks_clusters SET document=?1 WHERE account=?2 AND region=?3 AND name=?4",
        params![
            doc.to_string(),
            ctx.account,
            ctx.region,
            doc["name"].as_str()
        ],
    )?;
    Ok(())
}
fn network(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    fields(
        input,
        &[
            "subnetIds",
            "securityGroupIds",
            "endpointPublicAccess",
            "endpointPrivateAccess",
            "publicAccessCidrs",
        ],
    )?;
    let ids = strings(&input["subnetIds"], 2, 16)?;
    let groups = input.get("securityGroupIds").cloned().unwrap_or(json!([]));
    let mut vpc = String::new();
    let mut zones = BTreeSet::new();
    for id in &ids {
        let subnet = crate::ec2_catalog::load(db, ctx, "subnet", id)
            .map_err(|_| invalid(format!("Subnet {id} does not exist")))?;
        let current = required(&subnet, "vpcId")?;
        if !vpc.is_empty() && vpc != current {
            return Err(invalid("Subnets must belong to one VPC"));
        }
        vpc = current.to_owned();
        zones.insert(required(&subnet, "availabilityZone")?.to_owned());
    }
    if zones.len() < 2 {
        return Err(invalid("Subnets must span at least two availability zones"));
    }
    for id in strings(&groups, 0, 5)? {
        let group = crate::ec2_catalog::load(db, ctx, "security-group", id)
            .map_err(|_| invalid(format!("Security group {id} does not exist")))?;
        if group["vpcId"] != vpc {
            return Err(invalid("Security groups must belong to the cluster VPC"));
        }
    }
    let public = boolean(input, "endpointPublicAccess", true)?;
    let private = boolean(input, "endpointPrivateAccess", false)?;
    if !public || private {
        return Err(Error::unsupported("EKS private endpoint access"));
    }
    let cidrs = input
        .get("publicAccessCidrs")
        .cloned()
        .unwrap_or(json!(["0.0.0.0/0"]));
    if cidrs != json!(["0.0.0.0/0"]) {
        return Err(Error::unsupported("EKS endpoint CIDR filtering"));
    }
    Ok(
        json!({"subnetIds":ids,"securityGroupIds":groups,"vpcId":vpc,"endpointPublicAccess":public,"endpointPrivateAccess":private,"publicAccessCidrs":cidrs}),
    )
}

/// Persistent admission; Docker operations are performed by `Clusters::tick`.
pub fn handle(store: &Store, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    handle_inner(store, ctx, action, input, None)
}
fn handle_inner(store: &Store, ctx: &Context, action: &str, input: &Value, principal: Option<&str>) -> Result<Value, Error> {
    if !input.is_object() {
        return Err(invalid("Expected a JSON object"));
    }
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let result = match action {
        "CreateNodegroup"
        | "DescribeNodegroup"
        | "ListNodegroups"
        | "UpdateNodegroupConfig"
        | "UpdateNodegroupVersion"
        | "DeleteNodegroup" => nodegroups::handle(&tx, ctx, action, input)?,
        "DescribeUpdate" | "ListUpdates" if input.get("nodegroupName").is_some() => {
            nodegroups::handle(&tx, ctx, action, input)?
        }
        "ListUpdates" => {
            let id = required(input, "name")?;
            let (_, internal) = cluster(&tx, ctx, id)?;
            let mut statement = tx.prepare(
                "SELECT id FROM eks_updates WHERE account=?1 AND region=?2 AND cluster=?3",
            )?;
            let values = statement
                .query_map(params![ctx.account, ctx.region, id], |r| {
                    r.get::<_, String>(0)
                })?
                .map(|v| v.map(|s| json!(s)))
                .collect::<Result<Vec<_>, _>>()?;
            access::page(
                input,
                json!([ctx.account, ctx.region, internal["id"], action]),
                values,
                None,
                "updateIds",
            )?
        }
        "CreateAccessEntry"
        | "DescribeAccessEntry"
        | "UpdateAccessEntry"
        | "DeleteAccessEntry"
        | "ListAccessEntries"
        | "AssociateAccessPolicy"
        | "DisassociateAccessPolicy"
        | "ListAssociatedAccessPolicies"
        | "ListAccessPolicies" => access::handle(&tx, ctx, action, input, principal)?,
        "CreateCluster" => {
            fields(
                input,
                &[
                    "name",
                    "roleArn",
                    "version",
                    "resourcesVpcConfig",
                    "kubernetesNetworkConfig",
                    "tags",
                    "clientRequestToken",
                    "deletionProtection",
                    "accessConfig",
                    "bootstrapSelfManagedAddons",
                    "logging",
                    "upgradePolicy",
                    "computeConfig",
                    "storageConfig",
                ],
            )?;
            let id = required(input, "name")?;
            name(id)?;
            let mut request = input.clone();
            request
                .as_object_mut()
                .expect("object")
                .remove("clientRequestToken");
            if let Some(token) = input.get("clientRequestToken") {
                let token = token
                    .as_str()
                    .filter(|s| !s.is_empty() && s.len() <= 64)
                    .ok_or_else(|| invalid("Invalid clientRequestToken"))?;
                let existing: Option<(String,String)> = tx.query_row("SELECT document,internal FROM eks_clusters WHERE account=?1 AND region=?2 AND json_extract(internal,'$.token')=?3", params![ctx.account,ctx.region,token],|r| Ok((r.get(0)?,r.get(1)?))).optional()?;
                if let Some((doc, internal)) = existing {
                    let internal: Value = serde_json::from_str(&internal)?;
                    if internal["request"] != request {
                        return Err(invalid(
                            "clientRequestToken was used with different parameters",
                        ));
                    }
                    return Ok(json!({"cluster":serde_json::from_str::<Value>(&doc)?}));
                }
            }
            match cluster(&tx, ctx, id) {
                Ok(_) => {
                    return Err(in_use("Cluster already exists"));
                }
                Err(e) if e.code == "ResourceNotFoundException" => {}
                Err(e) => return Err(e),
            }
            let role = required(input, "roleArn")?;
            if !role
                .strip_prefix(&format!(
                    "arn:{}:iam::{}:role/",
                    ctx.partition(),
                    ctx.account
                ))
                .is_some_and(|s| !s.is_empty())
            {
                return Err(invalid("roleArn must be an IAM role in this account"));
            }
            let version = input
                .get("version")
                .map_or(Ok("1.35"), |_| required(input, "version"))?;
            if version != "1.35" {
                return Err(Error::unsupported(
                    "EKS Kubernetes versions other than 1.35",
                ));
            }
            if let Some(compute) = input.get("computeConfig") {
                fields(compute, &["enabled"])?;
                if boolean(compute, "enabled", false)? {
                    return Err(Error::unsupported("EKS Auto Mode compute"));
                }
            }
            if let Some(storage) = input.get("storageConfig") {
                fields(storage, &["blockStorage"])?;
                fields(&storage["blockStorage"], &["enabled"])?;
                if boolean(&storage["blockStorage"], "enabled", false)? {
                    return Err(Error::unsupported("EKS Auto Mode storage"));
                }
            }
            let vpc = network(&tx, ctx, &input["resourcesVpcConfig"])?;
            let mut kube = input
                .get("kubernetesNetworkConfig")
                .cloned()
                .unwrap_or(json!({}));
            fields(
                &kube,
                &["ipFamily", "serviceIpv4Cidr", "elasticLoadBalancing"],
            )?;
            if kube.get("ipFamily").is_some_and(|v| v != "ipv4") {
                return Err(Error::unsupported("EKS IPv6"));
            }
            if let Some(value) = kube.get("elasticLoadBalancing") {
                fields(value, &["enabled"])?;
                if boolean(value, "enabled", false)? {
                    return Err(Error::unsupported("EKS Auto Mode"));
                }
            }
            let cidr = kube
                .get("serviceIpv4Cidr")
                .map_or(Ok("172.20.0.0/16"), |_| required(&kube, "serviceIpv4Cidr"))?;
            let net: ipnet::Ipv4Net = cidr
                .parse()
                .map_err(|_| invalid("Invalid serviceIpv4Cidr"))?;
            if !(12..=24).contains(&net.prefix_len())
                || net.addr() != net.network()
                || !net.addr().is_private()
            {
                return Err(invalid(
                    "serviceIpv4Cidr must be a private IPv4 network with prefix /12 through /24",
                ));
            }
            let vpc_doc = crate::ec2_catalog::load(&tx, ctx, "vpc", required(&vpc, "vpcId")?)?;
            let vpc_net: ipnet::Ipv4Net = required(&vpc_doc, "cidrBlock")?
                .parse()
                .map_err(|_| invalid("Invalid VPC CIDR"))?;
            let pods: ipnet::Ipv4Net = "10.42.0.0/16".parse().expect("pod CIDR");
            if net.contains(&vpc_net.network())
                || vpc_net.contains(&net.network())
                || net.contains(&pods.network())
                || pods.contains(&net.network())
            {
                return Err(invalid(
                    "Service CIDR overlaps the VPC or local pod network",
                ));
            }
            kube["serviceIpv4Cidr"] = json!(net.to_string());
            kube["ipFamily"] = json!("ipv4");
            let access = input.get("accessConfig").cloned().unwrap_or(json!({"authenticationMode":"CONFIG_MAP","bootstrapClusterCreatorAdminPermissions":true}));
            fields(
                &access,
                &[
                    "authenticationMode",
                    "bootstrapClusterCreatorAdminPermissions",
                ],
            )?;
            let authentication_mode = access
                .get("authenticationMode")
                .map_or(Ok("CONFIG_MAP"), |_| {
                    required(&access, "authenticationMode")
                })?;
            access::validate_mode(authentication_mode)?;
            if !boolean(input, "bootstrapSelfManagedAddons", true)? {
                return Err(Error::unsupported("EKS disabling bootstrap addons"));
            }
            let logging = input
                .get("logging")
                .cloned()
                .unwrap_or(json!({"clusterLogging":[]}));
            fields(&logging, &["clusterLogging"])?;
            for entry in logging["clusterLogging"]
                .as_array()
                .ok_or_else(|| invalid("clusterLogging must be an array"))?
            {
                fields(entry, &["types", "enabled"])?;
                let types = entry.get("types").cloned().unwrap_or(json!([]));
                let types = strings(&types, 0, 5)?;
                if types.iter().any(|value| {
                    ![
                        "api",
                        "audit",
                        "authenticator",
                        "controllerManager",
                        "scheduler",
                    ]
                    .contains(value)
                }) {
                    return Err(invalid("Invalid control plane log type"));
                }
                if boolean(entry, "enabled", false)? && !types.is_empty() {
                    return Err(Error::unsupported("EKS control plane log export"));
                }
            }
            let upgrade = input
                .get("upgradePolicy")
                .cloned()
                .unwrap_or(json!({"supportType":"EXTENDED"}));
            fields(&upgrade, &["supportType"])?;
            if !matches!(
                upgrade["supportType"].as_str(),
                Some("STANDARD" | "EXTENDED")
            ) {
                return Err(invalid("Invalid supportType"));
            }
            let uuid = uuid::Uuid::new_v4().simple().to_string();
            let bytes = uuid::Uuid::new_v4().into_bytes();
            let address = format!("127.208.{}.{}:6443", bytes[0], 1 + bytes[1] % 254);
            let arn = format!(
                "arn:{}:eks:{}:{}:cluster/{id}",
                ctx.partition(),
                ctx.region,
                ctx.account
            );
            let mut doc = json!({"name":id,"arn":arn,"createdAt":now(),"version":version,"roleArn":role,"status":"CREATING","platformVersion":"eks.1","resourcesVpcConfig":vpc,"kubernetesNetworkConfig":kube,"accessConfig":{"authenticationMode":authentication_mode,"bootstrapClusterCreatorAdminPermissions":boolean(&access,"bootstrapClusterCreatorAdminPermissions",true)?},"logging":logging,"upgradePolicy":upgrade,"deletionProtection":boolean(input,"deletionProtection",false)?,"tags":tags(&input.get("tags").cloned().unwrap_or(json!({})))?,"health":{"issues":[]}});
            for key in ["computeConfig", "storageConfig"] {
                if let Some(value) = input.get(key) {
                    doc[key] = value.clone();
                }
            }
            let creator = auth::principal(&tx, ctx)?;
            let internal = json!({"id":uuid,"address":address,"token":input["clientRequestToken"],"request":request,"deadline":now()+600.0,"authSecret":uuid::Uuid::new_v4().simple().to_string(),"creator":{"arn":creator["arn"],"id":creator["id"]}});
            security::ensure(&tx, ctx, &mut doc, &internal)?;
            tx.execute("INSERT INTO eks_clusters(account,region,name,document,internal) VALUES(?1,?2,?3,?4,?5)",params![ctx.account,ctx.region,id,doc.to_string(),internal.to_string()])?;
            access::bootstrap(&tx, ctx, &doc, &internal)?;
            json!({"cluster":doc})
        }
        "DescribeCluster" => json!({"cluster":cluster(&tx,ctx,required(input,"name")?)?.0}),
        "DeleteCluster" => {
            let (mut doc, _) = cluster(&tx, ctx, required(input, "name")?)?;
            if doc["deletionProtection"] == true {
                return Err(invalid("Cluster deletion protection is enabled"));
            }
            let groups:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM eks_nodegroups WHERE account=?1 AND region=?2 AND cluster=?3)",params![ctx.account,ctx.region,doc["name"].as_str()],|r|r.get(0))?;
            if groups {
                return Err(in_use("Delete the cluster's node groups first"));
            }
            doc["status"] = json!("DELETING");
            save(&tx, ctx, &doc)?;
            json!({"cluster":doc})
        }
        "ListClusters" => {
            if input.get("include").is_some_and(|v| v != &json!([])) {
                return Err(Error::unsupported("EKS external clusters"));
            }
            let scope = json!([ctx.account, ctx.region]);
            let after = if let Some(token) = input.get("nextToken") {
                let bytes = URL_SAFE_NO_PAD
                    .decode(token.as_str().ok_or_else(|| invalid("Invalid nextToken"))?)
                    .map_err(|_| invalid("Invalid nextToken"))?;
                let token: Value =
                    serde_json::from_slice(&bytes).map_err(|_| invalid("Invalid nextToken"))?;
                if token["scope"] != scope {
                    return Err(invalid("Invalid nextToken scope"));
                }
                required(&token, "after")?.to_owned()
            } else {
                String::new()
            };
            let max = input
                .get("maxResults")
                .map_or(Some(100), Value::as_u64)
                .filter(|v| (1..=100).contains(v))
                .ok_or_else(|| invalid("maxResults must be 1 through 100"))?;
            let mut statement = tx.prepare("SELECT name FROM eks_clusters WHERE account=?1 AND region=?2 AND name>?3 ORDER BY name LIMIT ?4")?;
            let mut names = statement
                .query_map(
                    params![ctx.account, ctx.region, after, (max + 1) as i64],
                    |r| r.get::<_, String>(0),
                )?
                .collect::<Result<Vec<_>, _>>()?;
            let more = names.len() > max as usize;
            names.truncate(max as usize);
            let mut result = json!({"clusters":names});
            if more {
                result["nextToken"] = json!(
                    URL_SAFE_NO_PAD.encode(json!({"scope":scope,"after":names.last()}).to_string())
                );
            }
            result
        }
        "TagResource" | "UntagResource" | "ListTagsForResource" => {
            if required(input, "resourceArn")?.contains(":nodegroup/") {
                nodegroups::tag(&tx, ctx, action, input)?
            } else if required(input, "resourceArn")?.contains(":access-entry/") {
                access::tag(&tx, ctx, action, input)?
            } else {
                let prefix = format!(
                    "arn:{}:eks:{}:{}:cluster/",
                    ctx.partition(),
                    ctx.region,
                    ctx.account
                );
                let id = required(input, "resourceArn")?
                    .strip_prefix(&prefix)
                    .ok_or_else(missing)?;
                let (mut doc, _) = cluster(&tx, ctx, id)?;
                if action == "ListTagsForResource" {
                    json!({"tags":doc["tags"]})
                } else {
                    if doc["status"] == "DELETING" {
                        return Err(in_use("Cluster is deleting"));
                    }
                    if action == "TagResource" {
                        let added = tags(&input["tags"])?;
                        doc["tags"]
                            .as_object_mut()
                            .expect("tags")
                            .extend(added.as_object().expect("tags").clone());
                        tags(&doc["tags"])?;
                    } else {
                        for key in strings(&input["tagKeys"], 1, 50)? {
                            doc["tags"].as_object_mut().expect("tags").remove(key);
                        }
                    }
                    save(&tx, ctx, &doc)?;
                    json!({})
                }
            }
        }
        "UpdateClusterConfig" => {
            fields(
                input,
                &[
                    "name",
                    "clientRequestToken",
                    "deletionProtection",
                    "accessConfig",
                ],
            )?;
            let (mut doc, internal) = cluster(&tx, ctx, required(input, "name")?)?;
            if input.get("deletionProtection").is_none() && input.get("accessConfig").is_none() {
                return Err(invalid("No configuration update supplied"));
            }
            let protection = boolean(input, "deletionProtection", false)?;
            if doc["status"] != "ACTIVE"
                && !(doc["status"] == "FAILED"
                    && !protection
                    && input.get("accessConfig").is_none())
            {
                return Err(in_use("Cluster is not active"));
            }
            let token = input
                .get("clientRequestToken")
                .map(|_| required(input, "clientRequestToken"))
                .transpose()?;
            if let Some(token) = token {
                let old:Option<(String,String)> = tx.query_row("SELECT document,request FROM eks_updates WHERE account=?1 AND region=?2 AND cluster=?3 AND token=?4",params![ctx.account,ctx.region,doc["name"].as_str(),token],|r| Ok((r.get(0)?,r.get(1)?))).optional()?;
                if let Some((old, request)) = old {
                    if serde_json::from_str::<Value>(&request)? != *input {
                        return Err(invalid(
                            "clientRequestToken was used with different parameters",
                        ));
                    }
                    return Ok(json!({"update":serde_json::from_str::<Value>(&old)?}));
                }
            }
            let mut parameters = vec![];
            if input.get("deletionProtection").is_some() {
                doc["deletionProtection"] = json!(protection);
                parameters
                    .push(json!({"type":"DeletionProtection","value":protection.to_string()}));
            }
            if let Some(config) = input.get("accessConfig") {
                fields(config, &["authenticationMode"])?;
                let mode = required(config, "authenticationMode")?;
                access::validate_mode(mode)?;
                let rank = |mode: &str| match mode {
                    "CONFIG_MAP" => 0,
                    "API_AND_CONFIG_MAP" => 1,
                    _ => 2,
                };
                let previous = access::mode(&doc).to_owned();
                if rank(mode) < rank(&previous) {
                    return Err(invalid("Authentication mode cannot be reverted"));
                }
                doc["accessConfig"]["authenticationMode"] = json!(mode);
                if previous == "CONFIG_MAP" && mode != "CONFIG_MAP" {
                    access::bootstrap(&tx, ctx, &doc, &internal)?;
                }
                parameters.push(json!({"type":"AuthenticationMode","value":mode}));
            }
            security::ensure(&tx, ctx, &mut doc, &internal)?;
            save(&tx, ctx, &doc)?;
            let update = json!({"id":uuid::Uuid::new_v4().to_string(),"status":"Successful","type":if input.get("accessConfig").is_some() {"AccessConfigUpdate"} else {"DeletionProtectionUpdate"},"createdAt":now(),"params":parameters,"errors":[]});
            tx.execute("INSERT INTO eks_updates(account,region,cluster,id,token,request,document) VALUES(?1,?2,?3,?4,?5,?6,?7)",params![ctx.account,ctx.region,doc["name"].as_str(),update["id"].as_str(),token,input.to_string(),update.to_string()])?;
            json!({"update":update})
        }
        "DescribeUpdate" => {
            let id = required(input, "name")?;
            cluster(&tx, ctx, id)?;
            let update:Option<String> = tx.query_row("SELECT document FROM eks_updates WHERE account=?1 AND region=?2 AND cluster=?3 AND id=?4",params![ctx.account,ctx.region,id,required(input,"updateId")?],|r| r.get(0)).optional()?;
            json!({"update":serde_json::from_str::<Value>(&update.ok_or_else(missing)?)?})
        }
        _ => return Err(Error::unsupported(action)),
    };
    tx.commit()?;
    Ok(result)
}

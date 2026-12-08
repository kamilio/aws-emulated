use super::*;

pub(super) struct Prepared {
    group: Option<Value>,
    resources: Value,
    pub token: Option<String>,
}

pub(super) fn resource(
    db: &Connection,
    ctx: &Context,
    kind: &str,
    id: &str,
    prepared: Option<&Prepared>,
) -> Result<Value, Error> {
    let missing = || {
        if kind == "subnet" {
            Error::new(
                "InvalidSubnet",
                "Subnet does not exist in this account and region",
            )
        } else {
            invalid("Security group does not exist in this account and region")
        }
    };
    if let Some(prepared) = prepared {
        return prepared.resources[kind]
            .get(id)
            .cloned()
            .ok_or_else(missing);
    }
    let exists: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='ec2_resources')",
        [],
        |r| r.get(0),
    )?;
    let raw: Option<String> = if exists {
        db.query_row("SELECT document FROM ec2_resources WHERE account=?1 AND region=?2 AND kind=?3 AND id=?4",params![ctx.account,ctx.region,kind,id],|r|r.get(0)).optional()?
    } else {
        None
    };
    serde_json::from_str(&raw.ok_or_else(missing)?).map_err(Into::into)
}

// Tags may change during the EC2 request; network settings and resource identity may not.
fn binding(mut group: Value) -> Value {
    group.as_object_mut().expect("subnet group").remove("Tags");
    group
}
pub(super) fn recheck(
    db: &Connection,
    ctx: &Context,
    prepared: Option<&Prepared>,
) -> Result<(), Error> {
    if let Some(previous) = prepared.and_then(|p| p.group.as_ref()) {
        let current = load(db, ctx, "subgrp", required(previous, "DBSubnetGroupName")?)?;
        if binding(current) != binding(previous.clone()) {
            return Err(Error::new(
                "InvalidDBSubnetGroupStateFault",
                "Subnet group changed during EC2 validation; retry the request",
            ));
        }
    }
    Ok(())
}

#[cfg(feature = "discovery")]
pub(super) async fn prepare(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
    services: Option<&crate::discovery::Discovery>,
) -> Result<Option<Prepared>, Error> {
    let creation = matches!(
        action,
        "CreateDBInstance" | "RestoreDBInstanceFromDBSnapshot" | "RestoreDBInstanceToPointInTime" | "CreateDBCluster" | "RestoreDBClusterFromSnapshot" | "RestoreDBClusterToPointInTime"
    );
    if !creation && !matches!(action, "CreateDBSubnetGroup" | "ModifyDBSubnetGroup") {
        return Ok(None);
    }
    let group = {
        let db = store.lock()?;
        let group = if action == "ModifyDBSubnetGroup" || creation {
            match text(input, "DBSubnetGroupName") {
                Some(name) => Some(load(&db, ctx, "subgrp", &name.to_lowercase())?),
                None => return Ok(None),
            }
        } else {
            None
        };
        let remote = if let Some(group) = &group {
            group["Local"]["NetworkSource"] == "ec2"
        } else {
            !db.query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='ec2_resources')",
                [],
                |r| r.get::<_, bool>(0),
            )? && services.is_some()
        };
        if !remote {
            return Ok(None);
        }
        group
    };
    let services = services
        .ok_or_else(|| Error::new("ServiceDisabled", "The subnet group requires EC2 discovery"))?;
    let ids: Vec<String> = if creation {
        group.as_ref().expect("group")["Subnets"]
            .as_array()
            .ok_or_else(|| invalid("Invalid subnet group"))?
            .iter()
            .map(|v| Ok(required(v, "SubnetIdentifier")?.to_owned()))
            .collect::<Result<_, Error>>()?
    } else {
        members(input, "SubnetIds")?
            .into_values()
            .map(|v| Ok(required(&v, "Value")?.to_owned()))
            .collect::<Result<_, Error>>()?
    };
    if ids.is_empty() {
        return Err(invalid("SubnetIds is required"));
    }
    if ids.len() > 20 {
        return Err(Error::new(
            "DBSubnetQuotaExceededFault",
            "At most 20 subnets are supported",
        ));
    }
    if creation {
        let groups: Vec<String> = members(input, "VpcSecurityGroupIds")?
            .into_values()
            .map(|v| Ok(required(&v, "Value")?.to_owned()))
            .collect::<Result<_, Error>>()?;
        let cluster = matches!(action, "CreateDBCluster" | "RestoreDBClusterFromSnapshot" | "RestoreDBClusterToPointInTime");
        let owner = arn(ctx, if cluster {"cluster"} else {"db"}, &name(input, if cluster {"DBClusterIdentifier"}
            else if action == "RestoreDBInstanceToPointInTime" {"TargetDBInstanceIdentifier"} else {"DBInstanceIdentifier"})?);
        let mut prepared = acquire(store, ctx, &owner, &ids, &groups, services).await?;
        prepared.group = group;
        return Ok(Some(prepared));
    }
    let resources = describe(ctx, services, &ids, &[]).await?;
    Ok(Some(Prepared {
        group,
        resources,
        token: None,
    }))
}

#[cfg(feature = "discovery")]
async fn acquire(
    store: &Store,
    ctx: &Context,
    owner: &str,
    subnets: &[String],
    groups: &[String],
    services: &crate::discovery::Discovery,
) -> Result<Prepared, Error> {
    let token = uuid::Uuid::new_v4().to_string();
    // The runtime's operation lock spans this intent through database commit.
    // An interrupted update leaves the old reservation intact; cleanup releases
    // only reservations that no database or Aurora member references.
    store.lock()?.execute(
        "INSERT INTO rds_networks(token,account,region) VALUES(?1,?2,?3)",
        params![token, ctx.account, ctx.region],
    )?;
    let response = services.json(ctx, "ec2", "AwsEmulatedEc2.AcquireRdsNetwork",
        &json!({"token":token,"owner":owner,"subnets":subnets,"groups":groups})).await?;
    if response["token"] != token || response["owner"] != owner {
        return Err(Error::internal("EC2 did not acknowledge RDS network ownership"));
    }
    Ok(Prepared { group: None, resources: response["resources"].clone(), token: Some(token) })
}

pub(super) fn changing_groups(input: &Value) -> bool {
    input.as_object().is_some_and(|fields| fields.keys().any(|key|
        key == "VpcSecurityGroupIds" || key.starts_with("VpcSecurityGroupIds.")))
}

pub(super) fn databases_using_group(db: &Connection, ctx: &Context, name: &str) -> Result<Vec<Value>, Error> {
    let mut databases = list(db, ctx, "cluster")?.into_iter()
        .filter(|doc| doc["DBSubnetGroup"] == name).collect::<Vec<_>>();
    databases.extend(list(db, ctx, "db")?.into_iter().filter(|doc|
        doc.get("DBClusterIdentifier").is_none() && doc["DBSubnetGroup"]["DBSubnetGroupName"] == name));
    Ok(databases)
}

fn place_in_group(db: &Connection, ctx: &Context, source: &Value, group: &Value) -> Result<Value, Error> {
    let cluster = source.get("DBClusterArn").is_some();
    let previous = if cluster { &source["Local"]["SubnetGroup"] } else { &source["DBSubnetGroup"] };
    if previous["VpcId"] != group["VpcId"] {
        return Err(invalid("An in-use DB subnet group cannot change VPC"));
    }
    let mut zones = BTreeSet::new();
    if cluster {
        for member in source["DBClusterMembers"].as_array().into_iter().flatten() {
            let member = load(db, ctx, "db", required(member, "DBInstanceIdentifier")?)?;
            zones.insert(required(&member, "AvailabilityZone")?.to_owned());
        }
        // The local cluster can serve SQL before its first API member exists.
        if zones.is_empty() {
            let zone = source["AvailabilityZones"].as_array().into_iter().flatten()
                .filter_map(Value::as_str).find(|zone| previous["Subnets"].as_array().is_some_and(|subnets|
                    subnets.iter().any(|subnet| subnet["SubnetAvailabilityZone"]["Name"] == *zone)))
                .ok_or_else(|| Error::internal("Missing cluster availability zone"))?;
            zones.insert(zone.to_owned());
        }
    } else {
        zones.insert(required(source, "AvailabilityZone")?.to_owned());
        if source["MultiAZ"] == true { zones.insert(required(source, "SecondaryAvailabilityZone")?.to_owned()); }
    }
    let mut placement = json!({});
    for zone in zones {
        let id = source["Local"]["SubnetPlacement"][&zone].as_str().or_else(||
            previous["Subnets"].as_array()?.iter()
                .find(|subnet| subnet["SubnetAvailabilityZone"]["Name"] == zone)?["SubnetIdentifier"].as_str())
            .ok_or_else(|| Error::internal("Database placement has no subnet in its availability zone"))?;
        if !group["Subnets"].as_array().is_some_and(|subnets| subnets.iter().any(|subnet|
            subnet["SubnetIdentifier"] == id && subnet["SubnetAvailabilityZone"]["Name"] == zone)) {
            return Err(Error::new("SubnetAlreadyInUse", format!("Subnet {id} is occupied by a database in {zone}")));
        }
        // Freeze placement before changing the sorted candidate subnet list.
        placement[zone] = json!(id);
    }
    let mut document = source.clone();
    document["Local"]["SubnetPlacement"] = placement;
    if cluster { document["Local"]["SubnetGroup"] = group.clone(); }
    else { document["DBSubnetGroup"] = public(group.clone()); }
    Ok(document)
}

// Called under the native operation lock, which also fences reservation cleanup.
pub(super) async fn modify_subnet_group(
    store: &Store,
    ctx: &Context,
    input: &Value,
    #[cfg(feature = "discovery")] services: Option<&crate::discovery::Discovery>,
) -> Result<Value, Error> {
    #[cfg(feature = "discovery")]
    let prepared = prepare(store, ctx, "ModifyDBSubnetGroup", input, services).await?;
    #[cfg(not(feature = "discovery"))]
    let prepared: Option<Prepared> = None;
    let name = name(input, "DBSubnetGroupName")?;
    let (group, sources, mut updated) = {
        let db = store.lock()?;
        recheck(&db, ctx, prepared.as_ref())?;
        let group = subnet_group(&db, ctx, "ModifyDBSubnetGroup", input, prepared.as_ref())?;
        let sources = databases_using_group(&db, ctx, &name)?;
        let updated = sources.iter().map(|source| place_in_group(&db, ctx, source, &group)).collect::<Result<Vec<_>, _>>()?;
        (group, sources, updated)
    };
    for (source, _document) in sources.iter().zip(&mut updated) {
        if source["Local"].get("NetworkToken").is_none() { continue; }
        let cluster = source.get("DBClusterArn").is_some();
        let previous = if cluster { &source["Local"]["SubnetGroup"] } else { &source["DBSubnetGroup"] };
        if previous["Subnets"] == group["Subnets"] { continue; }
        #[cfg(not(feature = "discovery"))]
        return Err(Error::new("ServiceDisabled", "The database requires EC2 discovery"));
        #[cfg(feature = "discovery")]
        {
            let services = services.ok_or_else(|| Error::new("ServiceDisabled", "The database requires EC2 discovery"))?;
            let subnets = group["Subnets"].as_array().unwrap().iter()
                .map(|subnet| required(subnet, "SubnetIdentifier").map(str::to_owned)).collect::<Result<Vec<_>, _>>()?;
            let groups = source["VpcSecurityGroups"].as_array().unwrap().iter()
                .map(|entry| required(entry, "VpcSecurityGroupId").map(str::to_owned)).collect::<Result<Vec<_>, _>>()?;
            let reserved = acquire(store, ctx, required(source, if cluster { "DBClusterArn" } else { "DBInstanceArn" })?,
                &subnets, &groups, services).await?;
            _document["Local"]["NetworkToken"] = json!(reserved.token);
        }
    }
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    recheck(&tx, ctx, prepared.as_ref())?;
    // Revalidate local EC2 references and preserve tags changed during remote calls.
    let current = subnet_group(&tx, ctx, "ModifyDBSubnetGroup", input, prepared.as_ref())?;
    if binding(current.clone()) != binding(group) {
        return Err(Error::new("InvalidDBSubnetGroupStateFault", "Subnet group changed during network validation"));
    }
    for (source, document) in sources.iter().zip(&mut updated) {
        let cluster = source.get("DBClusterArn").is_some();
        let kind = if cluster { "cluster" } else { "db" };
        let name = required(source, if cluster { "DBClusterIdentifier" } else { "DBInstanceIdentifier" })?;
        let saved = load(&tx, ctx, kind, name)?;
        if binding(saved.clone()) != binding(source.clone()) {
            return Err(Error::new("InvalidDBSubnetGroupStateFault", "Database changed during subnet-group validation"));
        }
        document["Tags"] = saved["Tags"].clone();
        if cluster {
            document["Local"]["SubnetGroup"] = current.clone();
            for entry in document["DBClusterMembers"].as_array().into_iter().flatten() {
                let name = required(entry, "DBInstanceIdentifier")?;
                let mut member = load(&tx, ctx, "db", name)?;
                member["DBSubnetGroup"] = public(current.clone());
                if let Some(token) = document["Local"].get("NetworkToken") { member["Local"]["NetworkToken"] = token.clone(); }
                save(&tx, ctx, "db", name, &member)?;
            }
        } else { document["DBSubnetGroup"] = public(current.clone()); }
        save(&tx, ctx, kind, name, document)?;
    }
    save(&tx, ctx, "subgrp", &name, &current)?;
    tx.commit()?;
    Ok(json!({"DBSubnetGroup":public(current)}))
}

#[cfg(feature = "discovery")]
pub(super) async fn prepare_update(
    store: &Store,
    ctx: &Context,
    input: &Value,
    document: &Value,
    services: Option<&crate::discovery::Discovery>,
) -> Result<Option<Prepared>, Error> {
    if !changing_groups(input) || document["Local"].get("NetworkToken").is_none() {
        return Ok(None);
    }
    let cluster = document.get("DBClusterArn").is_some();
    let group = if cluster { &document["Local"]["SubnetGroup"] } else { &document["DBSubnetGroup"] };
    // Preserve the database's existing subnets; this request changes only security groups.
    let subnets = group["Subnets"].as_array().ok_or_else(|| invalid("Invalid database subnet group"))?
        .iter().map(|s| required(s, "SubnetIdentifier").map(str::to_owned)).collect::<Result<Vec<_>, _>>()?;
    let groups = members(input, "VpcSecurityGroupIds")?.into_values()
        .map(|g| required(&g, "Value").map(str::to_owned)).collect::<Result<Vec<_>, _>>()?;
    let services = services.ok_or_else(|| Error::new("ServiceDisabled", "The database requires EC2 discovery"))?;
    Ok(Some(acquire(store, ctx, required(document, if cluster { "DBClusterArn" } else { "DBInstanceArn" })?,
        &subnets, &groups, services).await?))
}

pub(super) fn security_groups(
    db: &Connection,
    ctx: &Context,
    input: &Value,
    document: &Value,
    prepared: Option<&Prepared>,
) -> Result<Option<Value>, Error> {
    if !changing_groups(input) { return Ok(None); }
    if document["Local"].get("NetworkToken").is_some() && prepared.is_none() {
        return Err(Error::new("ServiceDisabled", "The database requires EC2 discovery"));
    }
    let group = if document.get("DBClusterArn").is_some() { &document["Local"]["SubnetGroup"] } else { &document["DBSubnetGroup"] };
    let vpc = required(group, "VpcId")?;
    let ids = members(input, "VpcSecurityGroupIds")?;
    if ids.is_empty() || ids.len() > 20 { return Err(invalid("Supply 1 to 20 VPC security groups")); }
    let mut groups = Vec::new();
    for item in ids.into_values() {
        let id = required(&item, "Value")?;
        if resource(db, ctx, "security-group", id, prepared)?["vpcId"] != vpc {
            return Err(invalid("Security group must belong to the database VPC"));
        }
        groups.push(json!({"VpcSecurityGroupId":id,"Status":"active"}));
    }
    Ok(Some(json!(groups)))
}

pub(super) fn modify_groups(
    store: &Store,
    ctx: &Context,
    input: &Value,
    document: &mut Value,
    prepared: Option<&Prepared>,
) -> Result<(), Error> {
    if !changing_groups(input) { return Ok(()); }
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    document["VpcSecurityGroups"] = security_groups(&tx, ctx, input, document, prepared)?.unwrap();
    if let Some(token) = prepared.and_then(|p| p.token.as_ref()) {
        document["Local"]["NetworkToken"] = json!(token);
    }
    let cluster = document.get("DBClusterArn").is_some();
    if cluster {
        for entry in document["DBClusterMembers"].as_array().into_iter().flatten() {
            let name = required(entry, "DBInstanceIdentifier")?;
            let mut member = load(&tx, ctx, "db", name)?;
            if member["Local"]["ClusterId"] != document["Local"]["Id"] {
                return Err(Error::internal("Aurora member belongs to a different cluster"));
            }
            member["VpcSecurityGroups"] = document["VpcSecurityGroups"].clone();
            if let Some(token) = document["Local"].get("NetworkToken") {
                member["Local"]["NetworkToken"] = token.clone();
            }
            save(&tx, ctx, "db", name, &member)?;
        }
    }
    save(&tx, ctx, if cluster { "cluster" } else { "db" },
        required(document, if cluster { "DBClusterIdentifier" } else { "DBInstanceIdentifier" })?, document)?;
    tx.commit()?;
    Ok(())
}

#[cfg(feature = "discovery")]
pub(super) async fn prepare_proxy(
    store: &Store,
    ctx: &Context,
    source: Option<&str>,
    subnets: &[String],
    groups: &[String],
    services: Option<&crate::discovery::Discovery>,
) -> Result<Option<Prepared>, Error> {
    if source != Some("ec2") {
        let local: bool = store.lock()?.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='ec2_resources')",
            [],
            |row| row.get(0),
        )?;
        if local || source == Some("local") {
            return Ok(None);
        }
        let Some(services) = services else {
            return Ok(None);
        };
        match services.endpoint("ec2") {
            Ok(_) => {}
            Err(error) if error.code == "ServiceDisabled" => return Ok(None),
            Err(error) => return Err(error),
        }
    }
    let services = services
        .ok_or_else(|| Error::new("ServiceDisabled", "The proxy requires EC2 discovery"))?;
    Ok(Some(Prepared {
        group: None,
        resources: describe(ctx, services, subnets, groups).await?,
        token: None,
    }))
}

#[cfg(feature = "discovery")]
async fn describe(
    ctx: &Context,
    services: &crate::discovery::Discovery,
    subnets: &[String],
    groups: &[String],
) -> Result<Value, Error> {
    let mut resources = json!({"subnet":{},"security-group":{}});
    for (kind, action, parameter, collection, id_field, ids) in [
        (
            "subnet",
            "DescribeSubnets",
            "SubnetId",
            "subnetSet",
            "subnetId",
            subnets,
        ),
        (
            "security-group",
            "DescribeSecurityGroups",
            "GroupId",
            "securityGroupInfo",
            "groupId",
            groups,
        ),
    ] {
        if ids.is_empty() {
            continue;
        }
        let mut fields = vec![
            ("Action".to_owned(), action.to_owned()),
            ("Version".into(), "2016-11-15".into()),
        ];
        for (index, id) in ids.iter().enumerate() {
            fields.push((format!("{parameter}.{}", index + 1), id.clone()));
        }
        let fields: Vec<_> = fields
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect();
        let response = services.query(ctx, "ec2", &fields).await.map_err(|error| {
            if error.code.starts_with("InvalidSubnetID.") {
                Error::new(
                    "InvalidSubnet",
                    "Subnet does not exist in this account and region",
                )
            } else if error.code.starts_with("InvalidGroup.") {
                invalid("Security group does not exist in this account and region")
            } else {
                error
            }
        })?;
        let xml = roxmltree::Document::parse(&response)
            .map_err(|_| Error::internal("Invalid EC2 network response"))?;
        for item in xml
            .descendants()
            .filter(|n| n.has_tag_name(collection))
            .flat_map(|n| n.children().filter(|n| n.has_tag_name("item")))
        {
            let field = |key| {
                item.children()
                    .find(|n| n.has_tag_name(key))
                    .and_then(|n| n.text())
            };
            let id = field(id_field)
                .ok_or_else(|| Error::internal("Missing EC2 network resource ID"))?;
            resources[kind][id] =
                json!({id_field:id,"vpcId":field("vpcId"),"availabilityZone":field("availabilityZone")});
        }
    }
    Ok(resources)
}

#[cfg(feature = "discovery")]
pub(super) async fn cleanup(
    store: &Store,
    services: Option<&crate::discovery::Discovery>,
) -> Result<(), Error> {
    let pending = {
        let db = store.lock()?;
        let mut q=db.prepare("SELECT token,account,region FROM rds_networks n WHERE NOT EXISTS(SELECT 1 FROM rds_resources r WHERE r.account=n.account AND r.region=n.region AND r.kind IN ('db','cluster') AND json_extract(r.document,'$.Local.NetworkToken')=n.token)")?;
        q.query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    for (token, account, region) in pending {
        let services = services.ok_or_else(|| {
            Error::new(
                "ServiceDisabled",
                "RDS network cleanup requires EC2 discovery",
            )
        })?;
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        let result = services
            .json(
                &ctx,
                "ec2",
                "AwsEmulatedEc2.ReleaseRdsNetwork",
                &json!({"token":token}),
            )
            .await;
        match result {
            Ok(response) if response["token"] == token && response["released"] == true => {
                store
                    .lock()?
                    .execute("DELETE FROM rds_networks WHERE token=?1", [token])?;
            }
            Ok(_) => tracing::warn!("EC2 did not acknowledge RDS network release"),
            Err(error) => tracing::warn!(%error,"RDS network release will retry"),
        }
    }
    Ok(())
}

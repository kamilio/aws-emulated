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
        invalid(format!(
            "EC2 {kind} {id} does not exist in this account and region"
        ))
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
        let current = load(
            db,
            ctx,
            "subnetgroup",
            required(previous, "CacheSubnetGroupName")?,
        )?;
        if binding(current) != binding(previous.clone()) {
            return Err(Error::new(
                "InvalidParameterValue",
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
    let serverless = action == "CreateServerlessCache";
    let creation = serverless || matches!(action, "CreateCacheCluster" | "CreateReplicationGroup");
    if serverless && members(input, "SubnetIds")?.is_empty() {
        return Ok(None);
    }
    if !creation && !matches!(action, "CreateCacheSubnetGroup" | "ModifyCacheSubnetGroup") {
        return Ok(None);
    }
    if action == "ModifyCacheSubnetGroup" && members(input, "SubnetIds")?.is_empty() {
        return Ok(None);
    }
    let group = {
        let db = store.lock()?;
        let group = if action == "ModifyCacheSubnetGroup" || creation && !serverless {
            match text(input, "CacheSubnetGroupName") {
                Some(name) => Some(load(&db, ctx, "subnetgroup", &name.to_lowercase())?),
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
    let ids: Vec<String> = if creation && !serverless {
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
    if ids.is_empty() || ids.len() > 50 {
        return Err(invalid("Supply 1 to 50 subnets"));
    }
    if ids.iter().collect::<BTreeSet<_>>().len() != ids.len() {
        return Err(invalid("Duplicate subnet"));
    }
    if creation {
        let groups: Vec<String> = members(input, "SecurityGroupIds")?
            .into_values()
            .map(|v| Ok(required(&v, "Value")?.to_owned()))
            .collect::<Result<_, Error>>()?;
        let (kind, key) = match action {
            "CreateCacheCluster" => ("cluster", "CacheClusterId"),
            "CreateServerlessCache" => ("serverlesscache", "ServerlessCacheName"),
            _ => ("replicationgroup", "ReplicationGroupId"),
        };
        let owner = arn(ctx, kind, &name(input, key)?);
        let token = uuid::Uuid::new_v4().to_string();
        // The runtime's operation lock spans this intent through cache commit.
        // Cleanup can therefore distinguish interrupted creation from active work.
        store.lock()?.execute(
            "INSERT INTO elasticache_networks(token,account,region) VALUES(?1,?2,?3)",
            params![token, ctx.account, ctx.region],
        )?;
        let response = services
            .json(
                ctx,
                "ec2",
                "AwsEmulatedEc2.AcquireCacheNetwork",
                &json!({"token":token,"owner":owner,"subnets":ids,"groups":groups}),
            )
            .await?;
        if response["token"] != token || response["owner"] != owner {
            return Err(Error::internal(
                "EC2 did not acknowledge ElastiCache network ownership",
            ));
        }
        return Ok(Some(Prepared {
            group,
            resources: response["resources"].clone(),
            token: Some(token),
        }));
    }
    let mut fields = vec![
        ("Action".to_owned(), "DescribeSubnets".to_owned()),
        ("Version".into(), "2016-11-15".into()),
    ];
    for (index, id) in ids.iter().enumerate() {
        fields.push((format!("SubnetId.{}", index + 1), id.clone()));
    }
    let fields: Vec<_> = fields
        .iter()
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect();
    let response = services.query(ctx, "ec2", &fields).await.map_err(|error| {
        if error.code.starts_with("InvalidSubnetID.") {
            invalid("Subnet does not exist in this account and region")
        } else {
            error
        }
    })?;
    let xml = roxmltree::Document::parse(&response)
        .map_err(|_| Error::internal("Invalid EC2 subnet response"))?;
    let mut resources = json!({"subnet":{}});
    for item in xml
        .descendants()
        .filter(|n| n.has_tag_name("subnetSet"))
        .flat_map(|n| n.children().filter(|n| n.has_tag_name("item")))
    {
        let field = |key| {
            item.children()
                .find(|n| n.has_tag_name(key))
                .and_then(|n| n.text())
        };
        let id = field("subnetId").ok_or_else(|| Error::internal("Missing EC2 subnet ID"))?;
        resources["subnet"][id] = json!({"subnetId":id,"vpcId":field("vpcId"),"availabilityZone":field("availabilityZone")});
    }
    Ok(Some(Prepared {
        group,
        resources,
        token: None,
    }))
}

#[cfg(feature = "discovery")]
pub(super) async fn cleanup(
    store: &Store,
    services: Option<&crate::discovery::Discovery>,
) -> Result<(), Error> {
    let pending = {
        let db = store.lock()?;
        let mut q=db.prepare("SELECT token,account,region FROM elasticache_networks n WHERE NOT EXISTS(SELECT 1 FROM elasticache_resources r WHERE r.account=n.account AND r.region=n.region AND r.kind='cluster' AND json_extract(r.document,'$.Local.NetworkToken')=n.token)")?;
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
                "ElastiCache network cleanup requires EC2 discovery",
            )
        })?;
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        let response = services
            .json(
                &ctx,
                "ec2",
                "AwsEmulatedEc2.ReleaseCacheNetwork",
                &json!({"token":token}),
            )
            .await?;
        if response["token"] != token || response["released"] != true {
            return Err(Error::internal(
                "EC2 did not acknowledge ElastiCache network release",
            ));
        }
        store
            .lock()?
            .execute("DELETE FROM elasticache_networks WHERE token=?1", [token])?;
    }
    Ok(())
}

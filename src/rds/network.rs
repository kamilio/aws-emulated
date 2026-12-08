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
        let token = uuid::Uuid::new_v4().to_string();
        // The runtime's operation lock spans this intent through instance commit.
        // Cleanup can therefore distinguish interrupted creation from active work.
        store.lock()?.execute(
            "INSERT INTO rds_networks(token,account,region) VALUES(?1,?2,?3)",
            params![token, ctx.account, ctx.region],
        )?;
        let response = services
            .json(
                ctx,
                "ec2",
                "AwsEmulatedEc2.AcquireRdsNetwork",
                &json!({"token":token,"owner":owner,"subnets":ids,"groups":groups}),
            )
            .await?;
        if response["token"] != token || response["owner"] != owner {
            return Err(Error::internal(
                "EC2 did not acknowledge RDS network ownership",
            ));
        }
        return Ok(Some(Prepared {
            group,
            resources: response["resources"].clone(),
            token: Some(token),
        }));
    }
    let resources = describe(ctx, services, &ids, &[]).await?;
    Ok(Some(Prepared {
        group,
        resources,
        token: None,
    }))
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

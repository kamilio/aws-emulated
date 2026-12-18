//! Aurora PostgreSQL branches use independent, verified native base backups.
use super::*;
use chrono::Utc;
mod request;

fn find<'a>(docs: &'a [Value], name: &str) -> Result<&'a Value, Error> {
    docs.iter()
        .find(|doc| {
            doc["BranchArn"] == name
                || text(doc, "BranchName").is_some_and(|n| n.eq_ignore_ascii_case(name))
        })
        .ok_or_else(|| {
            let mut e = Error::new("BranchNotFound", "Branch does not exist");
            e.status = StatusCode::NOT_FOUND;
            e
        })
}

fn key<'a>(ctx: &Context, doc: &'a Value) -> Result<&'a str, Error> {
    Ok(resource(ctx, required(doc, "BranchArn")?)?.1)
}

pub(super) async fn dispatch(
    store: &Store,
    runtime: &Databases,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let _live = if action == "DescribeBranches" {
        None
    } else {
        Some(runtime.children.lock().await)
    };
    let (doc, source, name) = {
        let db = store.lock()?;
        let root_id = if action == "CreateBranch" {
            Some(required(input, "SourceDBClusterIdentifier")?)
        } else {
            text(input, "DBClusterIdentifier")
        };
        let root = root_id
            .map(|id| load(&db, ctx, "cluster", &clusters::cluster_name(ctx, id)?))
            .transpose()?;
        let mut docs = list(&db, ctx, "branch")?;
        if let Some(root) = &root {
            docs.retain(|doc| doc["RootArn"] == root["DBClusterArn"]);
        }
        if action == "DescribeBranches" {
            if let Some(name) = text(input, "BranchName") {
                if root.is_none() && !name.starts_with("arn:") {
                    return Err(invalid(
                        "BranchName requires DBClusterIdentifier or a branch ARN",
                    ));
                }
                docs = vec![find(&docs, name)?.clone()];
            }
            request::filter(input, &mut docs)?;
            return page(
                ctx,
                action,
                input,
                "Branches",
                docs.into_iter().map(public).collect(),
            );
        }
        let root = root.ok_or_else(|| invalid("Missing DBClusterIdentifier"))?;
        if action == "DeleteBranch" {
            let mut doc = find(&docs, required(input, "BranchName")?)?.clone();
            if doc["Status"] == "deleting"
                || docs.iter().any(|d| d["SourceArn"] == doc["BranchArn"])
            {
                return Err(Error::new(
                    "InvalidBranchState",
                    "Branch is deleting or still has children",
                ));
            }
            doc["Status"] = json!("deleting");
            save(&db, ctx, "branch", key(ctx, &doc)?, &doc)?;
            return Ok(json!({"Branch":public(doc)}));
        }
        let mut doc = request::settings(input)?;
        if runtime.pglite.is_some()
            || root["Engine"] != "aurora-postgresql"
            || !matches!(
                ctx.region.as_str(),
                "us-east-2" | "eu-central-1" | "ap-south-1"
            )
            || required(&root, "EngineVersion")?
                .split('.')
                .next()
                .and_then(|s| s.parse::<u32>().ok())
                .is_none_or(|v| v < 17)
        {
            return Err(Error::new(
                "InvalidBranchSource",
                "Branches require native Aurora PostgreSQL 17+ in a supported preview region",
            ));
        }
        let writer = root["DBClusterMembers"]
            .as_array()
            .into_iter()
            .flatten()
            .find(|m| m["IsClusterWriter"] == true)
            .ok_or_else(|| {
                Error::new(
                    "InvalidDBClusterStateFault",
                    "The cluster must have a writer",
                )
            })?;
        if root["Status"] != "available"
            || load(&db, ctx, "db", required(writer, "DBInstanceIdentifier")?)?["DBInstanceStatus"]
                != "available"
        {
            return Err(Error::new(
                "InvalidDBClusterStateFault",
                "The cluster and its writer must be available",
            ));
        }
        if find(&docs, required(&doc, "BranchName")?).is_ok() {
            return Err(Error::new(
                "BranchAlreadyExists",
                "Branch names are unique within a cluster",
            ));
        }
        if docs.len() >= 50
            || db.query_row(
                "SELECT count(*) FROM rds_resources WHERE account=?1 AND kind='branch'",
                [&ctx.account],
                |r| r.get::<_, i64>(0),
            )? >= 2000
        {
            return Err(Error::new("BranchQuotaExceeded", "Branch quota exceeded"));
        }
        let now = Utc::now();
        let source = if let Some(name) = text(input, "SourceBranchName") {
            let parent = find(&docs, name)?;
            if parent["SourceArn"] != root["DBClusterArn"] {
                return Err(Error::new(
                    "InvalidBranchSource",
                    "Only one level of child branches is supported",
                ));
            }
            let expiry = crate::rds::backups::time(&parent["BranchExpiryTime"])?;
            if parent["Status"] != "available" || (expiry - now).num_seconds() < 3600 {
                return Err(Error::new(
                    "InvalidBranchState",
                    "Source must be available with at least one hour remaining",
                ));
            }
            doc["TtlSeconds"] = json!((expiry - now).num_seconds());
            doc["BranchExpiryTime"] = parent["BranchExpiryTime"].clone();
            doc["SourceArn"] = parent["BranchArn"].clone();
            parent
        } else {
            doc["BranchExpiryTime"] = json!(
                (now + chrono::Duration::seconds(doc["TtlSeconds"].as_i64().unwrap())).to_rfc3339()
            );
            doc["SourceArn"] = root["DBClusterArn"].clone();
            &root
        };
        let id = uuid::Uuid::new_v4();
        let resource_id = format!("br-{}", &id.simple().to_string()[..17]);
        let name = format!(
            "{}/{}",
            required(&root, "DbClusterResourceId")?,
            resource_id
        );
        doc["BranchArn"] = json!(arn(ctx, "branch", &name));
        doc["BranchResourceId"] = json!(resource_id);
        doc["Status"] = json!("creating");
        doc["RootArn"] = root["DBClusterArn"].clone();
        doc["BranchCreateTime"] = json!(now.to_rfc3339());
        doc["Tags"] = json!(tags(input)?);
        doc["HttpEndpointEnabled"] = json!(false);
        doc["InternetAccessGatewayEnabled"] = json!(false);
        doc["IAMDatabaseAuthenticationEnabled"] = json!(false);
        doc["Local"] = json!({"Id":id.to_string(),"Parameters":root["Local"]["Parameters"]});
        if let Some(parent) = source.get("BranchName") {
            doc["Local"]["SourceBranchName"] = parent.clone();
        }
        for field in [
            "Engine",
            "EngineVersion",
            "DBClusterParameterGroup",
            "DBSubnetGroup",
            "VpcSecurityGroups",
            "StorageEncrypted",
        ] {
            if let Some(value) = root.get(field) {
                doc[field] = value.clone();
            }
        }
        let port = TcpListener::bind((runtime.bind, 0))
            .map_err(runtime_error)?
            .local_addr()
            .map_err(runtime_error)?
            .port();
        if readers::endpoint_address(runtime).is_some() {
            let public_port = root["Port"]
                .as_u64()
                .ok_or_else(|| invalid("Missing cluster port"))?
                as u16;
            doc["Endpoint"] = json!(loopback_address(public_port)?);
            doc["Port"] = json!(public_port);
            doc["Local"]["NativePort"] = json!(port);
        } else {
            doc["Endpoint"] = json!(runtime.host);
            doc["Port"] = json!(port);
        }
        save(&db, ctx, "branch", &name, &doc)?;
        (doc, source.clone(), name)
    };
    // Capture before returning so subsequent source writes cannot leak into this copy.
    if let Err(error) = snapshots::capture_to(runtime, &source, &runtime.directory(&doc)?).await {
        store.lock()?.execute("DELETE FROM rds_resources WHERE account=?1 AND region=?2 AND kind='branch' AND name=?3", params![ctx.account,ctx.region,name])?;
        runtime.remove(&doc).await?;
        return Err(error);
    }
    Ok(json!({"Branch":public(doc)}))
}

pub(super) async fn reconcile(
    runtime: &Databases,
    store: &Store,
    live: &mut HashMap<String, Child>,
    recover: bool,
) -> Result<(), Error> {
    let rows = {
        let db = store.lock()?;
        let mut stmt=db.prepare("SELECT account,region,document FROM rds_resources WHERE kind='branch' AND (?1 OR json_extract(document,'$.Status') IN ('creating','deleting') OR julianday(json_extract(document,'$.BranchExpiryTime'))<=julianday('now')) ORDER BY json_extract(document,'$.Local.SourceBranchName') IS NULL")?;
        stmt.query_map([recover], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    for (account, region, raw) in rows {
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            access_key: String::new(),
            identity: None,
        };
        let doc: Value = serde_json::from_str(&raw)?;
        let id = required(&doc["Local"], "Id")?;
        if doc["Status"] == "deleting"
            || crate::rds::backups::time(&doc["BranchExpiryTime"])? <= Utc::now()
        {
            members::stop(runtime, &format!("{id}:endpoint")).await?;
            if let Some(mut child) = live.remove(id) {
                stop_child(&mut child).await;
            }
            runtime.remove(&doc).await?;
            store.lock()?.execute("DELETE FROM rds_resources WHERE account=?1 AND region=?2 AND kind='branch' AND name=?3",params![ctx.account,ctx.region,key(&ctx,&doc)?])?;
        } else if doc["Status"] == "creating" || doc["Status"] == "available" {
            let dir = runtime.directory(&doc)?;
            let backup = dir.join("backup");
            let result = async {
                if doc["Status"] == "creating" && backup.exists() {
                    snapshots::verify(runtime, &backup).await?;
                    fs::rename(&backup, dir.join("pgdata")).map_err(runtime_error)?;
                }
                runtime.start(live, &doc).await
            }
            .await;
            let status = match result {
                Ok(()) => "available",
                Err(error) => {
                    tracing::warn!(%error,branch=%id,"Branch startup failed");
                    "failed"
                }
            };
            let db = store.lock()?;
            let name = key(&ctx, &doc)?;
            db.execute("UPDATE rds_resources SET document=json_set(document,'$.Status',?4) WHERE account=?1 AND region=?2 AND kind='branch' AND name=?3",params![ctx.account,ctx.region,name,status])?;
        }
    }
    Ok(())
}

// Branches inherit the root's applied parameters. Pending-reboot values stay on the root.
pub(super) async fn reload(runtime: &Databases, store: &Store, ctx: &Context) -> Result<(), Error> {
    let docs = list(&*store.lock()?, ctx, "branch")?;
    for mut branch in docs {
        if !matches!(text(&branch, "Status"), Some("creating" | "available")) {
            continue;
        }
        let root_id = clusters::cluster_name(ctx, required(&branch, "RootArn")?)?;
        let root = load(&*store.lock()?, ctx, "cluster", &root_id)?;
        if branch["Local"]["Parameters"] == root["Local"]["Parameters"]
            && branch["DBClusterParameterGroup"] == root["DBClusterParameterGroup"]
        {
            continue;
        }
        branch["Local"]["Parameters"] = root["Local"]["Parameters"].clone();
        branch["DBClusterParameterGroup"] = root["DBClusterParameterGroup"].clone();
        if branch["Status"] == "available" {
            runtime.reload(&branch).await?;
        }
        store.lock()?.execute("UPDATE rds_resources SET document=json_set(document,'$.Local.Parameters',json(?4),'$.DBClusterParameterGroup',?5) WHERE account=?1 AND region=?2 AND kind='branch' AND name=?3",
            params![ctx.account,ctx.region,key(ctx,&branch)?,branch["Local"]["Parameters"].to_string(),required(&branch,"DBClusterParameterGroup")?])?;
    }
    Ok(())
}

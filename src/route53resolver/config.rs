use super::*;

pub(super) fn autodefined_reverse_enabled(
    db: &Connection,
    ctx: &Context,
    vpc: &str,
) -> Result<bool, Error> {
    match load(db, ctx, "resolver-config", vpc) {
        Ok(doc) => Ok(doc["AutodefinedReverse"] != "DISABLED"),
        Err(error) if error.code == "ResourceNotFoundException" => Ok(true),
        Err(error) => Err(error),
    }
}

fn document(db: &Connection, ctx: &Context, vpc: &str) -> Result<Value, Error> {
    match load(db, ctx, "resolver-config", vpc) {
        Ok(doc) => Ok(doc),
        Err(error) if error.code == "ResourceNotFoundException" => {
            let digest = format!(
                "{:x}",
                Sha256::digest(format!("{}|{}|{vpc}", ctx.account, ctx.region))
            );
            Ok(
                json!({"Id":format!("rslvr-rc-{}", &digest[..17]), "ResourceId":vpc,
                "OwnerId":ctx.account, "AutodefinedReverse":"ENABLED"}),
            )
        }
        Err(error) => Err(error),
    }
}

pub(super) async fn handle(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
    services: Option<&Discovery>,
) -> Result<Value, Error> {
    let resource = if action == "ListResolverConfigs" {
        if input
            .get("MaxResults")
            .is_some_and(|v| v.as_u64().is_none_or(|n| !(5..=100).contains(&n)))
        {
            return Err(invalid("MaxResults must be between 5 and 100"));
        }
        None
    } else {
        let resource = required(input, "ResourceId")?;
        if resource.len() > 64
            || !resource.starts_with("vpc-")
            || !resource[4..].bytes().all(|b| b.is_ascii_hexdigit())
            || resource.len() <= 4
        {
            return Err(invalid("ResourceId must be a VPC ID"));
        }
        Some(resource)
    };
    let status = if action == "UpdateResolverConfig" {
        Some(match required(input, "AutodefinedReverseFlag")? {
            "ENABLE" => "ENABLED",
            "DISABLE" => "DISABLED",
            "USE_LOCAL_RESOURCE_SETTING" => "USE_LOCAL_RESOURCE_SETTING",
            _ => return Err(invalid("Invalid AutodefinedReverseFlag")),
        })
    } else {
        None
    };
    let mut result = endpoints::call(
        store,
        ctx,
        services,
        &endpoints::source(store, services)?,
        "ListResolverVpcs",
        &json!({"VpcId":resource}),
    )
    .await?;
    let vpcs: Vec<String> = serde_json::from_value(result["VpcIds"].take())?;
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let result = if let Some(vpc) = resource {
        if !vpcs.iter().any(|id| id == vpc) {
            return Err(missing());
        }
        let mut doc = document(&tx, ctx, vpc)?;
        if let Some(status) = status {
            doc["AutodefinedReverse"] = json!(status);
            tx.execute("INSERT INTO resolver_resources(account,region,kind,id,document) VALUES(?1,?2,'resolver-config',?3,?4) ON CONFLICT(account,region,kind,id) DO UPDATE SET document=excluded.document",
                params![ctx.account, ctx.region, vpc, doc.to_string()])?;
        }
        json!({"ResolverConfig":doc})
    } else {
        let values = vpcs
            .iter()
            .map(|vpc| document(&tx, ctx, vpc))
            .collect::<Result<Vec<_>, _>>()?;
        page(&tx, ctx, action, input, "ResolverConfigs", "Id", values)?
    };
    tx.commit()?;
    Ok(result)
}

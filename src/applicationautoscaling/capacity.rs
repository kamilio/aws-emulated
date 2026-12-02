use super::*;

fn table(resource: &str) -> &'static str {
    if resource_scope(resource).0 == "kafka" {
        "application_scaling_kafka"
    } else {
        "application_scaling_ecs"
    }
}
#[cfg(feature = "discovery")]
fn destination(resource: &str) -> (&'static str, &'static str, &'static str) {
    if resource_scope(resource).0 == "kafka" {
        ("kafka", "AwsEmulatedKafka", "ReadScalingCluster")
    } else {
        ("ecs", "AwsEmulatedEcs", "ReadScalingService")
    }
}

fn busy(message: &str) -> Error {
    let mut error = Error::new("ResourceContention", message);
    error.status = axum::http::StatusCode::SERVICE_UNAVAILABLE;
    error
}

pub(super) fn observation(
    db: &Connection,
    ctx: &Context,
    resource: &str,
) -> Result<Option<Value>, Error> {
    let saved: Option<(String, f64)> = db
        .query_row(
            &format!(
                "SELECT document,observed FROM {} WHERE account=?1 AND region=?2 AND resource=?3",
                table(&resource)
            ),
            params![ctx.account, ctx.region, resource],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let Some((raw, observed)) = saved else {
        return Ok(None);
    };
    if now() - observed > 5.0 {
        return Err(busy("A fresh independent capacity observation is required"));
    }
    Ok(Some(serde_json::from_str(&raw)?))
}

pub(super) fn service(
    db: &Connection,
    ctx: &Context,
    resource: &str,
) -> Result<Option<Value>, Error> {
    let Some(view) = observation(db, ctx, resource)? else {
        return Ok(None);
    };
    let mut service = view["Service"].clone();
    let pending:Option<String>=db.query_row("SELECT document FROM application_scaling_capacity WHERE account=?1 AND region=?2 AND resource=?3",params![ctx.account,ctx.region,resource],|r|r.get(0)).optional()?;
    if let Some(raw) = pending {
        service["desiredCount"] = serde_json::from_str::<Value>(&raw)?["DesiredCount"].clone();
    }
    Ok(Some(service))
}

pub(super) fn scale(
    db: &Connection,
    ctx: &Context,
    resource: &str,
    desired: u64,
    cause: &str,
    cooldown: f64,
) -> Result<bool, Error> {
    let saved: Option<(String, String)> = db
        .query_row(
            &format!(
                "SELECT owner,document FROM {} WHERE account=?1 AND region=?2 AND resource=?3",
                table(&resource)
            ),
            params![ctx.account, ctx.region, resource],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let Some((owner, raw)) = saved else {
        return Ok(false);
    };
    observation(db, ctx, resource)?;
    if db.query_row("SELECT EXISTS(SELECT 1 FROM application_scaling_capacity WHERE account=?1 AND region=?2 AND resource=?3)",params![ctx.account,ctx.region,resource],|r|r.get::<_,bool>(0))? {return Err(busy("A capacity change is awaiting acknowledgement"));}
    let current: Value = serde_json::from_str(&raw)?;
    let id = uuid::Uuid::new_v4().to_string();
    let kafka = resource_scope(resource).0 == "kafka";
    let mut document = json!({"RequestId":id,"ResourceId":resource,"OwnerARN":owner,"Lifetime":current["Lifetime"],"Revision":current["Revision"]});
    document[if kafka { "VolumeSize" } else { "DesiredCount" }] = json!(desired);
    if kafka {
        document["Cooldown"] = json!(cooldown);
    }
    let description = if kafka {
        format!("Setting broker storage to {desired} GiB.")
    } else {
        format!("Setting desired count to {desired}.")
    };
    let activity = activity(
        db,
        ctx,
        resource,
        json!({"Description":description,"Cause":cause,"StatusCode":"InProgress","StatusMessage":"Waiting for the independent service to acknowledge capacity"}),
    )?;
    db.execute("INSERT INTO application_scaling_capacity(account,region,resource,id,document,activity) VALUES(?1,?2,?3,?4,?5,?6)",params![ctx.account,ctx.region,resource,id,document.to_string(),activity])?;
    Ok(true)
}

pub(super) fn remove(db: &Connection, ctx: &Context, resource: &str) -> Result<(), Error> {
    db.execute(&format!("INSERT OR IGNORE INTO application_scaling_capacity_cleanup(account,region,resource,owner) SELECT account,region,resource,owner FROM {} WHERE account=?1 AND region=?2 AND resource=?3",table(&resource)),params![ctx.account,ctx.region,resource])?;
    db.execute("UPDATE application_scaling_activities SET document=json_set(document,'$.StatusCode','Failed','$.StatusMessage','Scaling target deregistered before capacity acknowledgement','$.EndTime',?4) WHERE id IN (SELECT activity FROM application_scaling_capacity WHERE account=?1 AND region=?2 AND resource=?3)",params![ctx.account,ctx.region,resource,now()])?;
    Ok(())
}

#[cfg(feature = "discovery")]
fn validate(resource: &str, response: &Value) -> Result<(), Error> {
    if resource_scope(resource).0 == "kafka" {
        kafka::name(resource)?;
        if response["ClusterARN"] != resource
            || response["Lifetime"] != resource
            || response["Revision"].as_str().is_none_or(str::is_empty)
            || response["VolumeSize"]
                .as_u64()
                .is_none_or(|v| !(1..=16384).contains(&v))
            || !(response["LastExpansion"].is_null()
                || response["LastExpansion"].as_f64().is_some())
        {
            return Err(Error::internal("Invalid MSK storage observation"));
        }
        return Ok(());
    }
    parts(resource)?;
    for field in ["Lifetime", "Revision"] {
        uuid::Uuid::parse_str(required(response, field)?)
            .map_err(|_| Error::internal("Invalid ECS observation identity"))?;
    }
    let service = &response["Service"];
    if service["status"] != "ACTIVE"
        || service["desiredCount"].as_u64().is_none_or(|v| v > 10000)
        || service["runningCount"].as_u64().is_none()
        || !service["deployments"].is_array()
    {
        return Err(Error::internal("Invalid ECS service observation"));
    }
    Ok(())
}

#[cfg(feature = "discovery")]
pub(super) async fn registration(
    store: &Store,
    services: Option<&crate::discovery::Discovery>,
    ctx: &Context,
    input: &Value,
) -> Result<Option<Value>, Error> {
    scope(input, true)?;
    let resource = required(input, "ResourceId")?;
    validate_resource(required(input, "ServiceNamespace")?, resource)?;
    let (service, prefix, read) = destination(resource);
    let catalog = if service == "kafka" {
        "msk_clusters"
    } else {
        "ecs_services"
    };
    let binding = {
        let db = store.lock()?;
        let binding: Option<(String, String)> = db
            .query_row(
                &format!(
                    "SELECT owner,lifetime FROM {} WHERE account=?1 AND region=?2 AND resource=?3",
                    table(&resource)
                ),
                params![ctx.account, ctx.region, resource],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        let local:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name=?4) OR EXISTS(SELECT 1 FROM application_scaling_targets WHERE account=?1 AND region=?2 AND resource=?3)",params![ctx.account,ctx.region,resource,catalog],|r|r.get(0))?;
        if binding.is_none() && (local || services.is_none()) {
            return Ok(None);
        };
        if db.query_row("SELECT EXISTS(SELECT 1 FROM application_scaling_capacity WHERE account=?1 AND region=?2 AND resource=?3)",params![ctx.account,ctx.region,resource],|r|r.get::<_,bool>(0))? {return Err(busy("A capacity change is awaiting acknowledgement"));}
        binding
    };
    let mut response = services
        .ok_or_else(|| busy("Independent capacity requires discovery"))?
        .json(
            ctx,
            service,
            &format!("{prefix}.{read}"),
            &json!({"ResourceId":resource}),
        )
        .await
        .map_err(|error| {
            if service == "kafka" && !error.status.is_server_error() {
                invalid(error.message)
            } else {
                error
            }
        })?;
    validate(resource, &response)?;
    if binding
        .as_ref()
        .is_some_and(|(_, lifetime)| response["Lifetime"] != *lifetime)
    {
        return Err(busy(
            "The registered resource was replaced; deregister the old target first",
        ));
    }
    response["OwnerBefore"] = json!(binding.map(|(owner, _)| owner));
    Ok(Some(response))
}

pub(super) fn bind(
    db: &Connection,
    ctx: &Context,
    resource: &str,
    owner: &str,
    existed: bool,
    view: &Value,
) -> Result<(), Error> {
    if (existed && view["OwnerBefore"] != owner) || (!existed && !view["OwnerBefore"].is_null()) {
        return Err(busy("The scaling target changed during capacity lookup"));
    }
    db.execute(&format!("INSERT INTO {}(account,region,resource,owner,lifetime,document,observed) VALUES(?1,?2,?3,?4,?5,?6,?7) ON CONFLICT(account,region,resource) DO UPDATE SET document=excluded.document,observed=excluded.observed",table(&resource)),params![ctx.account,ctx.region,resource,owner,required(view,"Lifetime")?,view.to_string(),now()])?;
    Ok(())
}

#[cfg(feature = "discovery")]
pub(super) async fn deliver(
    store: &Store,
    services: &crate::discovery::Discovery,
    ctx: &Context,
    resource: &str,
) -> Result<(), Error> {
    let saved:Option<(String,String,String,u32)>=store.lock()?.query_row("SELECT id,document,activity,attempts FROM application_scaling_capacity WHERE account=?1 AND region=?2 AND resource=?3 AND available<=?4",params![ctx.account,ctx.region,resource,now()],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).optional()?;
    let Some((id, raw, activity, attempts)) = saved else {
        return Ok(());
    };
    let input: Value = serde_json::from_str(&raw)?;
    let (service, prefix, _) = destination(resource);
    let response = services
        .json(
            ctx,
            service,
            &format!("{prefix}.ApplyScalingCapacity"),
            &input,
        )
        .await;
    let response = match response {
        Ok(response) => response,
        Err(error) => {
            store.lock()?.execute("UPDATE application_scaling_capacity SET attempts=attempts+1,available=?4,last_error=?5 WHERE account=?1 AND region=?2 AND id=?3",params![ctx.account,ctx.region,id,now()+(1u64<<attempts.min(6)).min(60) as f64,error.to_string()])?;
            return Err(error);
        }
    };
    if response.get("Error").is_none() {
        validate(resource, &response)?;
    }
    let error = response
        .get("Error")
        .map(|e| Ok::<_, Error>(Error::new(required(e, "Code")?, required(e, "Message")?)))
        .transpose()?;
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    if !tx.query_row("SELECT EXISTS(SELECT 1 FROM application_scaling_capacity WHERE account=?1 AND region=?2 AND id=?3)",params![ctx.account,ctx.region,id],|r|r.get::<_,bool>(0))? {return Ok(())};
    if error.is_none() {
        tx.execute(&format!("UPDATE {} SET document=?4,observed=?5 WHERE account=?1 AND region=?2 AND resource=?3 AND owner=?6",table(&resource)),params![ctx.account,ctx.region,resource,response.to_string(),now(),required(&input,"OwnerARN")?])?;
    }
    tx.execute("UPDATE application_scaling_activities SET document=json_set(document,'$.StatusCode',?2,'$.StatusMessage',?3,'$.EndTime',?4) WHERE id=?1",params![activity,if error.is_some(){"Failed"}else{"Successful"},error.as_ref().map(ToString::to_string).unwrap_or_else(||if service=="kafka" {"MSK broker storage updated".into()} else {"ECS desired count updated".into()}),now()])?;
    tx.execute(
        "DELETE FROM application_scaling_capacity WHERE account=?1 AND region=?2 AND id=?3",
        params![ctx.account, ctx.region, id],
    )?;
    tx.commit()?;
    if let Some(error) = error {
        return Err(error);
    };
    Ok(())
}

/// Refresh independent capacity observations and deliver durable requests without store locks.
#[cfg(feature = "discovery")]
pub async fn tick(
    store: &Store,
    services: Option<&crate::discovery::Discovery>,
) -> Result<(), Error> {
    let Some(services) = services else {
        return Ok(());
    };
    let cleanup = {
        let db = store.lock()?;
        let mut stmt=db.prepare("SELECT account,region,resource,owner FROM application_scaling_capacity_cleanup ORDER BY account,region,owner LIMIT 100")?;
        stmt.query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    let rows = {
        let db = store.lock()?;
        let mut stmt=db.prepare("SELECT account,region,resource,owner,lifetime FROM application_scaling_ecs UNION ALL SELECT account,region,resource,owner,lifetime FROM application_scaling_kafka ORDER BY account,region,resource")?;
        stmt.query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, String>(4)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    use futures_util::{StreamExt, TryStreamExt};
    let cleanup=futures_util::stream::iter(cleanup).map(|(account,region,resource,owner)|async move {
        let ctx=Context{account,region,endpoint:String::new(),identity:None,access_key:String::new()};
        let (service,prefix,_)=destination(&resource);
        match services.json(&ctx,service,&format!("{prefix}.ReleaseScalingTarget"),&json!({"ResourceId":resource,"OwnerARN":owner})).await {
            Ok(_)=>{store.lock()?.execute("DELETE FROM application_scaling_capacity_cleanup WHERE account=?1 AND region=?2 AND owner=?3",params![ctx.account,ctx.region,owner])?;}
            Err(error)=>tracing::warn!(%error,%resource,"Scaling release will retry"),
        }
        Ok::<_,Error>(())
    }).buffer_unordered(8).try_collect::<Vec<_>>();
    let observations=futures_util::stream::iter(rows).map(|(account,region,resource,owner,lifetime)|async move {

        let ctx=Context{account,region,endpoint:String::new(),identity:None,access_key:String::new()};
        if let Err(error)=deliver(store,services,&ctx,&resource).await {tracing::warn!(%error,%resource,"Independent capacity delivery failed");}
        let before:Option<String>=store.lock()?.query_row(&format!("SELECT document FROM {} WHERE account=?1 AND region=?2 AND resource=?3 AND owner=?4",table(&resource)),params![ctx.account,ctx.region,resource,owner],|r|r.get(0)).optional()?;
        let Some(before)=before else{return Ok::<_,Error>(())};
        let (service,prefix,read)=destination(&resource);
        let result=services.json(&ctx,service,&format!("{prefix}.{read}"),&json!({"ResourceId":resource})).await;
        match result.and_then(|view|{validate(&resource,&view)?;Ok(view)}) {
            Ok(view) if view["Lifetime"]==lifetime=>{
                store.lock()?.execute(&format!("UPDATE {} SET document=?4,observed=?5 WHERE account=?1 AND region=?2 AND resource=?3 AND owner=?6 AND document=?7",table(&resource)),params![ctx.account,ctx.region,resource,view.to_string(),now(),owner,before])?;
            }
            Ok(_)=>tracing::warn!(%resource,"Registered resource was replaced; retaining its original binding"),
            Err(error)=>tracing::warn!(%error,%resource,"Independent capacity observation will retry"),
        }
        Ok::<_,Error>(())
    }).buffer_unordered(8).try_collect::<Vec<_>>();
    tokio::try_join!(cleanup, observations)?;
    Ok(())
}

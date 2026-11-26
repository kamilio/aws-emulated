use super::*;
use runtime::Tasks;

fn local_registry(ctx: &Context, image: &str) -> bool {
    let Ok(url) = url::Url::parse(&format!("http://{image}")) else {
        return false;
    };
    let host = url.host_str().unwrap_or_default();
    if host.contains(".dkr.ecr.")
        && (host.ends_with(".amazonaws.com") || host.ends_with(".amazonaws.com.cn"))
    {
        return true;
    }
    let Ok(endpoint) = url::Url::parse(&ctx.endpoint) else {
        return false;
    };
    url.host_str() == endpoint.host_str()
        && url.port().or(endpoint.port_or_known_default()) == endpoint.port_or_known_default()
        && url
            .path()
            .trim_start_matches('/')
            .split('/')
            .next()
            .is_some_and(|part| part.len() == 12 && part.bytes().all(|b| b.is_ascii_digit()))
}

pub(super) fn pin(
    tasks: &Tasks,
    arn: &str,
    container: &Value,
    internal: &Value,
) -> Result<Option<Value>, Error> {
    let parts = arn.split(':').collect::<Vec<_>>();
    let ctx = Context {
        account: parts[4].into(),
        region: parts[3].into(),
        endpoint: internal["endpoint"].as_str().unwrap_or_default().into(),
        access_key: String::new(),
        identity: None,
    };
    let uri = required(container, "image")?;
    if !local_registry(&ctx, uri) {
        return Ok(None);
    }
    #[cfg(not(feature = "ecr"))]
    {
        let _ = tasks;
        Err(Error::new(
            "TaskImageModuleUnavailable",
            "Local ECS image startup requires the ECR module",
        ))
    }
    #[cfg(feature = "ecr")]
    {
        let mut db = tasks.store.lock()?;
        let tx = db.transaction()?;
        let (saved, task): (String, String) = tx.query_row(
            "SELECT internal,document FROM ecs_tasks WHERE arn=?1",
            [arn],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        let mut saved: Value = serde_json::from_str(&saved)?;
        let task: Value = serde_json::from_str(&task)?;
        let name = required(container, "name")?;
        if let Some(image) = saved["images"].get(name) {
            return Ok(Some(image.clone()));
        }
        let platform = if internal["definition"]["runtimePlatform"]["cpuArchitecture"] == "ARM64" {
            "arm64"
        } else {
            "amd64"
        };
        let service = if container["versionConsistency"] != "disabled"
            && let Some(service) = saved["serviceArn"].as_str()
        {
            let document: String = tx.query_row(
                "SELECT internal FROM ecs_services WHERE arn=?1",
                [service],
                |r| r.get(0),
            )?;
            Some((service, serde_json::from_str::<Value>(&document)?))
        } else {
            None
        };
        let deployment = task["startedBy"].as_str().unwrap_or_default();
        let mut image = match service
            .as_ref()
            .and_then(|(_, s)| s["images"][deployment].get(name))
        {
            Some(image) => image.clone(),
            None => crate::ecr::deployment(&tx, &ctx, uri, Some(platform))?,
        };
        for field in ["ImageConfiguration", "ImageUri", "ResolvedImageUri", "Size"] {
            image.as_object_mut().expect("image").remove(field);
        }
        if let Some((service, mut document)) = service {
            if !document["images"].is_object() {
                document["images"] = json!({});
            }
            if !document["images"][deployment].is_object() {
                document["images"][deployment] = json!({});
            }
            document["images"][deployment][name] = image.clone();
            tx.execute("UPDATE ecs_services SET internal=json_set(internal,'$.images',json(?2)) WHERE arn=?1", params![service, document["images"].to_string()])?;
            let deployment_arn = format!(
                "{}/{}",
                service.replacen(":service/", ":service-deployment/", 1),
                deployment.trim_start_matches("ecs-svc/")
            );
            let revision: String = tx.query_row(
                "SELECT revision FROM ecs_service_deployments WHERE arn=?1",
                [&deployment_arn],
                |r| r.get(0),
            )?;
            let mut revision: Value = serde_json::from_str(&revision)?;
            if !revision["containerImages"].is_array() {
                revision["containerImages"] = json!([]);
            }
            let images = revision["containerImages"].as_array_mut().expect("images");
            if !images.iter().any(|i| i["containerName"] == name) {
                images.push(
                    json!({"containerName":name,"image":uri,"imageDigest":image["SourceDigest"]}),
                );
                images.sort_by(|a, b| {
                    a["containerName"]
                        .as_str()
                        .cmp(&b["containerName"].as_str())
                });
                tx.execute(
                    "UPDATE ecs_service_deployments SET revision=?2 WHERE arn=?1",
                    params![deployment_arn, revision.to_string()],
                )?;
            }
        }
        if !saved["images"].is_object() {
            saved["images"] = json!({});
        }
        saved["images"][name] = image.clone();
        tx.execute(
            "UPDATE ecs_tasks SET internal=json_set(internal,'$.images',json(?2)) WHERE arn=?1",
            params![arn, saved["images"].to_string()],
        )?;
        tx.commit()?;
        Ok(Some(image))
    }
}

pub(super) async fn load(tasks: &Tasks, image: &Value) -> Result<String, Error> {
    #[cfg(feature = "ecr")]
    {
        crate::ecr::load_image(
            &tasks.docker,
            &tasks.store,
            image,
            &format!("aws-emulated-ecs-{}", tasks.owner),
            &tasks.images,
        )
        .await
    }
    #[cfg(not(feature = "ecr"))]
    {
        let _ = (tasks, image);
        Err(Error::new(
            "TaskImageModuleUnavailable",
            "Local ECS image startup requires the ECR module",
        ))
    }
}

pub(super) async fn cleanup(tasks: &Tasks, task: &Value) -> Result<(), Error> {
    let arn = required(task, "taskArn")?;
    let images = {
        let db = tasks.store.lock()?;
        let saved: String =
            db.query_row("SELECT internal FROM ecs_tasks WHERE arn=?1", [arn], |r| {
                r.get(0)
            })?;
        let saved: Value = serde_json::from_str(&saved)?;
        let mut images = BTreeSet::new();
        for image in saved["images"]
            .as_object()
            .into_iter()
            .flat_map(|v| v.values())
        {
            let digest = required(image, "Digest")?;
            let used:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM ecs_tasks,json_each(ecs_tasks.internal,'$.images') AS images WHERE arn!=?1 AND json_extract(ecs_tasks.internal,'$.cleaned')=0 AND json_extract(images.value,'$.Digest')=?2)",params![arn,digest],|r|r.get(0))?;
            if !used {
                images.insert(format!(
                    "aws-emulated-ecs-{}:{}",
                    tasks.owner,
                    digest.trim_start_matches("sha256:")
                ));
            }
        }
        images
    };
    for tag in images {
        let (status, _) = crate::docker::request(
            &tasks.docker,
            axum::http::Method::DELETE,
            &format!("/images/{tag}"),
            Vec::new(),
        )
        .await?;
        if !status.is_success() && status != axum::http::StatusCode::NOT_FOUND {
            return Err(Error::new(
                "TaskImageCleanupFailed",
                "Imported ECS image remains in use or cannot be removed",
            ));
        }
        tasks.images.lock().await.remove(&tag);
    }
    Ok(())
}

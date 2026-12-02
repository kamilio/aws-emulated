use super::*;
use crate::discovery::Discovery;

#[allow(clippy::too_many_arguments)]
pub async fn handle(
    store: &Store,
    ctx: &Context,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    body: Bytes,
    services: Option<&Discovery>,
) -> Response {
    let mut ctx = ctx.clone();
    let checked = async {
        ctx.resolve_credentials(store, headers, uri)?;
        let input = input(&body)?;
        #[cfg(feature = "servicediscovery")]
        let integrations = {
            let path = control::path(uri)?;
            let db = store.lock()?;
            if *method == Method::PUT
                && path.get(1).is_some_and(|v| v == "apis")
                && matches!(path.len(), 2 | 3)
            {
                if let Some(id) = path.get(2) {
                    api(&db, &ctx, id)?;
                }
                openapi::integrations(uri, &input)?
            } else if path.get(1).is_some_and(|v| v == "apis")
                && path.get(3).is_some_and(|v| v == "integrations")
            {
                if path.len() == 4 && *method == Method::POST {
                    api(&db, &ctx, &path[2])?;
                    vec![input]
                } else if path.len() == 5 && *method == Method::PATCH {
                    api(&db, &ctx, &path[2])?;
                    let mut current = resource(&db, &path[2], "integrations", &path[4])?;
                    control::merge(&mut current, &input);
                    vec![current]
                } else {
                    vec![]
                }
            } else {
                vec![]
            }
        };
        #[cfg(not(feature = "servicediscovery"))]
        let integrations = {
            let _ = input;
            vec![]
        };
        zones(store, &ctx, &integrations, services).await
    }
    .await;
    match checked {
        Ok(zones) => handle_checked(store, &ctx, method, uri, headers, body, &zones),
        Err(error) => {
            let mut response = error_response(error);
            response.headers_mut().insert(
                "x-amzn-requestid",
                uuid::Uuid::new_v4().to_string().parse().expect("UUID"),
            );
            response
        }
    }
}

pub(super) async fn zones(
    _store: &Store,
    _ctx: &Context,
    _integrations: &[Value],
    _services: Option<&Discovery>,
) -> Result<Vec<Value>, Error> {
    #[cfg(feature = "servicediscovery")]
    {
        let requests = {
            let db = _store.lock()?;
            let mut requests = vec![];
            for integration in _integrations {
                if let Some(request) = vpc_links::discovery::zone_request(&db, _ctx, integration)? {
                    if !requests.contains(&request) {
                        requests.push(request);
                    }
                }
            }
            requests
        };
        let mut checked = vec![];
        for request in requests {
            let services = _services.ok_or_else(|| {
                Error::unsupported("Private namespace requires discovered Route 53")
            })?;
            let value = services
                .json(
                    _ctx,
                    "route53",
                    "AwsEmulatedRoute53.GetCloudMapZone",
                    &request,
                )
                .await?;
            if value["NamespaceArn"] != request["NamespaceArn"]
                || value["HostedZoneId"] != request["HostedZoneId"]
                || !value["VPCs"].is_array()
            {
                return Err(Error::internal(
                    "Invalid discovered Cloud Map zone response",
                ));
            }
            checked.push(value);
        }
        Ok(checked)
    }
    #[cfg(not(feature = "servicediscovery"))]
    {
        Ok(vec![])
    }
}

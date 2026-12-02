//! Certificate ownership stays with ACM; private keys are fetched only in memory.
use super::*;

pub(super) async fn prepare(
    app: &Arc<App>,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if !matches!(
        action,
        "CreateListener"
            | "ModifyListener"
            | "AddListenerCertificates"
            | "RemoveListenerCertificates"
    ) {
        return Ok(Value::Null);
    }
    let (listener, private) = {
        let db = app.store.lock()?;
        let (mut listener, private) = if action == "CreateListener" {
            let lb = required(input, "LoadBalancerArn")?;
            load(&db, ctx, "loadbalancer", lb)?;
            let port = integer(input, "Port", 0, 1, 65535)?;
            let existing = resources(&db, ctx, "listener")?
                .into_iter()
                .find(|(listener, _)| {
                    listener["LoadBalancerArn"] == lb && listener["Port"] == port
                });
            let private = existing.map(|(_, private)| private).unwrap_or(Value::Null);
            let suffix = lb
                .split_once(":loadbalancer/")
                .ok_or_else(|| invalid("Invalid load balancer ARN"))?
                .1;
            (
                json!({"LoadBalancerArn":lb,"ListenerArn":arn(ctx,&format!("listener/{suffix}/{}",&uuid::Uuid::new_v4().simple().to_string()[..16]))}),
                private,
            )
        } else {
            load(&db, ctx, "listener", required(input, "ListenerArn")?)?
        };
        let local: bool=db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='acm_certificates')",[],|r|r.get(0))?;
        if private["certificateOwner"] != "remote" && local {
            return Ok(Value::Null);
        }
        if let Some(protocol) = input.get("Protocol") {
            listener["Protocol"] = protocol.clone();
        }
        (listener, private)
    };
    let mut certs = list(&listener, "Certificates");
    match action {
        "CreateListener" | "ModifyListener" => {
            if let Some(selected) = input.get("Certificates") {
                let selected = selected
                    .as_array()
                    .filter(|c| c.len() == 1)
                    .ok_or_else(|| invalid("Exactly one default certificate is required"))?;
                certs = selected
                    .iter()
                    .cloned()
                    .chain(certs.into_iter().skip(1))
                    .collect();
            }
        }
        "AddListenerCertificates" => certs.extend(list(input, "Certificates")),
        "RemoveListenerCertificates" => {
            let selected = list(input, "Certificates");
            certs = certs
                .into_iter()
                .enumerate()
                .filter_map(|(i, c)| {
                    (i == 0
                        || !selected
                            .iter()
                            .any(|s| s["CertificateArn"] == c["CertificateArn"]))
                    .then_some(c)
                })
                .collect();
        }
        _ => unreachable!(),
    }
    if matches!(listener["Protocol"].as_str(), Some("HTTP" | "TCP")) {
        certs.clear();
    }
    let prefix = format!(
        "arn:{}:iam::{}:server-certificate/",
        ctx.partition(),
        ctx.account
    );
    let certs = certs
        .iter()
        .map(|v| required(v, "CertificateArn").map(str::to_owned))
        .collect::<Result<BTreeSet<_>, _>>()?
        .into_iter()
        .filter(|v| !v.starts_with(&prefix))
        .collect::<Vec<_>>();
    let owner = required(&listener, "ListenerArn")?;
    if certs.is_empty() {
        return Ok(
            json!({"owner":owner,"token":null,"materials":{},"authority":private["certificateAuthority"]}),
        );
    }
    let services = app
        .services
        .as_ref()
        .ok_or_else(|| Error::unsupported("Listener certificates require discovered ACM"))?;
    let token = uuid::Uuid::new_v4().simple().to_string();
    app.store.lock()?.execute(
        "INSERT INTO elbv2_certificates(token,account,region,owner) VALUES(?1,?2,?3,?4)",
        params![token, ctx.account, ctx.region, owner],
    )?;
    let response=services.json(ctx,"acm","AwsEmulatedAcm.AcquireListenerCertificates",&json!({"owner":owner,"token":token,"loadBalancerArn":listener["LoadBalancerArn"],"certificates":certs})).await.map_err(super::tls::certificate_error)?;
    check(&response, owner, &token)?;
    Ok(response)
}
fn check(response: &Value, owner: &str, token: &str) -> Result<(), Error> {
    if response["owner"] != owner
        || response["token"] != token
        || !response["materials"].is_object()
    {
        return Err(Error::internal("Invalid discovered certificate ownership"));
    }
    Ok(())
}
pub(super) fn save(private: &mut Value, checked: &Value) {
    if checked.is_object() {
        private["certificateOwner"] = json!("remote");
        private["certificates"] = checked["token"].clone();
        private["certificateAuthority"] = checked["authority"].clone();
    }
}
pub(super) async fn configuration(
    app: &Arc<App>,
    ctx: &Context,
    listener: &Value,
    private: &Value,
    http2: bool,
) -> Result<Arc<tokio_rustls::rustls::ServerConfig>, Error> {
    let checked = if let Some(token) = private["certificates"].as_str() {
        let owner = required(listener, "ListenerArn")?;
        let services = app
            .services
            .as_ref()
            .ok_or_else(|| Error::unsupported("Listener certificates require discovered ACM"))?;
        let response = services
            .json(
                ctx,
                "acm",
                "AwsEmulatedAcm.GetListenerCertificates",
                &json!({"owner":owner,"token":token}),
            )
            .await
            .map_err(super::tls::certificate_error)?;
        check(&response, owner, token)?;
        response
    } else if private["certificateOwner"] == "remote" {
        json!({"materials":{}})
    } else {
        Value::Null
    };
    let db = app.store.lock()?;
    let current = load(&db, ctx, "listener", required(listener, "ListenerArn")?)?;
    if current.0 != *listener || current.1 != *private {
        return Err(invalid("Listener changed during certificate lookup"));
    }
    super::tls::configuration(&db, ctx, listener, http2, &checked)
}
pub(super) async fn cleanup(app: &Arc<App>) -> Result<(), Error> {
    let Some(services) = app.services.as_ref() else {
        return Ok(());
    };
    let jobs = {
        let db = app.store.lock()?;
        let mut stmt=db.prepare("SELECT token,account,region,owner FROM elbv2_certificates n WHERE NOT EXISTS(SELECT 1 FROM elbv2_resources r WHERE r.account=n.account AND r.region=n.region AND r.arn=n.owner AND json_extract(r.internal,'$.certificates')=n.token)")?;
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
    for (token, account, region, owner) in jobs {
        let ctx = Context {
            account,
            region,
            endpoint: app.endpoint.clone(),
            access_key: String::new(),
            identity: None,
        };
        let result = async {
            services
                .json(
                    &ctx,
                    "acm",
                    "AwsEmulatedAcm.ReleaseListenerCertificates",
                    &json!({"owner":owner,"token":token}),
                )
                .await?;
            app.store
                .lock()?
                .execute("DELETE FROM elbv2_certificates WHERE token=?1", [&token])?;
            Ok::<_, Error>(())
        }
        .await;
        if let Err(error) = result {
            tracing::warn!(%owner,%error,"Listener certificate cleanup will retry");
        }
    }
    Ok(())
}

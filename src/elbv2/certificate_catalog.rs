//! Certificate owners retain keys; ELB persists only scoped references and public names.
use super::*;
use std::collections::BTreeMap;

fn check(response: &Value, owner: &str, token: &str) -> Result<(), Error> {
    if response["owner"] != owner
        || response["token"] != token
        || !response["materials"].is_object()
    {
        return Err(Error::internal("Invalid discovered certificate ownership"));
    }
    Ok(())
}

async fn iam_lookup(
    app: &Arc<App>,
    ctx: &Context,
    listener: &Value,
    private: &Value,
    action: &str,
) -> Result<(Value, Value, Value), Error> {
    let token = required(private, "iamCertificates")?;
    let owner = required(listener, "ListenerArn")?;
    let services = app
        .services
        .as_ref()
        .ok_or_else(|| Error::unsupported("Listener certificates require discovered IAM"))?;
    let response = services
        .json(
            ctx,
            "iam",
            &format!("AwsEmulatedIam.{action}"),
            &json!({"owner":owner,"token":token}),
        )
        .await
        .map_err(super::tls::certificate_error)?;
    check(&response, owner, token)?;
    let names = response["names"]
        .as_object()
        .ok_or_else(|| Error::internal("Missing IAM certificate names"))?;
    let renames: BTreeMap<_, _> = names
        .iter()
        .map(|(original, current)| {
            (
                private["iamCertificateNames"]
                    .get(original)
                    .and_then(Value::as_str)
                    .unwrap_or(original),
                current.clone(),
            )
        })
        .collect();
    let mut renamed = listener.clone();
    if let Some(certs) = renamed["Certificates"].as_array_mut() {
        for cert in certs {
            if let Some(name) = cert["CertificateArn"]
                .as_str()
                .and_then(|arn| renames.get(arn))
            {
                cert["CertificateArn"] = name.clone();
            }
        }
    }
    let mut updated = private.clone();
    updated["iamCertificateNames"] = response["names"].clone();
    let db = app.store.lock()?;
    let current = load(&db, ctx, "listener", owner)?;
    // Apply all renames against one snapshot; overlapping old/new names must not
    // replace another certificate's identity or overwrite a concurrent API update.
    if current.0 != *listener || current.1 != *private {
        return Err(invalid("Listener changed during IAM certificate lookup"));
    }
    if current.0 != renamed || current.1 != updated {
        super::save(&db, ctx, "listener", &renamed, &updated)?;
    }
    Ok((response, renamed, updated))
}

fn selected_certificates(
    listener: &Value,
    action: &str,
    input: &Value,
) -> Result<Vec<Value>, Error> {
    let mut certs = list(listener, "Certificates");
    match action {
        "CreateListener" | "ModifyListener" => {
            if let Some(selected) = input.get("Certificates") {
                let selected = selected
                    .as_array()
                    .filter(|v| v.len() == 1)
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
    let protocol = input.get("Protocol").unwrap_or(&listener["Protocol"]);
    if matches!(protocol.as_str(), Some("HTTP" | "TCP")) {
        certs.clear();
    }
    Ok(certs)
}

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
    let (mut listener, mut private, acm_local, iam_local) = {
        let db = app.store.lock()?;
        let pair = if action == "CreateListener" {
            let lb = required(input, "LoadBalancerArn")?;
            load(&db, ctx, "loadbalancer", lb)?;
            let port = integer(input, "Port", 0, 1, 65535)?;
            resources(&db, ctx, "listener")?
                .into_iter()
                .find(|(l, _)| l["LoadBalancerArn"] == lb && l["Port"] == port)
                .unwrap_or_else(|| (json!({"LoadBalancerArn":lb}), Value::Null))
        } else {
            load(&db, ctx, "listener", required(input, "ListenerArn")?)?
        };
        let acm_local=db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='acm_certificates')",[],|r|r.get::<_,bool>(0))?;
        let iam_local=db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='iam_resources')",[],|r|r.get::<_,bool>(0))?;
        (pair.0, pair.1, acm_local, iam_local)
    };
    if private["iamCertificates"].is_string()
        && selected_certificates(&listener, action, input)?
            .iter()
            .any(|cert| {
                cert["CertificateArn"]
                    .as_str()
                    .is_some_and(|arn| arn.split(':').nth(2) == Some("iam"))
            })
    {
        (_, listener, private) =
            iam_lookup(app, ctx, &listener, &private, "GetListenerCertificateNames").await?;
    }
    let acm_remote = private["certificateOwner"] == "remote" || !acm_local;
    let iam_remote = private["iamCertificateOwner"] == "remote" || !iam_local;
    if !acm_remote && !iam_remote {
        return Ok(Value::Null);
    }
    if action == "CreateListener" {
        let lb = required(input, "LoadBalancerArn")?;
        let suffix = lb
            .split_once(":loadbalancer/")
            .ok_or_else(|| invalid("Invalid load balancer ARN"))?
            .1;
        listener = json!({"LoadBalancerArn":lb,"ListenerArn":arn(ctx,&format!("listener/{suffix}/{}",&uuid::Uuid::new_v4().simple().to_string()[..16]))});
    }
    if let Some(protocol) = input.get("Protocol") {
        listener["Protocol"] = protocol.clone();
    }
    let certs = selected_certificates(&listener, action, input)?;
    let certs = certs
        .iter()
        .map(|v| required(v, "CertificateArn").map(str::to_owned))
        .collect::<Result<BTreeSet<_>, _>>()?;
    let owner = required(&listener, "ListenerArn")?;
    let mut checked = json!({"owner":owner,"acmRemote":acm_remote,"iamRemote":iam_remote,"token":null,"iamToken":null,"iamNames":{},"materials":{},"authority":private["certificateAuthority"]});
    for (service, remote, token_field) in [
        ("acm", acm_remote, "token"),
        ("iam", iam_remote, "iamToken"),
    ] {
        if !remote {
            continue;
        }
        let selected: Vec<_> = certs
            .iter()
            .filter(|arn| (arn.split(':').nth(2) == Some("iam")) == (service == "iam"))
            .collect();
        if selected.is_empty() {
            continue;
        }
        let services = app.services.as_ref().ok_or_else(|| {
            Error::unsupported(&format!(
                "Listener certificates require discovered {service}"
            ))
        })?;
        let token = uuid::Uuid::new_v4().simple().to_string();
        app.store.lock()?.execute("INSERT INTO elbv2_certificates(token,account,region,owner,service) VALUES(?1,?2,?3,?4,?5)",params![token,ctx.account,ctx.region,owner,service])?;
        let target = if service == "acm" {
            "AwsEmulatedAcm.AcquireListenerCertificates"
        } else {
            "AwsEmulatedIam.AcquireListenerCertificates"
        };
        let response=services.json(ctx,service,target,&json!({"owner":owner,"token":token,"loadBalancerArn":listener["LoadBalancerArn"],"certificates":selected})).await.map_err(super::tls::certificate_error)?;
        check(&response, owner, &token)?;
        checked[token_field] = json!(token);
        checked["materials"]
            .as_object_mut()
            .expect("materials")
            .extend(
                response["materials"]
                    .as_object()
                    .expect("checked materials")
                    .clone(),
            );
        if service == "acm" {
            checked["authority"] = response["authority"].clone();
        } else {
            checked["iamNames"] = response["names"].clone();
        }
    }
    Ok(checked)
}

pub(super) fn save(private: &mut Value, checked: &Value) {
    if checked.is_object() {
        if checked["acmRemote"] == true {
            private["certificateOwner"] = json!("remote");
            private["certificates"] = checked["token"].clone();
            private["certificateAuthority"] = checked["authority"].clone();
        }
        if checked["iamRemote"] == true {
            private["iamCertificateOwner"] = json!("remote");
            private["iamCertificates"] = checked["iamToken"].clone();
            private["iamCertificateNames"] = checked["iamNames"].clone();
        }
    }
}

pub(super) async fn configuration(
    app: &Arc<App>,
    ctx: &Context,
    listener: &Value,
    private: &Value,
    http2: bool,
) -> Result<Arc<tokio_rustls::rustls::ServerConfig>, Error> {
    let mut listener = listener.clone();
    let mut private = private.clone();
    let mut checked = json!({"materials":{},"acmRemote":private["certificateOwner"]=="remote","iamRemote":private["iamCertificateOwner"]=="remote"});
    if private["iamCertificates"].is_string() {
        let response;
        (response, listener, private) =
            iam_lookup(app, ctx, &listener, &private, "GetListenerCertificates").await?;
        checked["materials"] = response["materials"].clone();
    }
    if let Some(token) = private["certificates"].as_str() {
        let owner = required(&listener, "ListenerArn")?;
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
        checked["materials"]
            .as_object_mut()
            .expect("materials")
            .extend(
                response["materials"]
                    .as_object()
                    .expect("checked materials")
                    .clone(),
            );
    }
    let db = app.store.lock()?;
    let current = load(&db, ctx, "listener", required(&listener, "ListenerArn")?)?;
    if current.0 != listener || current.1 != private {
        return Err(invalid("Listener changed during certificate lookup"));
    }
    super::tls::configuration(&db, ctx, &listener, http2, &checked)
}

pub(super) async fn release(app: &Arc<App>, scope: Option<&str>) -> Result<(), Error> {
    let Some(services) = app.services.as_ref() else {
        return Ok(());
    };
    let jobs = {
        let db = app.store.lock()?;
        let mut stmt=db.prepare("SELECT token,account,region,owner,service FROM elbv2_certificates n WHERE NOT EXISTS(SELECT 1 FROM elbv2_resources r WHERE r.account=n.account AND r.region=n.region AND r.arn=n.owner AND CASE n.service WHEN 'iam' THEN json_extract(r.internal,'$.iamCertificates') ELSE json_extract(r.internal,'$.certificates') END=n.token)")?;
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
    let prefix = scope
        .filter(|arn| arn.contains(":loadbalancer/"))
        .map(|arn| format!("{}/", arn.replace(":loadbalancer/", ":listener/")));
    for (token, account, region, owner, service) in jobs {
        if scope.is_some_and(|arn| arn != owner)
            && !prefix
                .as_ref()
                .is_some_and(|prefix| owner.starts_with(prefix))
        {
            continue;
        }
        let ctx = Context {
            account,
            region,
            endpoint: app.endpoint.clone(),
            access_key: String::new(),
            identity: None,
        };
        let result = async {
            let target = match service.as_str() {
                "iam" => "AwsEmulatedIam.ReleaseListenerCertificates",
                "acm" => "AwsEmulatedAcm.ReleaseListenerCertificates",
                _ => return Err(Error::internal("Invalid certificate authority binding")),
            };
            services
                .json(
                    &ctx,
                    &service,
                    target,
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

pub(super) async fn cleanup(app: &Arc<App>) -> Result<(), Error> {
    if app.services.is_none() {
        return Ok(());
    }
    release(app, None).await?;
    let listeners = {
        let db = app.store.lock()?;
        let mut stmt=db.prepare("SELECT account,region,document,internal FROM elbv2_resources WHERE kind='listener' AND json_type(internal,'$.iamCertificates')='text'")?;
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
    for (account, region, listener, private) in listeners {
        let ctx = Context {
            account,
            region,
            endpoint: app.endpoint.clone(),
            access_key: String::new(),
            identity: None,
        };
        if let Err(error) = iam_lookup(
            app,
            &ctx,
            &serde_json::from_str(&listener)?,
            &serde_json::from_str(&private)?,
            "GetListenerCertificateNames",
        )
        .await
        {
            tracing::warn!(%error,"IAM listener certificate names will retry");
        }
    }
    Ok(())
}

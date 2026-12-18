use super::*;
use axum::http::{HeaderMap, Method, Uri};
use base64::Engine;

mod discovered;
pub(super) use discovered::{cleanup, control as control_discovered, prepare, retire};

const ASSOCIATION: &str = "iam-instance-profile-association";
fn profile(
    db: &Connection,
    ctx: &Context,
    name: Option<&str>,
    arn: Option<&str>,
) -> Result<Value, Error> {
    if name.is_none() && arn.is_none() {
        return Err(invalid("An instance profile name or ARN is required"));
    }
    let exists: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='iam_resources' AND type='table')",
        [],
        |r| r.get(0),
    )?;
    if !exists {
        return Err(invalid("The IAM instance profile does not exist locally"));
    }
    let key = name
        .or_else(|| arn.and_then(|a| a.rsplit('/').next()))
        .expect("profile reference");
    let raw:Option<String>=db.query_row("SELECT document FROM iam_resources WHERE account=?1 AND partition=?2 AND kind='InstanceProfile' AND name=?3 COLLATE NOCASE",params![ctx.account,ctx.partition(),key],|r|r.get(0)).optional()?;
    let document: Value = serde_json::from_str(
        &raw.ok_or_else(|| invalid("The IAM instance profile does not exist locally"))?,
    )?;
    if arn.is_some_and(|a| document["Arn"] != a) {
        return Err(invalid("Instance profile ARN does not match"));
    }
    Ok(document)
}
pub(super) fn attach(
    db: &Connection,
    ctx: &Context,
    instance: &mut Value,
    input: &Value,
    prepared: Option<&Value>,
) -> Result<(), Error> {
    let name = input["IamInstanceProfile.Name"].as_str();
    let arn = input["IamInstanceProfile.Arn"].as_str();
    if name.is_none() && arn.is_none() {
        return Ok(());
    }
    let profile = selected_profile(db, ctx, name, arn, prepared)?;
    association(db, ctx, instance, &profile, None, prepared)?;
    Ok(())
}
fn selected_profile(
    db: &Connection,
    ctx: &Context,
    name: Option<&str>,
    arn: Option<&str>,
    prepared: Option<&Value>,
) -> Result<Value, Error> {
    if let Some(prepared) = prepared.filter(|v| v["iamSource"] == "iam") {
        return Ok(prepared["profile"].clone());
    }
    profile(db, ctx, name, arn)
}
fn association(
    db: &Connection,
    ctx: &Context,
    instance: &mut Value,
    profile: &Value,
    id: Option<&str>,
    prepared: Option<&Value>,
) -> Result<Value, Error> {
    let reference = json!({"arn":profile["Arn"],"id":profile["InstanceProfileId"]});
    instance["iamInstanceProfile"] = reference.clone();
    let id = id.map(str::to_owned).unwrap_or_else(|| new_id("iip-assoc"));
    let document = json!({"associationId":id,"instanceId":instance["instanceId"],"iamInstanceProfile":reference,"state":"associated","timestamp":chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis,true)});
    discovered::retire(db, ctx, required(instance, "instanceId")?)?;
    save(db, ctx, ASSOCIATION, &id, &document)?;
    discovered::save_binding(db, ctx, &id, prepared)?;
    Ok(document)
}
pub(super) fn clear(db: &Connection, ctx: &Context, instance: &str) -> Result<(), Error> {
    discovered::retire(db, ctx, instance)?;
    db.execute("DELETE FROM ec2_resources WHERE account=?1 AND region=?2 AND kind=?3 AND json_extract(document,'$.instanceId')=?4",params![ctx.account,ctx.region,ASSOCIATION,instance])?;
    Ok(())
}
pub(super) fn handles(action: &str) -> bool {
    matches!(
        action,
        "AssociateIamInstanceProfile"
            | "ReplaceIamInstanceProfileAssociation"
            | "DisassociateIamInstanceProfile"
            | "DescribeIamInstanceProfileAssociations"
            | "ModifyInstanceMetadataOptions"
    )
}
pub(super) fn control(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
    prepared: Option<&Value>,
) -> Result<Value, Error> {
    if action == "DescribeIamInstanceProfileAssociations" {
        let ids = values(input, "AssociationId");
        let mut rows = list(db, ctx, ASSOCIATION)?;
        if !ids.is_empty() {
            rows.retain(|v| ids.iter().any(|id| v["associationId"] == *id));
        }
        for filter in indexed(input, "Filter") {
            let key = match required(&filter, "Name")? {
                "instance-id" => "instanceId",
                "state" => "state",
                _ => return Err(Error::unsupported("Instance profile association filter")),
            };
            let expected = values(&filter, "Value");
            rows.retain(|v| expected.iter().any(|x| v[key] == *x));
        }
        let offset = input["NextToken"]
            .as_str()
            .map(|v| v.parse::<usize>().map_err(|_| invalid("Invalid NextToken")))
            .transpose()?
            .unwrap_or(0);
        let count = input["MaxResults"]
            .as_str()
            .map(|v| {
                v.parse::<usize>()
                    .map_err(|_| invalid("Invalid MaxResults"))
            })
            .transpose()?
            .unwrap_or(1000);
        if offset > rows.len() || !(5..=1000).contains(&count) {
            return Err(invalid("Invalid association pagination"));
        }
        let end = (offset + count).min(rows.len());
        let mut result = json!({"iamInstanceProfileAssociationSet":rows[offset..end]});
        if end < rows.len() {
            result["nextToken"] = json!(end.to_string());
        }
        return Ok(result);
    }
    let old = if matches!(
        action,
        "ReplaceIamInstanceProfileAssociation" | "DisassociateIamInstanceProfile"
    ) {
        Some(load(
            db,
            ctx,
            ASSOCIATION,
            required(input, "AssociationId")?,
        )?)
    } else {
        None
    };
    let id = old
        .as_ref()
        .map(|v| text(v, "instanceId"))
        .unwrap_or_else(|| text(input, "InstanceId"))
        .to_owned();
    let mut instance = load(db, ctx, "instance", &id)?;
    if !matches!(
        text(&instance["instanceState"], "name"),
        "running" | "pending" | "stopped"
    ) {
        return Err(Error::new(
            "IncorrectInstanceState",
            "Instance is not available",
        ));
    }
    if action == "ModifyInstanceMetadataOptions" {
        instance["metadataOptions"] = options(&instance["metadataOptions"], input, "")?;
        validate_tags(&instance)?;
        save(db, ctx, "instance", &id, &instance)?;
        return Ok(json!({"instanceId":id,"instanceMetadataOptions":instance["metadataOptions"]}));
    }
    let result = if action == "DisassociateIamInstanceProfile" {
        let mut value = old.expect("association");
        value["state"] = json!("disassociated");
        clear(db, ctx, &id)?;
        instance
            .as_object_mut()
            .expect("instance")
            .remove("iamInstanceProfile");
        value
    } else {
        if action == "AssociateIamInstanceProfile" && instance.get("iamInstanceProfile").is_some() {
            return Err(Error::new(
                "IncorrectState",
                "Instance already has an instance profile",
            ));
        }
        let profile = selected_profile(
            db,
            ctx,
            input["IamInstanceProfile.Name"].as_str(),
            input["IamInstanceProfile.Arn"].as_str(),
            prepared,
        )?;
        association(
            db,
            ctx,
            &mut instance,
            &profile,
            old.as_ref().map(|v| text(v, "associationId")),
            prepared,
        )?
    };
    save(db, ctx, "instance", &id, &instance)?;
    Ok(json!({"iamInstanceProfileAssociation":result}))
}
pub(super) fn options(previous: &Value, input: &Value, prefix: &str) -> Result<Value, Error> {
    let mut result = if previous.is_object() {
        previous.clone()
    } else {
        json!({"httpEndpoint":"enabled","httpTokens":"optional","httpPutResponseHopLimit":1,"httpProtocolIpv6":"disabled","instanceMetadataTags":"disabled"})
    };
    result["state"] = json!("applied");
    for (field, key, allowed) in [
        ("HttpEndpoint", "httpEndpoint", &["enabled", "disabled"][..]),
        ("HttpTokens", "httpTokens", &["optional", "required"][..]),
        (
            "InstanceMetadataTags",
            "instanceMetadataTags",
            &["enabled", "disabled"][..],
        ),
        ("HttpProtocolIpv6", "httpProtocolIpv6", &["disabled"][..]),
    ] {
        if let Some(value) = input.get(format!("{prefix}{field}")) {
            if value.as_str().is_none_or(|v| !allowed.contains(&v)) {
                return Err(invalid(&format!("Unsupported {field}")));
            }
            result[key] = value.clone();
        }
    }
    if let Some(value) = input.get(format!("{prefix}HttpPutResponseHopLimit")) {
        let hops = value
            .as_str()
            .and_then(|v| v.parse::<u64>().ok())
            .filter(|v| (1..=64).contains(v))
            .ok_or_else(|| invalid("Invalid metadata hop limit"))?;
        result["httpPutResponseHopLimit"] = json!(hops);
    }
    Ok(result)
}
pub(super) use aws_mock::ec2_catalog::validate_metadata_tags as validate_tags;

pub(super) fn resolver_addresses(attrs: &Value) -> Vec<&str> {
    let mut addresses = vec!["169.254.169.253", "fd00:ec2::253"];
    if let Some(address) = attrs["vpcDns"].as_str() {
        addresses.push(address);
    }
    addresses
}

pub(super) fn vendor(
    app: &App,
    db: &Connection,
    instance: &Value,
    attrs: &Value,
) -> Result<String, Error> {
    let host = if app.api_address.ip().is_loopback() || app.api_address.ip().is_unspecified() {
        text(attrs, "gateway")
            .parse()
            .map_err(|_| invalid("Invalid guest gateway"))?
    } else {
        app.api_address.ip()
    };
    let address = std::net::SocketAddr::new(host, app.api_address.port());
    let url = format!(
        "http://{address}/__aws_mock/ec2/{}/{}/imds",
        text(instance, "instanceId"),
        text(attrs, "seedToken")
    );
    let proxy = include_str!("imds_proxy.py").replace("__BACKEND__", &serde_json::to_string(&url)?);
    let owner = aws_mock::ec2_metrics::owner(db, attrs, app.services.is_some())?;
    let proxy = if aws_mock::ec2_metrics::enabled(owner) {
        proxy.replace("# __METRICS__", include_str!("metrics_guest.py"))
    } else {
        proxy
    };
    let encoded = base64::engine::general_purpose::STANDARD.encode(proxy);
    let ready_url = serde_json::to_string(&url.replace("/imds", "/boot-ready"))?;
    let dns = include_str!("dns_guest.py").replace(
        "__NETWORK_CONFIG__",
        &serde_json::to_string(&url.replace("/imds", "/network-config"))?,
    );
    let dns = base64::engine::general_purpose::STANDARD.encode(dns);
    let resolver_install = if attrs["dnsResolver"] == true {
        let addresses = resolver_addresses(attrs);
        let source = include_str!("resolver_guest.py")
            .replace(
                "__BACKEND__",
                &serde_json::to_string(&url.replace("/imds", "/dns"))?,
            )
            .replace("__ADDRESSES__", &serde_json::to_string(&addresses)?);
        let unit = serde_json::to_string(
            "[Unit]\nDescription=Local VPC DNS transport\nDefaultDependencies=no\nAfter=local-fs.target\n[Service]\nExecStart=/usr/bin/python3 /var/lib/aws-emulated/resolver.py\nRestart=always\n[Install]\nWantedBy=multi-user.target\n",
        )?;
        let source = base64::engine::general_purpose::STANDARD.encode(source);
        format!(
            r#"
resolver=root/'resolver.py'
resolver.write_bytes(base64.b64decode('{source}'))
resolver.chmod(0o600)
pathlib.Path('/etc/systemd/system/aws-emulated-resolver.service').write_text({unit})
subprocess.run(['systemctl','daemon-reload'],check=True)
# The DNS bootstrap starts this only after installing its local addresses.
subprocess.run(['systemctl','disable','aws-emulated-resolver.service'],check=True)
"#
        )
    } else {
        String::new()
    };
    let install = format!(
        r#"import base64, pathlib, subprocess
root=pathlib.Path('/var/lib/aws-emulated')
root.mkdir(mode=0o700,exist_ok=True)
proxy=base64.b64decode('{encoded}')
changed=not (root/'imds.py').exists() or (root/'imds.py').read_bytes()!=proxy
(root/'imds.py').write_bytes(proxy)
(root/'imds.py').chmod(0o600)
pathlib.Path('/etc/systemd/system/aws-emulated-imds.service').write_text('[Unit]\nDescription=Local EC2 metadata transport\nDefaultDependencies=no\nAfter=local-fs.target\n[Service]\nExecStartPre=/usr/bin/env ip address replace 169.254.169.254/32 dev lo\nExecStart=/usr/bin/python3 /var/lib/aws-emulated/imds.py\nRestart=always\n[Install]\nWantedBy=multi-user.target\n')
dns=root/'dns.py'
staged=dns.with_suffix('.new')
staged.write_bytes(base64.b64decode('{dns}'))
staged.chmod(0o600)
staged.replace(dns)
pathlib.Path('/etc/systemd/system/aws-emulated-dns.service').write_text('[Unit]\nDescription=Local VPC DNS settings\nWants=network-online.target\nAfter=network-online.target\n[Service]\nType=oneshot\nExecStart=/usr/bin/python3 /var/lib/aws-emulated/dns.py\nTimeoutStartSec=30\n')
pathlib.Path('/etc/systemd/system/aws-emulated-dns.timer').write_text('[Unit]\nDescription=Refresh local VPC DNS settings\n[Timer]\nOnBootSec=30s\nOnUnitActiveSec=30s\nAccuracySec=1s\n[Install]\nWantedBy=timers.target\n')
subprocess.run(['ip','route','replace','blackhole','169.254.169.254/32'],check=True)
subprocess.run(['ip','-6','route','replace','blackhole','fd00:ec2::254/128'],check=True)
subprocess.run(['ip','address','replace','169.254.169.254/32','dev','lo'],check=True)
subprocess.run(['systemctl','daemon-reload'],check=True)
subprocess.run(['systemctl','enable','aws-emulated-imds.service'],check=True)
subprocess.run(['systemctl','restart' if changed else 'start','aws-emulated-imds.service'],check=True)
{resolver_install}
subprocess.run(['systemctl','enable','aws-emulated-dns.timer'],check=True)
subprocess.run(['systemctl','start','--no-block','aws-emulated-dns.timer'],check=True)
subprocess.run(['python3',str(dns),'--boot'],check=True)
# Cloned cloud images share partition IDs. Pin GRUB and fstab to the
# primary virtio disk before allowing another retained root as a data disk.
import re, urllib.request
source=subprocess.check_output(['findmnt','-n','-o','SOURCE','/'],text=True).strip()
if re.fullmatch(r'/dev/vda[0-9]*',source) and pathlib.Path('/usr/sbin/update-grub').is_file():
 grub=pathlib.Path('/etc/default/grub.d/99-aws-emulated-root.cfg')
 desired='GRUB_DISABLE_LINUX_UUID=true\nGRUB_DISABLE_LINUX_PARTUUID=true\n'
 marker=root/'root-device-pinned'
 changed=not marker.exists() or marker.read_text()!=source or not grub.exists() or grub.read_text()!=desired
 grub.parent.mkdir(parents=True,exist_ok=True)
 if changed:grub.write_text(desired)
 fstab=pathlib.Path('/etc/fstab')
 lines=[]
 for line in fstab.read_text().splitlines():
  fields=line.split()
  if fields and not fields[0].startswith('#') and len(fields)>=2 and fields[1] in ['/', '/boot', '/boot/efi']:
   found=subprocess.run(['findmnt','-n','-o','SOURCE','--mountpoint',fields[1]],text=True,capture_output=True)
   device=found.stdout.strip()
   if found.returncode==0 and re.fullmatch(r'/dev/vda[0-9]*',device) and fields[0]!=device:
    fields[0]=device;line=' '.join(fields);changed=True
  lines.append(line)
 if changed:
  staged=fstab.with_name('fstab.aws-emulated')
  staged.write_text('\n'.join(lines)+'\n')
  staged.replace(fstab)
  subprocess.run(['/usr/sbin/update-grub'],check=True,timeout=60)
  marker.write_text(source)
  subprocess.run(['sync'],check=True)
 urllib.request.build_opener(urllib.request.ProxyHandler({{}})).open({ready_url},timeout=5).close()
"#
    );
    Ok(format!(
        "#cloud-config\n{}\n",
        json!({"bootcmd":[["python3","-c",install]]})
    ))
}
fn fail(status: StatusCode, message: &str) -> Error {
    let mut e = Error::new("MetadataError", message);
    e.status = status;
    e
}
fn missing() -> Error {
    fail(StatusCode::NOT_FOUND, "Not found")
}
fn unauthorized() -> Error {
    fail(StatusCode::UNAUTHORIZED, "Unauthorized")
}
fn plain(value: impl Into<String>) -> Response {
    ([("content-type", "text/plain")], value.into()).into_response()
}

pub(crate) async fn request(
    app: &App,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
) -> Option<Response> {
    if let Some(response) = discovered::request(app, method, uri, headers).await {
        return Some(response);
    }
    let path = uri.path().strip_prefix("/__aws_mock/ec2/")?;
    let parts = path.splitn(4, '/').collect::<Vec<_>>();
    if parts.len() != 4 || parts[2] != "imds" {
        return None;
    }
    let result = (|| -> Result<Response, Error> {
        let mut db = app.store.lock()?;
        let tx = db.transaction()?;
        let row:(String,String,String,String)=tx.query_row("SELECT account,region,document,attributes FROM ec2_resources WHERE kind='instance' AND id=?1",[parts[0]],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).optional()?.ok_or_else(missing)?;
        let ctx = Context {
            account: row.0,
            region: row.1,
            endpoint: app.endpoint.clone(),
            access_key: String::new(),
            identity: None,
        };
        let mut instance: Value = serde_json::from_str(&row.2)?;
        aws_mock::ec2_catalog::refresh_dns(&tx, &ctx, "instance", &mut instance)?;
        let mut attrs: Value = serde_json::from_str(&row.3)?;
        let now = chrono::Utc::now().timestamp();
        let decoded = percent_encoding::percent_decode_str(parts[3])
            .decode_utf8()
            .map_err(|_| missing())?;
        let path = decoded.strip_prefix("latest/").ok_or_else(missing)?;
        authorize(&instance, &attrs, parts[1], method, headers, path)?;
        let response = if path == "api/token" && *method == Method::PUT {
            if headers.contains_key("x-forwarded-for") {
                return Err(fail(
                    StatusCode::FORBIDDEN,
                    "Forwarded token requests are not allowed",
                ));
            }
            let ttl = headers
                .get("x-aws-ec2-metadata-token-ttl-seconds")
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.parse::<i64>().ok())
                .filter(|v| (1..=21600).contains(v))
                .ok_or_else(|| fail(StatusCode::BAD_REQUEST, "Invalid token TTL"))?;
            if !attrs["metadataTokens"].is_object() {
                attrs["metadataTokens"] = json!({});
            }
            attrs["metadataTokens"]
                .as_object_mut()
                .expect("tokens")
                .retain(|_, v| v.as_i64().is_some_and(|v| v > now));
            let token = uuid::Uuid::new_v4().simple().to_string();
            attrs["metadataTokens"][&token] = json!(now + ttl);
            let mut response = plain(token);
            response.headers_mut().insert(
                "x-aws-ec2-metadata-token-ttl-seconds",
                ttl.to_string().parse().expect("TTL"),
            );
            response.headers_mut().insert(
                "x-aws-emulated-imds-hop-limit",
                instance["metadataOptions"]["httpPutResponseHopLimit"]
                    .to_string()
                    .parse()
                    .expect("hop limit"),
            );
            response
        } else {
            content(&tx, &ctx, &instance, &mut attrs, path)?
        };
        tx.execute("UPDATE ec2_resources SET attributes=?4 WHERE account=?1 AND region=?2 AND kind='instance' AND id=?3",params![ctx.account,ctx.region,parts[0],attrs.to_string()])?;
        tx.commit()?;
        Ok(response)
    })();
    Some(response(result, method))
}
fn response(result: Result<Response, Error>, method: &Method) -> Response {
    let mut response = result.unwrap_or_else(|e| {
        (e.status, [("content-type", "text/plain")], e.message).into_response()
    });
    response
        .headers_mut()
        .insert("cache-control", "no-store".parse().expect("header"));
    if *method == Method::HEAD {
        *response.body_mut() = axum::body::Body::empty();
    }
    response
}
fn authorize(
    instance: &Value,
    attrs: &Value,
    seed: &str,
    method: &Method,
    headers: &HeaderMap,
    path: &str,
) -> Result<(), Error> {
    if attrs["seedToken"] != seed {
        return Err(missing());
    }
    if !matches!(
        text(&instance["instanceState"], "name"),
        "running" | "pending"
    ) || instance["metadataOptions"]["httpEndpoint"] != "enabled"
    {
        return Err(fail(StatusCode::FORBIDDEN, "Metadata endpoint is disabled"));
    }
    if path == "api/token" && *method == Method::PUT {
        return Ok(());
    }
    if *method != Method::GET && *method != Method::HEAD {
        return Err(fail(StatusCode::METHOD_NOT_ALLOWED, "Method not allowed"));
    }
    if let Some(token) = headers.get("x-aws-ec2-metadata-token") {
        let token = token.to_str().map_err(|_| unauthorized())?;
        if attrs["metadataTokens"][token]
            .as_i64()
            .is_none_or(|v| v <= chrono::Utc::now().timestamp())
        {
            return Err(unauthorized());
        }
    } else if instance["metadataOptions"]["httpTokens"] == "required" {
        return Err(unauthorized());
    }
    Ok(())
}

// EBS devices attached after boot appear in metadata on the next start.
pub(super) fn boot_devices(instance: &Value) -> Value {
    json!(
        instance["blockDeviceMapping"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|mapping| mapping["ebs"].is_object()
                && mapping["deviceName"] != instance["rootDeviceName"])
            .filter_map(|mapping| mapping["deviceName"].as_str())
            .collect::<Vec<_>>()
    )
}

fn content(
    db: &Connection,
    ctx: &Context,
    instance: &Value,
    attrs: &mut Value,
    path: &str,
) -> Result<Response, Error> {
    let path = path.trim_end_matches('/');
    let mut entries = BTreeMap::<String, String>::new();
    for (path, value) in [
        ("instance-id", &instance["instanceId"]),
        ("ami-id", &instance["imageId"]),
        ("reservation-id", &instance["reservationId"]),
        ("instance-type", &instance["instanceType"]),
        ("local-ipv4", &instance["privateIpAddress"]),
        ("local-hostname", &instance["privateDnsName"]),
        ("hostname", &instance["privateDnsName"]),
        ("public-ipv4", &instance["ipAddress"]),
        ("public-hostname", &instance["dnsName"]),
        (
            "placement/availability-zone",
            &instance["placement"]["availabilityZone"],
        ),
    ] {
        if let Some(value) = value.as_str().filter(|v| !v.is_empty()) {
            entries.insert(path.into(), value.into());
        }
    }
    entries.insert(
        "ami-launch-index".into(),
        instance["amiLaunchIndex"].as_u64().unwrap_or(0).to_string(),
    );
    let mut security_groups = std::collections::BTreeSet::new();
    for interface in instance["networkInterfaceSet"]
        .as_array()
        .into_iter()
        .flatten()
    {
        let interface = load(
            db,
            ctx,
            "network-interface",
            required(interface, "networkInterfaceId")?,
        )?;
        let primary = interface["attachment"]["deviceIndex"] == 0
            && interface["attachment"]["networkCardIndex"]
                .as_u64()
                .unwrap_or(0)
                == 0;
        if primary {
            entries.insert("mac".into(), required(&interface, "macAddress")?.into());
        }
        let prefix = format!(
            "network/interfaces/macs/{}/",
            required(&interface, "macAddress")?
        );
        for (key, value) in [
            ("mac", &interface["macAddress"]),
            ("owner-id", &interface["ownerId"]),
            ("subnet-id", &interface["subnetId"]),
            ("vpc-id", &interface["vpcId"]),
            ("local-hostname", &interface["privateDnsName"]),
            (
                "public-hostname",
                &interface["association"]["publicDnsName"],
            ),
        ] {
            if let Some(value) = value.as_str().filter(|value| !value.is_empty()) {
                entries.insert(format!("{prefix}{key}"), value.into());
            }
        }
        for (key, field) in [
            ("device-number", "deviceIndex"),
            ("network-card", "networkCardIndex"),
        ] {
            if let Some(value) = interface["attachment"][field].as_u64() {
                entries.insert(format!("{prefix}{key}"), value.to_string());
            }
        }
        for (key, set, field) in [
            ("security-groups", "groupSet", "groupName"),
            ("security-group-ids", "groupSet", "groupId"),
            ("ipv6-prefix", "ipv6PrefixSet", "ipv6Prefix"),
            ("local-ipv4s", "privateIpAddressesSet", "privateIpAddress"),
            ("ipv6s", "ipv6AddressesSet", "ipv6Address"),
        ] {
            let values = interface[set]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|row| row[field].as_str())
                .collect::<Vec<_>>();
            if let Some(first) = values.first() {
                if key == "security-groups" {
                    security_groups.extend(values.iter().map(|name| (*name).to_owned()));
                }
                if primary && key == "ipv6s" {
                    entries.insert("ipv6".into(), (*first).into());
                }
                entries.insert(format!("{prefix}{key}"), values.join("\n"));
            }
        }
        for (kind, key, field) in [
            ("vpc", "vpcId", "vpc-ipv6-cidr-blocks"),
            ("subnet", "subnetId", "subnet-ipv6-cidr-blocks"),
        ] {
            let resource = load(db, ctx, kind, required(&interface, key)?)?;
            if let Some(cidr) = resource["cidrBlock"]
                .as_str()
                .filter(|cidr| !cidr.is_empty())
            {
                entries.insert(format!("{prefix}{kind}-ipv4-cidr-block"), cidr.into());
            }
            if kind == "vpc" {
                let cidrs = resource["cidrBlockAssociationSet"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|association| association["cidrBlock"].as_str())
                    .collect::<Vec<_>>();
                if !cidrs.is_empty() {
                    entries.insert(format!("{prefix}vpc-ipv4-cidr-blocks"), cidrs.join("\n"));
                }
            }
            let cidrs = resource["ipv6CidrBlockAssociationSet"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|a| a["ipv6CidrBlock"].as_str())
                .collect::<Vec<_>>();
            if !cidrs.is_empty() {
                entries.insert(format!("{prefix}{field}"), cidrs.join("\n"));
            }
        }
        let mut public = BTreeMap::new();
        if let Some(address) = interface["association"]["publicIp"].as_str() {
            public.insert(address, text(&interface, "privateIpAddress"));
        }
        for ip in interface["privateIpAddressesSet"]
            .as_array()
            .into_iter()
            .flatten()
        {
            if let Some(address) = ip["association"]["publicIp"].as_str() {
                public.insert(address, text(ip, "privateIpAddress"));
            }
        }
        if !public.is_empty() {
            entries.insert(
                format!("{prefix}public-ipv4s"),
                public.keys().copied().collect::<Vec<_>>().join("\n"),
            );
            for (address, private) in public {
                entries.insert(
                    format!("{prefix}ipv4-associations/{address}"),
                    private.to_owned(),
                );
            }
        }
        entries.insert(
            format!("{prefix}interface-id"),
            required(&interface, "networkInterfaceId")?.to_owned(),
        );
    }
    if !security_groups.is_empty() {
        entries.insert(
            "security-groups".into(),
            security_groups.into_iter().collect::<Vec<_>>().join("\n"),
        );
    }
    entries.insert("placement/region".into(), ctx.region.clone());
    if let Some(zone) = instance["placement"]["availabilityZone"].as_str() {
        entries.insert("placement/availability-zone-id".into(), zone_id(zone));
    }
    for (field, key) in [("groupName", "group-name"), ("hostId", "host-id")] {
        if let Some(value) = instance["placement"][field]
            .as_str()
            .filter(|v| !v.is_empty())
        {
            entries.insert(format!("placement/{key}"), value.into());
        }
    }
    if let Some(partition) = instance["placement"]["partitionNumber"].as_u64() {
        entries.insert("placement/partition-number".into(), partition.to_string());
    }
    entries.insert(
        "instance-life-cycle".into(),
        instance["instanceLifecycle"]
            .as_str()
            .unwrap_or("on-demand")
            .into(),
    );
    if let Some(root) = instance["rootDeviceName"].as_str() {
        entries.insert("block-device-mapping/root".into(), root.into());
        entries.insert("block-device-mapping/ami".into(), root.into());
    }
    for (index, device) in attrs["bootDevices"]
        .as_array()
        .into_iter()
        .flatten()
        .enumerate()
    {
        if let Some(name) = device.as_str() {
            entries.insert(
                format!("block-device-mapping/ebs{}", index + 1),
                name.into(),
            );
        }
    }
    entries.insert("profile".into(), "default-hvm".into());
    if path == "user-data" {
        let data = text(attrs, "userData");
        return if data.is_empty() {
            Err(missing())
        } else {
            Ok(plain(data))
        };
    }
    if path == "dynamic/instance-identity/document" {
        return Ok(axum::Json(json!({"accountId":ctx.account,"architecture":instance["architecture"],"availabilityZone":instance["placement"]["availabilityZone"],"imageId":instance["imageId"],"instanceId":instance["instanceId"],"instanceType":instance["instanceType"],"pendingTime":instance["launchTime"],"privateIp":instance["privateIpAddress"],"region":ctx.region,"version":"2017-09-30"})).into_response());
    }
    let path = path
        .strip_prefix("meta-data")
        .filter(|v| v.is_empty() || v.starts_with('/'))
        .ok_or_else(missing)?
        .trim_start_matches('/');
    if let Some(key) = attrs["sshPublicKey"].as_str() {
        if path == "public-keys" {
            return Ok(plain(format!("0={}", text(instance, "keyName"))));
        }
        entries.insert("public-keys/0/openssh-key".into(), key.into());
    }
    if instance["metadataOptions"]["instanceMetadataTags"] == "enabled" {
        for tag in instance["tagSet"].as_array().into_iter().flatten() {
            entries.insert(
                format!("tags/instance/{}", text(tag, "key")),
                text(tag, "value").into(),
            );
        }
    }
    if instance.get("iamInstanceProfile").is_some() {
        if path.is_empty() {
            entries.insert("iam/info".into(), String::new());
        } else if path == "iam" || path.starts_with("iam/") {
            let profile = profile(
                db,
                ctx,
                None,
                instance["iamInstanceProfile"]["arn"].as_str(),
            )
            .map_err(|_| missing())?;
            if path == "iam/info" {
                return Ok(axum::Json(json!({"Code":"Success","LastUpdated":instance["launchTime"],"InstanceProfileArn":profile["Arn"],"InstanceProfileId":profile["InstanceProfileId"]})).into_response());
            }
            if let Some(role) = profile["ProfileRole"].as_str() {
                if path == format!("iam/security-credentials/{role}") {
                    return credentials(db, ctx, instance, attrs, role);
                }
                entries.insert(format!("iam/security-credentials/{role}"), String::new());
            }
            entries.insert("iam/info".into(), String::new());
        }
    }
    if let Some(value) = entries.get(path) {
        return Ok(plain(value));
    }
    let prefix = if path.is_empty() {
        String::new()
    } else {
        format!("{path}/")
    };
    let children = entries
        .keys()
        .filter_map(|key| key.strip_prefix(&prefix))
        .map(|v| {
            v.split_once('/')
                .map(|(p, _)| format!("{p}/"))
                .unwrap_or_else(|| v.to_owned())
        })
        .collect::<std::collections::BTreeSet<_>>();
    if children.is_empty() {
        return Err(missing());
    }
    Ok(plain(children.into_iter().collect::<Vec<_>>().join("\n")))
}
fn credentials(
    db: &Connection,
    ctx: &Context,
    instance: &Value,
    attrs: &mut Value,
    role_name: &str,
) -> Result<Response, Error> {
    let raw:Option<String>=db.query_row("SELECT document FROM iam_resources WHERE account=?1 AND partition=?2 AND kind='Role' AND name=?3 COLLATE NOCASE",params![ctx.account,ctx.partition(),role_name],|r|r.get(0)).optional()?;
    let role: Value = serde_json::from_str(&raw.ok_or_else(missing)?)?;
    let cached = &attrs["metadataCredentials"];
    let credentials: Option<String> = if cached["role"] == role["Arn"] {
        db.query_row(
            "SELECT document FROM local_credentials WHERE id=?1",
            [text(cached, "key")],
            |r| r.get(0),
        )
        .optional()?
    } else {
        None
    };
    let cached = credentials
        .map(|s| serde_json::from_str::<Value>(&s))
        .transpose()?;
    let credentials = if let Some(cached) = cached.filter(|v| {
        v["Expiration"]
            .as_i64()
            .is_some_and(|v| v > chrono::Utc::now().timestamp() + 300)
            && v["Status"] == "Active"
    }) {
        json!({"AccessKeyId":cached["AccessKeyId"],"SecretAccessKey":cached["SecretAccessKey"],"SessionToken":cached["SessionToken"],"Expiration":chrono::DateTime::from_timestamp(cached["Expiration"].as_i64().expect("expiry"),0).expect("timestamp").to_rfc3339_opts(chrono::SecondsFormat::Secs,true)})
    } else {
        let result = aws_mock::sts::instance_credentials(
            db,
            ctx,
            text(&role, "Arn"),
            text(instance, "instanceId"),
        );
        let value=match result {Ok(v)=>v,Err(error)=>return Ok(axum::Json(json!({"Code":"AssumeRoleUnauthorizedAccess","Message":error.message,"LastUpdated":chrono::Utc::now().to_rfc3339()})).into_response())};
        attrs["metadataCredentials"] = json!({"role":role["Arn"],"key":value["AccessKeyId"],"updated":chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs,true)});
        value
    };
    Ok(axum::Json(json!({"Code":"Success","LastUpdated":attrs["metadataCredentials"]["updated"],"Type":"AWS-HMAC","AccessKeyId":credentials["AccessKeyId"],"SecretAccessKey":credentials["SecretAccessKey"],"Token":credentials["SessionToken"],"Expiration":credentials["Expiration"]})).into_response())
}

#[cfg(test)]
mod tests;

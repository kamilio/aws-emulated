use super::*;
use x509_parser::prelude::*;

const KIND: &str = "ServerCertificate";

fn material(input: &Value) -> Result<(Value, i64), Error> {
    let mut material = json!({});
    for (field, target, maximum) in [
        ("CertificateBody", "Certificate", 16384),
        ("PrivateKey", "PrivateKey", 16384),
        ("CertificateChain", "CertificateChain", 2097152),
    ] {
        if field == "CertificateChain" && input.get(field).is_none() {
            continue;
        }
        let value = required(input, field)?;
        if value.len() > maximum {
            return Err(invalid(format!("{field} exceeds {maximum} bytes")));
        }
        material[target] = json!(value);
    }
    let malformed = |message| iam_error("MalformedCertificate", message, StatusCode::BAD_REQUEST);
    let leaf = crate::certificates::certificates(required(&material, "Certificate")?)
        .map_err(|e| malformed(e.message))?;
    if leaf.len() != 1 {
        return Err(malformed(
            "CertificateBody must contain exactly one certificate".into(),
        ));
    }
    let key = crate::certificates::certified_key(&material).map_err(|e| {
        if e.message.contains("mismatch") || e.message.contains("do not match") {
            iam_error(
                "KeyPairMismatch",
                "The public key certificate and the private key do not match.",
                StatusCode::BAD_REQUEST,
            )
        } else {
            malformed(e.message)
        }
    })?;
    let parsed = key
        .cert
        .iter()
        .map(|der| {
            let (rest, cert) = X509Certificate::from_der(der)
                .map_err(|_| malformed("Invalid X.509 certificate".into()))?;
            if !rest.is_empty() {
                return Err(malformed("Trailing certificate data".into()));
            }
            Ok(cert)
        })
        .collect::<Result<Vec<_>, Error>>()?;
    Ok((material, parsed[0].validity().not_after.timestamp()))
}

fn listeners(db: &Connection, ctx: &Context, arn: &str) -> Result<Vec<(String, Value)>, Error> {
    let exists: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='elbv2_resources')",
        [],
        |row| row.get(0),
    )?;
    if !exists {
        return Ok(Vec::new());
    }
    let mut statement = db.prepare("SELECT arn,document FROM elbv2_resources WHERE account=?1 AND kind='listener' AND COALESCE(json_extract(internal,'$.iamCertificateOwner'),'local')!='remote' AND EXISTS(SELECT 1 FROM json_each(document,'$.Certificates') WHERE json_extract(value,'$.CertificateArn')=?2)")?;
    statement
        .query_map(params![ctx.account, arn], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?
        .map(|row| {
            let (arn, document) = row?;
            Ok((arn, serde_json::from_str(&document)?))
        })
        .collect()
}

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if action == "ListServerCertificates" {
        let prefix = string(input, "PathPrefix").unwrap_or("/");
        if !prefix.starts_with('/')
            || prefix.len() > 512
            || !prefix.bytes().all(|byte| (0x21..=0x7f).contains(&byte))
        {
            return Err(invalid("Invalid PathPrefix"));
        }
        let mut statement = db.prepare("SELECT json_extract(document,'$.ServerCertificateMetadata') FROM iam_resources WHERE account=?1 AND partition=?2 AND kind=?3 ORDER BY name")?;
        let values = statement
            .query_map(params![ctx.account, ctx.partition(), KIND], |row| {
                row.get::<_, String>(0)
            })?
            .map(|row| Ok(serde_json::from_str::<Value>(&row?)?))
            .collect::<Result<Vec<_>, Error>>()?
            .into_iter()
            .filter(|value| {
                value["Path"]
                    .as_str()
                    .is_some_and(|path| path.starts_with(prefix))
            })
            .collect();
        return page("ServerCertificateMetadataList", values, input);
    }
    let name = required(input, "ServerCertificateName")?;
    valid_name(name, 128)?;
    if matches!(action, "UploadServerCertificate" | "TagServerCertificate")
        && members(input, "Tags.member.")?.len() > 50
    {
        return Err(iam_error(
            "LimitExceeded",
            "At most 50 tags are allowed",
            StatusCode::CONFLICT,
        ));
    }

    if action == "UploadServerCertificate" {
        let path = string(input, "Path").unwrap_or("/");
        valid_path(path)?;
        let tags = tags(input)?;
        let (material, expiration) = material(input)?;
        if find(db, ctx, KIND, name)?.is_some() {
            return Err(iam_error(
                "EntityAlreadyExists",
                "The server certificate already exists",
                StatusCode::CONFLICT,
            ));
        }
        let count: i64 = db.query_row(
            "SELECT count(*) FROM iam_resources WHERE account=?1 AND partition=?2 AND kind=?3",
            params![ctx.account, ctx.partition(), KIND],
            |row| row.get(0),
        )?;
        if count >= 20 {
            return Err(iam_error(
                "LimitExceeded",
                "At most 20 server certificates are allowed",
                StatusCode::CONFLICT,
            ));
        }
        let expiration = chrono::DateTime::from_timestamp(expiration, 0)
            .ok_or_else(|| invalid("Invalid certificate expiration"))?
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let metadata = json!({"ServerCertificateName":name,"ServerCertificateId":identifier("ASCA"),"Arn":format!("arn:{}:iam::{}:server-certificate{path}{name}",ctx.partition(),ctx.account),"Path":path,"UploadDate":now(),"Expiration":expiration});
        save(
            db,
            ctx,
            KIND,
            name,
            &json!({"ServerCertificateMetadata":metadata,"Material":material,"Tags":tags}),
        )?;
        return Ok(json!({"ServerCertificateMetadata":metadata,"Tags":tags}));
    }
    let mut document = load(db, ctx, KIND, name)?;
    match action {
        "GetServerCertificate" => {
            let mut result = json!({"ServerCertificateMetadata":document["ServerCertificateMetadata"],"CertificateBody":required(&document["Material"], "Certificate")?.trim(),"Tags":document["Tags"]});
            if let Some(chain) = document["Material"].get("CertificateChain") {
                result["CertificateChain"] = json!(
                    chain
                        .as_str()
                        .ok_or_else(|| Error::internal("Invalid stored certificate chain"))?
                        .trim()
                );
            }
            Ok(json!({"ServerCertificate":result}))
        }
        "UpdateServerCertificate" => {
            let old_arn = required(&document["ServerCertificateMetadata"], "Arn")?.to_owned();
            let target = string(input, "NewServerCertificateName")
                .unwrap_or(required(
                    &document["ServerCertificateMetadata"],
                    "ServerCertificateName",
                )?)
                .to_owned();
            valid_name(&target, 128)?;
            let path = string(input, "NewPath")
                .unwrap_or(required(&document["ServerCertificateMetadata"], "Path")?)
                .to_owned();
            valid_path(&path)?;
            if let Some(other) = find(db, ctx, KIND, &target)?
                && other["ServerCertificateMetadata"]["ServerCertificateId"]
                    != document["ServerCertificateMetadata"]["ServerCertificateId"]
            {
                return Err(iam_error(
                    "EntityAlreadyExists",
                    "The server certificate already exists",
                    StatusCode::CONFLICT,
                ));
            }
            let arn = format!(
                "arn:{}:iam::{}:server-certificate{path}{target}",
                ctx.partition(),
                ctx.account
            );
            document["ServerCertificateMetadata"]["ServerCertificateName"] = json!(target);
            document["ServerCertificateMetadata"]["Path"] = json!(path);
            document["ServerCertificateMetadata"]["Arn"] = json!(arn);
            // Keep attached TLS identities valid when their name/path changes, even if the
            // load-balancer API is not compiled into the process performing this update.
            for (listener_arn, mut listener) in listeners(db, ctx, &old_arn)? {
                for cert in listener["Certificates"]
                    .as_array_mut()
                    .expect("listener certificates")
                {
                    if cert["CertificateArn"] == old_arn {
                        cert["CertificateArn"] = json!(arn);
                    }
                }
                db.execute(
                    "UPDATE elbv2_resources SET document=?1 WHERE arn=?2",
                    params![listener.to_string(), listener_arn],
                )?;
            }
            remove(db, ctx, KIND, name)?;
            save(db, ctx, KIND, &target, &document)?;
            Ok(json!({}))
        }
        "DeleteServerCertificate" => {
            let referenced: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM iam_listener_certificates r,json_each(r.identities) i WHERE r.partition=?1 AND r.account=?2 AND r.released=0 AND i.value=?3)",params![ctx.partition(),ctx.account,document["ServerCertificateMetadata"]["ServerCertificateId"].as_str()],|r|r.get(0))?;
            if referenced { return Err(conflict("The server certificate is attached to a load balancer listener")); }
            if !listeners(
                db,
                ctx,
                required(&document["ServerCertificateMetadata"], "Arn")?,
            )?
            .is_empty()
            {
                return Err(conflict(
                    "The server certificate is attached to a load balancer listener",
                ));
            }
            remove(db, ctx, KIND, name)?;
            Ok(json!({}))
        }
        "ListServerCertificateTags" => page(
            "Tags",
            document["Tags"].as_array().cloned().unwrap_or_default(),
            input,
        ),
        "TagServerCertificate" | "UntagServerCertificate" => {
            let mut values = document["Tags"].as_array().cloned().unwrap_or_default();
            if action == "TagServerCertificate" {
                for tag in tags(input)?.as_array().expect("tags") {
                    values.retain(|old| old["Key"] != tag["Key"]);
                    values.push(tag.clone());
                }
                if values.len() > 50 {
                    return Err(iam_error(
                        "LimitExceeded",
                        "At most 50 tags are allowed",
                        StatusCode::CONFLICT,
                    ));
                }
            } else {
                let keys = members(input, "TagKeys.member.")?;
                values.retain(|tag| !keys.contains(&tag["Key"]));
            }
            values.sort_by(|a, b| a["Key"].as_str().cmp(&b["Key"].as_str()));
            document["Tags"] = json!(values);
            save(db, ctx, KIND, name, &document)?;
            Ok(json!({}))
        }
        _ => Err(Error::unsupported(action)),
    }
}

use super::*;
use std::collections::{BTreeMap, BTreeSet};

fn arn(ctx: &Context, account: &str, name: &str) -> String {
    format!(
        "arn:{}:lambda:{}:{account}:layer:{name}",
        ctx.partition(),
        ctx.region
    )
}
fn name<'a>(ctx: &Context, raw: &'a str) -> Result<(&'a str, String), Error> {
    let (account, name) = if raw.starts_with("arn:") {
        let p = raw.split(':').collect::<Vec<_>>();
        if p.len() != 7
            || p[0] != "arn"
            || p[1] != ctx.partition()
            || p[2] != "lambda"
            || p[3] != ctx.region
            || p[4].len() != 12
            || !p[4].bytes().all(|v| v.is_ascii_digit())
            || p[5] != "layer"
        {
            return Err(invalid("Invalid layer ARN or region"));
        }
        (p[4].to_owned(), p[6])
    } else {
        (ctx.account.clone(), raw)
    };
    if name.is_empty()
        || name.len() > 140
        || !name
            .bytes()
            .all(|v| v.is_ascii_alphanumeric() || b"_-".contains(&v))
    {
        return Err(invalid("Invalid layer name"));
    }
    Ok((name, account))
}
pub(super) fn s3_owner(db: &Connection, ctx: &Context, raw: &str) -> Result<String, Error> {
    let (name, account) = name(ctx, raw)?;
    if account != ctx.account {
        return Err(invalid("Layer changes require the owning account"));
    }
    db.query_row("SELECT s3_source FROM lambda_layers WHERE account=?1 AND region=?2 AND name=?3 ORDER BY version DESC LIMIT 1", params![account,ctx.region,name], |r|r.get(0))
        .optional()?.map(Ok).unwrap_or_else(||code::s3_owner(db).map(str::to_owned))
}

fn version(raw: &str) -> Result<i64, Error> {
    raw.parse::<i64>()
        .ok()
        .filter(|v| *v > 0)
        .ok_or_else(|| invalid("Invalid layer version"))
}
fn reference<'a>(ctx: &Context, raw: &'a str) -> Result<(&'a str, String, i64), Error> {
    let (layer, number) = raw
        .rsplit_once(':')
        .ok_or_else(|| invalid("Expected a layer version ARN"))?;
    if !layer.starts_with("arn:") {
        return Err(invalid("Expected a layer version ARN"));
    }
    let (name, account) = name(ctx, layer)?;
    Ok((name, account, version(number)?))
}
fn metadata(
    db: &Connection,
    ctx: &Context,
    account: &str,
    name: &str,
    version: i64,
) -> Result<Value, Error> {
    let raw: String = db.query_row("SELECT document FROM lambda_layers WHERE account=?1 AND region=?2 AND name=?3 AND version=?4 AND deleted=0",params![account,ctx.region,name,version],|r|r.get(0)).optional()?.ok_or_else(||not_found("Layer version not found"))?;
    Ok(serde_json::from_str(&raw)?)
}
fn readable(
    db: &Connection,
    ctx: &Context,
    account: &str,
    name: &str,
    version: i64,
) -> Result<(), Error> {
    if account == ctx.account {
        return Ok(());
    }
    let policy: Option<String> = db.query_row("SELECT policy FROM lambda_layers WHERE account=?1 AND region=?2 AND name=?3 AND version=?4 AND deleted=0",params![account,ctx.region,name,version],|r|r.get(0)).optional()?.flatten();
    let doc: Value = policy
        .map(|v| serde_json::from_str(&v))
        .transpose()?
        .unwrap_or(Value::Null);
    let root = format!("arn:{}:iam::{}:root", ctx.partition(), ctx.account);
    if doc["Statement"].as_array().is_some_and(|v| {
        v.iter().any(|s| {
            s.get("Condition").is_none() && (s["Principal"] == "*" || s["Principal"]["AWS"] == root)
        })
    }) {
        return Ok(());
    }
    let mut error = Error::new(
        "AccessDeniedException",
        "Layer version is not shared with this account",
    );
    error.status = StatusCode::FORBIDDEN;
    Err(error)
}
fn response(ctx: &Context, mut document: Value) -> Value {
    let credential = format!("{}/local/{}/lambda/aws4_request", ctx.account, ctx.region);
    let query = url::form_urlencoded::Serializer::new(String::new())
        .append_pair("X-Amz-Credential", &credential)
        .finish();
    let layer = percent_encoding::utf8_percent_encode(
        document["LayerArn"].as_str().expect("ARN"),
        percent_encoding::NON_ALPHANUMERIC,
    );
    document["Content"]["Location"] = json!(format!(
        "{}/2018-10-31/layers/{layer}/versions/{}/code?{query}",
        ctx.endpoint, document["Version"]
    ));
    document
}

pub(super) fn handle(
    db: &mut Connection,
    ctx: &Context,
    method: &Method,
    parts: &[String],
    query: &BTreeMap<String, String>,
    input: &Value,
    prepared: Option<Vec<u8>>,
) -> Result<Response, Error> {
    if parts.len() == 2 && *method == Method::GET {
        if query.get("find").is_some_and(|v| v == "LayerVersion") {
            let (name, account, version) = reference(
                ctx,
                query.get("Arn").ok_or_else(|| invalid("Arn is required"))?,
            )?;
            let doc = metadata(db, ctx, &account, name, version)?;
            readable(db, ctx, &account, name, version)?;
            return Ok(axum::Json(response(ctx, doc)).into_response());
        }
        let values = list(db, ctx, None, query)?;
        return Ok(axum::Json(page(values, "Layers", query)?).into_response());
    }
    if parts.len() < 4 || parts[3] != "versions" || parts.len() > 7 {
        return Err(Error::unsupported("Lambda layer path"));
    }
    let (name, account) = name(ctx, &parts[2])?;
    if *method != Method::GET && account != ctx.account {
        return Err(invalid("Layer changes require the owning account"));
    }
    if parts.len() == 4 {
        return match *method {
            Method::POST => {
                let tx = db.transaction()?;
                let document = publish(&tx, ctx, name, input, prepared)?;
                tx.commit()?;
                Ok((StatusCode::CREATED, axum::Json(response(ctx, document))).into_response())
            }
            Method::GET => {
                if account != ctx.account {
                    return Err(invalid("ListLayerVersions requires the owning account"));
                }
                Ok(axum::Json(page(
                    list(db, ctx, Some(name), query)?,
                    "LayerVersions",
                    query,
                )?)
                .into_response())
            }
            _ => Err(Error::unsupported("Lambda layer versions method")),
        };
    }
    let number = version(&parts[4])?;
    if parts.len() == 5 && *method == Method::DELETE {
        // Keep immutable artifacts for functions that already attached them. Deleted
        // versions cannot be read or attached again, and version numbers never recycle.
        db.execute("UPDATE lambda_layers SET deleted=1,policy=NULL,revision=NULL WHERE account=?1 AND region=?2 AND name=?3 AND version=?4",params![account,ctx.region,name,number])?;
        return Ok(StatusCode::NO_CONTENT.into_response());
    }
    let document = metadata(db, ctx, &account, name, number)?;
    if parts.get(5).is_some_and(|p| p == "policy") {
        if account != ctx.account {
            return Err(invalid("Layer policy requires the owning account"));
        }
        return policy(
            db,
            ctx,
            name,
            number,
            method,
            parts.get(6).map(String::as_str),
            query,
            input,
        );
    }
    readable(db, ctx, &account, name, number)?;
    if *method == Method::GET && parts.len() == 5 {
        return Ok(axum::Json(response(ctx, document)).into_response());
    }
    if *method == Method::GET && parts.len() == 6 && parts[5] == "code" {
        let code:Vec<u8>=db.query_row("SELECT code FROM lambda_layers WHERE account=?1 AND region=?2 AND name=?3 AND version=?4",params![account,ctx.region,name,number],|r|r.get(0))?;
        return Ok(([("content-type", "application/zip")], code).into_response());
    }
    Err(Error::unsupported("Lambda layer operation"))
}
fn publish(
    db: &Connection,
    ctx: &Context,
    name: &str,
    input: &Value,
    prepared: Option<Vec<u8>>,
) -> Result<Value, Error> {
    let fields = input
        .as_object()
        .ok_or_else(|| invalid("Expected layer parameters"))?;
    if fields.keys().any(|k| {
        ![
            "Description",
            "Content",
            "CompatibleArchitectures",
            "CompatibleRuntimes",
            "LicenseInfo",
        ]
        .contains(&k.as_str())
    }) {
        return Err(invalid("Unknown layer parameter"));
    }
    for (field, max) in [("Description", 256), ("LicenseInfo", 512)] {
        if input
            .get(field)
            .is_some_and(|v| v.as_str().is_none_or(|v| v.len() > max))
        {
            return Err(invalid(&format!("Invalid {field}")));
        }
    }
    for (field, max) in [("CompatibleArchitectures", 2), ("CompatibleRuntimes", 15)] {
        if let Some(values) = input.get(field) {
            let values = values
                .as_array()
                .filter(|v| v.len() <= max)
                .ok_or_else(|| invalid(&format!("Invalid {field}")))?;
            let mut seen = BTreeSet::new();
            for value in values {
                let value = value
                    .as_str()
                    .filter(|v| {
                        !v.is_empty()
                            && v.len() <= 64
                            && v.bytes()
                                .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
                    })
                    .ok_or_else(|| invalid(&format!("Invalid {field}")))?;
                if !seen.insert(value)
                    || (field == "CompatibleArchitectures" && !["x86_64", "arm64"].contains(&value))
                    || (field == "CompatibleRuntimes"
                        && ![
                            "nodejs",
                            "nodejs4.3",
                            "nodejs6.10",
                            "nodejs8.10",
                            "nodejs10.x",
                            "nodejs12.x",
                            "nodejs14.x",
                            "nodejs16.x",
                            "nodejs18.x",
                            "nodejs20.x",
                            "nodejs22.x",
                            "nodejs24.x",
                            "java8",
                            "java8.al2",
                            "java11",
                            "java17",
                            "java21",
                            "java25",
                            "python2.7",
                            "python3.6",
                            "python3.7",
                            "python3.8",
                            "python3.9",
                            "python3.10",
                            "python3.11",
                            "python3.12",
                            "python3.13",
                            "python3.14",
                            "dotnetcore1.0",
                            "dotnetcore2.0",
                            "dotnetcore2.1",
                            "dotnetcore3.1",
                            "dotnet6",
                            "dotnet8",
                            "dotnet10",
                            "nodejs4.3-edge",
                            "go1.x",
                            "ruby2.5",
                            "ruby2.7",
                            "ruby3.2",
                            "ruby3.3",
                            "ruby3.4",
                            "ruby4.0",
                            "provided",
                            "provided.al2",
                            "provided.al2023",
                            "nodejs26.x",
                            "python3.15",
                            "java8.al2023",
                            "java11.al2023",
                            "java17.al2023",
                            "custom",
                        ]
                        .contains(&value))
                {
                    return Err(invalid(&format!("Invalid {field}")));
                }
            }
        }
    }
    if input["Content"].as_object().is_none_or(|v| {
        v.keys()
            .any(|k| !["ZipFile", "S3Bucket", "S3Key", "S3ObjectVersion"].contains(&k.as_str()))
    }) {
        return Err(invalid("Invalid layer content"));
    }
    let code = code::decode(db, ctx, &input["Content"], "Zip", prepared)?;
    let size = code::uncompressed_size(&code)?;
    let number:i64=db.query_row("SELECT COALESCE(MAX(version),0)+1 FROM lambda_layers WHERE account=?1 AND region=?2 AND name=?3",params![ctx.account,ctx.region,name],|r|r.get(0))?;
    let arn = arn(ctx, &ctx.account, name);
    let mut doc = json!({"LayerArn":arn,"LayerVersionArn":format!("{arn}:{number}"),"Version":number,"CreatedDate":chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis,true),"Description":"","Content":{"CodeSize":code.len(),"CodeSha256":base64::engine::general_purpose::STANDARD.encode(Sha256::digest(&code))}});
    for field in [
        "Description",
        "LicenseInfo",
        "CompatibleRuntimes",
        "CompatibleArchitectures",
    ] {
        if let Some(v) = input.get(field) {
            doc[field] = v.clone();
        }
    }
    db.execute("INSERT INTO lambda_layers(account,region,name,version,document,code,uncompressed,s3_source) VALUES(?1,?2,?3,?4,?5,?6,?7,?8)",params![ctx.account,ctx.region,name,number,doc.to_string(),code,size,s3_owner(db,ctx,name)?])?;
    code::check_storage(db, ctx)?;
    Ok(doc)
}
fn list(
    db: &Connection,
    ctx: &Context,
    name: Option<&str>,
    query: &BTreeMap<String, String>,
) -> Result<Vec<Value>, Error> {
    let mut statement=db.prepare("SELECT name,document FROM lambda_layers WHERE account=?1 AND region=?2 AND deleted=0 AND (?3 IS NULL OR name=?3) ORDER BY name,version DESC")?;
    let rows = statement.query_map(params![ctx.account, ctx.region, name], |r| {
        Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
    })?;
    let mut seen = BTreeSet::new();
    let mut values = Vec::new();
    for row in rows {
        let (layer, raw) = row?;
        let mut doc: Value = serde_json::from_str(&raw)?;
        if [
            ("CompatibleRuntime", "CompatibleRuntimes"),
            ("CompatibleArchitecture", "CompatibleArchitectures"),
        ]
        .iter()
        .any(|(q, k)| {
            query
                .get(*q)
                .is_some_and(|v| doc[*k].as_array().is_none_or(|a| !a.iter().any(|x| x == v)))
        }) {
            continue;
        }
        if name.is_none() && !seen.insert(layer.clone()) {
            continue;
        }
        let arn = doc["LayerArn"].clone();
        doc.as_object_mut().expect("doc").remove("Content");
        doc.as_object_mut().expect("doc").remove("LayerArn");
        values.push(if name.is_some() {
            doc
        } else {
            json!({"LayerName":layer,"LayerArn":arn,"LatestMatchingVersion":doc})
        });
    }
    Ok(values)
}

pub(super) fn configure(
    db: &Connection,
    ctx: &Context,
    input: &Value,
    config: &mut Value,
    code: &[u8],
) -> Result<(), Error> {
    if let Some(values) = input.get("Layers") {
        let values = values
            .as_array()
            .filter(|v| v.len() <= 5)
            .ok_or_else(|| invalid("A function supports up to five layers"))?;
        let mut layers = Vec::new();
        let mut seen = BTreeSet::new();
        for value in values {
            let raw = value
                .as_str()
                .ok_or_else(|| invalid("Expected a layer version ARN"))?;
            let (name, account, number) = reference(ctx, raw)?;
            if !seen.insert((account.clone(), name)) {
                return Err(invalid("Only one version of each layer can be attached"));
            }
            let document = metadata(db, ctx, &account, name, number)?;
            readable(db, ctx, &account, name, number)?;
            layers.push(json!({"Arn":document["LayerVersionArn"],"CodeSize":document["Content"]["CodeSize"]}));
        }
        config["Layers"] = json!(layers);
    }
    let mut size = code::uncompressed_size(code)?;
    for layer in config["Layers"].as_array().into_iter().flatten() {
        let (name, account, number) = reference(ctx, required(layer, "Arn")?)?;
        let layer_size:i64=db.query_row("SELECT uncompressed FROM lambda_layers WHERE account=?1 AND region=?2 AND name=?3 AND version=?4",params![account,ctx.region,name,number],|r|r.get(0)).optional()?.ok_or_else(||not_found("Attached layer artifact not found"))?;
        size += layer_size;
    }
    if size > 250 * 1024 * 1024 {
        return Err(invalid(
            "Uncompressed function code and layers exceed 250 MiB",
        ));
    }
    Ok(())
}
pub(super) fn archives(
    db: &Connection,
    ctx: &Context,
    config: &Value,
) -> Result<Vec<Vec<u8>>, Error> {
    let mut codes = Vec::new();
    for layer in config["Layers"].as_array().into_iter().flatten() {
        let (name, account, number) = reference(ctx, required(layer, "Arn")?)?;
        codes.push(db.query_row("SELECT code FROM lambda_layers WHERE account=?1 AND region=?2 AND name=?3 AND version=?4",params![account,ctx.region,name,number],|r|r.get(0)).optional()?.ok_or_else(||not_found("Attached layer artifact not found"))?);
    }
    Ok(codes)
}

#[allow(clippy::too_many_arguments)]
fn policy(
    db: &Connection,
    ctx: &Context,
    name: &str,
    number: i64,
    method: &Method,
    id: Option<&str>,
    query: &BTreeMap<String, String>,
    input: &Value,
) -> Result<Response, Error> {
    let (raw,revision):(Option<String>,Option<String>)=db.query_row("SELECT policy,revision FROM lambda_layers WHERE account=?1 AND region=?2 AND name=?3 AND version=?4",params![ctx.account,ctx.region,name,number],|r|Ok((r.get(0)?,r.get(1)?)))?;
    if *method == Method::GET && id.is_none() {
        return Ok(axum::Json(json!({"Policy":raw.ok_or_else(||not_found("Layer policy not found"))?,"RevisionId":revision})).into_response());
    }
    let expected = if *method == Method::POST {
        input.get("RevisionId").and_then(Value::as_str)
    } else {
        query.get("RevisionId").map(String::as_str)
    };
    if expected.is_some_and(|v| Some(v) != revision.as_deref()) {
        return Err(precondition("RevisionId does not match the layer policy"));
    }
    let mut doc: Value = raw
        .map(|v| serde_json::from_str(&v))
        .transpose()?
        .unwrap_or(json!({"Version":"2012-10-17","Id":"default","Statement":[]}));
    let statements = doc["Statement"].as_array_mut().expect("statements");
    let statement = match (method.as_str(), id) {
        ("POST", None) => {
            let id = required(input, "StatementId")?;
            if id.len() > 100
                || !id
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"_-".contains(&b))
            {
                return Err(invalid("Invalid statement ID"));
            }
            if statements.iter().any(|s| s["Sid"] == id) {
                return Err(conflict("Statement ID already exists"));
            }
            if input["Action"] != "lambda:GetLayerVersion" {
                return Err(invalid(
                    "Layer policy action must be lambda:GetLayerVersion",
                ));
            }
            let principal = required(input, "Principal")?;
            if principal != "*"
                && (principal.len() != 12 || !principal.bytes().all(|b| b.is_ascii_digit()))
            {
                return Err(invalid("Layer principal must be an account ID or *"));
            }
            let mut statement = json!({"Sid":id,"Effect":"Allow","Principal":if principal=="*" {json!("*")} else {json!({"AWS":format!("arn:{}:iam::{principal}:root",ctx.partition())})},"Action":"lambda:GetLayerVersion","Resource":format!("{}:{number}",arn(ctx,&ctx.account,name))});
            if let Some(org) = input.get("OrganizationId") {
                let org = org
                    .as_str()
                    .filter(|v| {
                        v.starts_with("o-")
                            && (12..=34).contains(&v.len())
                            && v[2..]
                                .bytes()
                                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
                    })
                    .ok_or_else(|| invalid("Invalid OrganizationId"))?;
                statement["Condition"] = json!({"StringEquals":{"aws:PrincipalOrgID":org}});
            }
            statements.push(statement.clone());
            Some(statement)
        }
        ("DELETE", Some(id)) => {
            let pos = statements
                .iter()
                .position(|s| s["Sid"] == id)
                .ok_or_else(|| not_found("Statement not found"))?;
            statements.remove(pos);
            None
        }
        _ => return Err(Error::unsupported("Layer policy operation")),
    };
    let revision = uuid::Uuid::new_v4().to_string();
    if doc.to_string().len() > 20 * 1024 {
        return Err(Error::new(
            "PolicyLengthExceededException",
            "Layer policy exceeds 20 KiB",
        ));
    }
    let empty = doc["Statement"].as_array().expect("statements").is_empty();
    db.execute("UPDATE lambda_layers SET policy=?5,revision=?6 WHERE account=?1 AND region=?2 AND name=?3 AND version=?4",params![ctx.account,ctx.region,name,number,if empty {None} else {Some(doc.to_string())},if empty {None} else {Some(&revision)}])?;
    Ok(if let Some(statement) = statement {
        (
            StatusCode::CREATED,
            axum::Json(json!({"Statement":statement.to_string(),"RevisionId":revision})),
        )
            .into_response()
    } else {
        StatusCode::NO_CONTENT.into_response()
    })
}

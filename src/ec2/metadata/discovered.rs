//! Profile catalogs and credential issuers retain their own state across EC2 processes.
use super::*;
use std::sync::Arc;

fn binding(db: &Connection, ctx: &Context, id: &str) -> Result<Option<(Value, Value)>, Error> {
    let row: Option<(String,String)> = db.query_row("SELECT document,attributes FROM ec2_resources WHERE account=?1 AND region=?2 AND kind=?3 AND json_extract(document,'$.instanceId')=?4", params![ctx.account,ctx.region,ASSOCIATION,id], |r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    row.map(|(a, b)| Ok((serde_json::from_str(&a)?, serde_json::from_str(&b)?)))
        .transpose()
}
fn local_profile(
    db: &Connection,
    ctx: &Context,
    name: Option<&str>,
    arn: Option<&str>,
) -> Result<Value, Error> {
    let mut value = super::profile(db, ctx, name, arn)?;
    value["Role"] = if let Some(name) = value["ProfileRole"].as_str() {
        let row: String = db.query_row("SELECT document FROM iam_resources WHERE account=?1 AND partition=?2 AND kind='Role' AND name=?3 COLLATE NOCASE",params![ctx.account,ctx.partition(),name],|r|r.get(0))?;
        serde_json::from_str(&row)?
    } else {
        Value::Null
    };
    Ok(value)
}
async fn remote_profile(
    app: &App,
    ctx: &Context,
    name: Option<&str>,
    arn: Option<&str>,
) -> Result<Value, Error> {
    let name = name
        .or_else(|| arn.and_then(|v| v.rsplit('/').next()))
        .ok_or_else(|| invalid("An instance profile name or ARN is required"))?;
    let services = app.services.as_ref().ok_or_else(|| {
        Error::new(
            "ServiceDisabled",
            "Instance profile requires IAM service discovery",
        )
    })?;
    let response = services
        .query(
            ctx,
            "iam",
            &[
                ("Action", "GetInstanceProfile"),
                ("Version", "2010-05-08"),
                ("InstanceProfileName", name),
            ],
        )
        .await?;
    let document = roxmltree::Document::parse(&response)
        .map_err(|_| Error::internal("Invalid IAM instance profile response"))?;
    let profile = document
        .descendants()
        .find(|n| n.has_tag_name("InstanceProfile"))
        .ok_or_else(|| Error::internal("Missing IAM instance profile"))?;
    let field = |node: roxmltree::Node<'_, '_>, key: &str| -> Result<String, Error> {
        node.children()
            .find(|n| n.has_tag_name(key))
            .and_then(|n| n.text())
            .map(str::to_owned)
            .ok_or_else(|| Error::internal(format!("Missing IAM profile {key}")))
    };
    let mut value = json!({"Arn":field(profile,"Arn")?,"InstanceProfileId":field(profile,"InstanceProfileId")?,"InstanceProfileName":field(profile,"InstanceProfileName")?,"Role":null});
    let prefix = format!(
        "arn:{}:iam::{}:instance-profile/",
        ctx.partition(),
        ctx.account
    );
    if !required(&value, "Arn")?.starts_with(&prefix)
        || arn.is_some_and(|arn| value["Arn"] != arn)
        || !required(&value, "InstanceProfileName")?.eq_ignore_ascii_case(name)
    {
        return Err(invalid("Instance profile ARN or name does not match"));
    }
    if let Some(role) = profile
        .children()
        .find(|n| n.has_tag_name("Roles"))
        .and_then(|n| n.children().find(|v| v.has_tag_name("member")))
    {
        value["Role"] = json!({"Arn":field(role,"Arn")?,"RoleId":field(role,"RoleId")?,"RoleName":field(role,"RoleName")?});
    }
    Ok(value)
}

pub(in crate::ec2) async fn prepare(
    app: &App,
    ctx: &Context,
    input: &Value,
    saved: Option<&Value>,
) -> Result<Option<Value>, Error> {
    let name = input["IamInstanceProfile.Name"].as_str();
    let arn = input["IamInstanceProfile.Arn"].as_str();
    if name.is_none() && arn.is_none() {
        return Ok(None);
    }
    let (iam, sts) = {
        let db = app.store.lock()?;
        let local_iam: bool = db.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='iam_resources')",
            [],
            |r| r.get(0),
        )?;
        let local_sts: bool = db.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='sts_remote_roles')",
            [],
            |r| r.get(0),
        )?;
        (
            saved
                .and_then(|v| v["iamSource"].as_str())
                .unwrap_or(if local_iam { "local" } else { "iam" })
                .to_owned(),
            saved
                .and_then(|v| v["stsSource"].as_str())
                .unwrap_or(if local_sts { "local" } else { "sts" })
                .to_owned(),
        )
    };
    if iam == "local" && sts == "local" {
        return Ok(None);
    }
    let profile = if iam == "iam" {
        remote_profile(app, ctx, name, arn).await.map_err(|e| {
            if e.code == "NoSuchEntity" {
                invalid("The IAM instance profile does not exist")
            } else {
                e
            }
        })?
    } else {
        local_profile(&*app.store.lock()?, ctx, name, arn)?
    };
    Ok(Some(
        json!({"profile":profile,"iamSource":iam,"stsSource":sts}),
    ))
}

pub(in crate::ec2) async fn control(
    app: &Arc<App>,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let _operation = app.store.ec2_operations.lock().await;
    let saved = {
        let db = app.store.lock()?;
        if action == "ReplaceIamInstanceProfileAssociation" {
            let previous = load(&db, ctx, ASSOCIATION, required(input, "AssociationId")?)?;
            binding(&db, ctx, required(&previous, "instanceId")?)?.map(|v| v.1)
        } else {
            None
        }
    };
    let prepared = prepare(app, ctx, input, saved.as_ref()).await?;
    let mut db = app.store.lock()?;
    let tx = db.transaction()?;
    let result = super::control(&tx, ctx, action, input, prepared.as_ref())?;
    tx.commit()?;
    Ok(result)
}

pub(super) fn save_binding(
    db: &Connection,
    ctx: &Context,
    id: &str,
    prepared: Option<&Value>,
) -> Result<(), Error> {
    let private = prepared
        .map(|v| json!({"iamSource":v["iamSource"],"stsSource":v["stsSource"]}))
        .unwrap_or_else(|| json!({}));
    db.execute("UPDATE ec2_resources SET attributes=?4 WHERE account=?1 AND region=?2 AND kind='iam-instance-profile-association' AND id=?3",params![ctx.account,ctx.region,id,private.to_string()])?;
    Ok(())
}

pub(in crate::ec2) fn retire(db: &Connection, ctx: &Context, id: &str) -> Result<(), Error> {
    db.execute("UPDATE ec2_resources SET attributes=json_remove(attributes,'$.credential') WHERE account=?1 AND region=?2 AND kind='iam-instance-profile-association' AND json_extract(document,'$.instanceId')=?3",params![ctx.account,ctx.region,id])?;
    let local: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='local_credentials')",
        [],
        |r| r.get(0),
    )?;
    if local {
        let arn = format!(
            "arn:{}:ec2:{}:{}:instance/{id}",
            ctx.partition(),
            ctx.region,
            ctx.account
        );
        db.execute("UPDATE local_credentials SET document=json_set(document,'$.Status','Inactive') WHERE json_extract(document,'$.SessionSourceArn')=?1",[arn])?;
    }
    Ok(())
}

async fn issuer(
    app: &App,
    ctx: &Context,
    source: &str,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if source == "local" {
        #[cfg(feature = "sts")]
        return aws_mock::sts::ec2_credentials(
            &app.store,
            ctx,
            action,
            input,
            app.services.as_ref(),
        )
        .await;
        #[cfg(not(feature = "sts"))]
        return Err(Error::new(
            "ServiceDisabled",
            "Restore the local STS module for instance credentials",
        ));
    }
    app.services
        .as_ref()
        .ok_or_else(|| {
            Error::new(
                "ServiceDisabled",
                "Instance credentials require STS service discovery",
            )
        })?
        .json(ctx, "sts", &format!("AwsEmulatedSts.{action}"), input)
        .await
}

fn snapshot(
    app: &App,
    id: &str,
    seed: &str,
    method: &Method,
    headers: &HeaderMap,
    path: &str,
) -> Result<(Context, Value, Value, Value), Error> {
    let db = app.store.lock()?;
    let row:Option<(String,String,String,String)>=db.query_row("SELECT account,region,document,attributes FROM ec2_resources WHERE kind='instance' AND id=?1",[id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).optional()?;
    let (account, region, instance, attrs) = row.ok_or_else(missing)?;
    let ctx = Context {
        account,
        region,
        endpoint: app.endpoint.clone(),
        identity: None,
        access_key: String::new(),
    };
    let instance: Value = serde_json::from_str(&instance)?;
    super::authorize(
        &instance,
        &serde_json::from_str(&attrs)?,
        seed,
        method,
        headers,
        path,
    )?;
    let (association, private) = binding(&db, &ctx, id)?.ok_or_else(missing)?;
    Ok((ctx, instance, association, private))
}

fn invalidate(app: &App, ctx: &Context, association: &Value, private: &Value) -> Result<(), Error> {
    let mut db = app.store.lock()?;
    let tx = db.transaction()?;
    if let Some((current, mut saved)) = binding(&tx, ctx, required(association, "instanceId")?)? {
        if current == *association && saved == *private {
            saved.as_object_mut().expect("binding").remove("credential");
            tx.execute("UPDATE ec2_resources SET attributes=?4 WHERE account=?1 AND region=?2 AND kind='iam-instance-profile-association' AND id=?3",params![ctx.account,ctx.region,required(association,"associationId")?,saved.to_string()])?;
        }
    }
    tx.commit()?;
    Ok(())
}

pub(super) async fn request(
    app: &App,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
) -> Option<Response> {
    let parts = uri
        .path()
        .strip_prefix("/__aws_mock/ec2/")?
        .splitn(4, '/')
        .collect::<Vec<_>>();
    if parts.len() != 4 || parts[2] != "imds" {
        return None;
    }
    let decoded = percent_encoding::percent_decode_str(parts[3])
        .decode_utf8()
        .ok()?;
    let path = decoded.strip_prefix("latest/")?.trim_end_matches('/');
    if path != "meta-data/iam" && !path.starts_with("meta-data/iam/") {
        return None;
    }
    let (ctx, instance, association, private) =
        match snapshot(app, parts[0], parts[1], method, headers, path) {
            Ok(value) => value,
            Err(error) => return Some(super::response(Err(error), method)),
        };
    if private["iamSource"] != "iam" && private["stsSource"] != "sts" {
        return None;
    }
    let result=async {
        let arn=required(&association["iamInstanceProfile"],"arn")?;
        let found=if private["iamSource"]=="iam" {remote_profile(app,&ctx,None,Some(arn)).await} else {local_profile(&*app.store.lock()?,&ctx,None,Some(arn))};
        let profile=match found {
            Ok(profile)=>profile,
            Err(error) if error.code=="NoSuchEntity"=>{invalidate(app,&ctx,&association,&private)?;return Err(missing());}
            Err(error)=>return Err(error),
        };
        if profile["InstanceProfileId"]!=association["iamInstanceProfile"]["id"] {invalidate(app,&ctx,&association,&private)?;return Err(missing());}
        let role=&profile["Role"];
        let requested=path.strip_prefix("meta-data/").expect("IAM path");
        let credential_path=role["RoleName"].as_str().map(|name|format!("iam/security-credentials/{name}"));
        let issuing=credential_path.as_deref()==Some(requested);
        let mut request=Value::Null;
        {
            let mut db=app.store.lock()?;
            let tx=db.transaction()?;
            let current=load(&tx,&ctx,"instance",parts[0])?;
            let attrs=aws_mock::ec2_catalog::instance_attributes(&tx,&ctx,parts[0])?;
            super::authorize(&current,&attrs,parts[1],method,headers,path)?;
            let (fresh,mut binding)=binding(&tx,&ctx,parts[0])?.ok_or_else(missing)?;
            if fresh!=association || binding["iamSource"]!=private["iamSource"] || binding["stsSource"]!=private["stsSource"] {return Err(invalid("Instance profile changed during lookup"));}
            if private["iamSource"]!="iam" && local_profile(&tx,&ctx,None,Some(arn))?!=profile {return Err(invalid("Instance profile changed during lookup"));}
            if binding["credential"]["roleId"]!=role["RoleId"] || binding["credential"]["roleArn"]!=role["Arn"] {
                binding.as_object_mut().expect("binding").remove("credential");
            }
            if issuing {
                let token=binding["credential"]["token"].as_str().map(str::to_owned).unwrap_or_else(||uuid::Uuid::new_v4().simple().to_string());
                request=json!({"InstanceArn":format!("arn:{}:ec2:{}:{}:instance/{}",ctx.partition(),ctx.region,ctx.account,parts[0]),"Token":token,"RoleArn":role["Arn"],"RoleId":role["RoleId"],"RemoteRole":private["iamSource"]=="iam"});
                tx.execute("INSERT OR IGNORE INTO ec2_profile_credentials(token,account,region,instance,source,request) VALUES(?1,?2,?3,?4,?5,?6)",params![token,ctx.account,ctx.region,parts[0],private["stsSource"].as_str().unwrap_or("local"),request.to_string()])?;
                binding["credential"]=json!({"token":token,"roleArn":role["Arn"],"roleId":role["RoleId"]});
            }
            tx.execute("UPDATE ec2_resources SET attributes=?4 WHERE account=?1 AND region=?2 AND kind='iam-instance-profile-association' AND id=?3",params![ctx.account,ctx.region,required(&association,"associationId")?,binding.to_string()])?;
            tx.commit()?;
        }
        if issuing {
            let output=issuer(app,&ctx,private["stsSource"].as_str().unwrap_or("local"),"GetEc2InstanceCredentials",&request).await;
            let (_,_,fresh,binding)=snapshot(app,parts[0],parts[1],method,headers,path)?;
            if fresh!=association || binding["credential"]["token"]!=request["Token"] {return Err(missing());}
            if private["iamSource"]!="iam" && local_profile(&*app.store.lock()?,&ctx,None,Some(arn))?!=profile {return Err(missing());}
            let output=match output {
                Ok(value)=>value,
                Err(error)=>return Ok(axum::Json(json!({"Code":"AssumeRoleUnauthorizedAccess","Message":error.message,"LastUpdated":chrono::Utc::now().to_rfc3339()})).into_response()),
            };
            for field in ["InstanceArn","Token","RoleArn","RoleId"] {if output[field]!=request[field]{return Err(Error::internal("Invalid STS credential ownership"));}}
            let credentials=&output["Credentials"];
            for key in ["AccessKeyId","SecretAccessKey","SessionToken","Expiration"] {required(credentials,key)?;}
            return Ok(axum::Json(json!({"Code":"Success","LastUpdated":output["LastUpdated"],"Type":"AWS-HMAC","AccessKeyId":credentials["AccessKeyId"],"SecretAccessKey":credentials["SecretAccessKey"],"Token":credentials["SessionToken"],"Expiration":credentials["Expiration"]})).into_response());
        }
        match requested {
            "iam/info"=>Ok(axum::Json(json!({"Code":"Success","LastUpdated":instance["launchTime"],"InstanceProfileArn":profile["Arn"],"InstanceProfileId":profile["InstanceProfileId"]})).into_response()),
            "iam"=>Ok(plain(if role.is_object(){"info\nsecurity-credentials/"}else{"info"})),
            "iam/security-credentials" if role.is_object()=>Ok(plain(required(role,"RoleName")?)),
            _=>Err(missing()),
        }
    }.await;
    Some(super::response(result, method))
}

pub(in crate::ec2) async fn cleanup(app: &App) -> Result<(), Error> {
    let jobs = {
        let db = app.store.lock()?;
        let mut q=db.prepare("SELECT token,account,region,source,request FROM ec2_profile_credentials c WHERE NOT EXISTS(SELECT 1 FROM ec2_resources r WHERE r.account=c.account AND r.region=c.region AND r.kind='iam-instance-profile-association' AND json_extract(r.attributes,'$.credential.token')=c.token)")?;
        q.query_map([], |r| {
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
    for (token, account, region, source, request) in jobs {
        let ctx = Context {
            account,
            region,
            endpoint: app.endpoint.clone(),
            identity: None,
            access_key: String::new(),
        };
        let request: Value = serde_json::from_str(&request)?;
        match issuer(
            app,
            &ctx,
            &source,
            "ReleaseEc2InstanceCredentials",
            &json!({"InstanceArn":request["InstanceArn"],"Token":token}),
        )
        .await
        {
            Ok(_) => {
                app.store.lock()?.execute(
                    "DELETE FROM ec2_profile_credentials WHERE token=?1",
                    [token],
                )?;
            }
            Err(error) => tracing::warn!(%error,"EC2 credential release will retry"),
        }
    }
    Ok(())
}

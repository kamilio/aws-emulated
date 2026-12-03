//! Lambda owns execution runtimes; STS owns their renewable session generations.
use super::*;
#[cfg(feature = "discovery")]
use crate::discovery::Discovery;

fn function<'a>(ctx: &Context, arn: &'a str) -> Result<&'a str, Error> {
    let prefix = format!(
        "arn:{}:lambda:{}:{}:function:",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    let resource = arn
        .strip_prefix(&prefix)
        .ok_or_else(|| invalid("Function must match caller account, region and partition"))?;
    let (name, version) = resource
        .split_once(':')
        .map_or((resource, None), |(name, version)| (name, Some(version)));
    if name.is_empty()
        || name.len() > 64
        || !name
            .bytes()
            .all(|v| v.is_ascii_alphanumeric() || b"_-".contains(&v))
        || version.is_some_and(|v| {
            v != "$LATEST"
                && (v.is_empty() || v.starts_with('0') || !v.bytes().all(|c| c.is_ascii_digit()))
        })
    {
        return Err(invalid("Invalid Lambda function ARN"));
    }
    Ok(name)
}

fn receipt(
    db: &Connection,
    owner: &str,
    token: &str,
    request: Option<&Value>,
) -> Result<Option<String>, Error> {
    let row: Option<(String, Option<String>, Option<String>, bool)> = db
        .query_row(
            "SELECT function,request,key,released FROM sts_lambda_credentials WHERE token=?1",
            [token],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .optional()?;
    let Some((saved, input, key, released)) = row else {
        return Ok(None);
    };
    if saved != owner {
        return Err(invalid(
            "Credential token belongs to another Lambda runtime",
        ));
    }
    if let Some(request) = request {
        if released {
            return Err(denied("Lambda runtime credentials have been released"));
        }
        if input
            .map(|v| serde_json::from_str::<Value>(&v))
            .transpose()?
            .as_ref()
            != Some(request)
        {
            return Err(invalid(
                "Credential token was requested with different parameters",
            ));
        }
    }
    Ok(key)
}

pub async fn handle(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
    #[cfg(feature = "discovery")] services: Option<&Discovery>,
) -> Result<Value, Error> {
    if !matches!(
        action,
        "GetLambdaRuntimeCredentials" | "ReleaseLambdaRuntimeCredentials"
    ) {
        return Err(Error::unsupported(action));
    }
    let owner = required(input, "FunctionArn")?;
    let name = function(ctx, owner)?;
    let token = required(input, "RuntimeId")?;
    if token.len() != 32 || !token.bytes().all(|v| v.is_ascii_hexdigit()) {
        return Err(invalid("Invalid credential token"));
    }
    if action == "ReleaseLambdaRuntimeCredentials" {
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        receipt(&tx, owner, token, None)?;
        tx.execute("INSERT INTO sts_lambda_credentials(token,function,released) VALUES(?1,?2,1) ON CONFLICT(token) DO UPDATE SET released=1", params![token,owner])?;
        tx.execute("UPDATE local_credentials SET document=json_set(document,'$.Status','Inactive') WHERE json_extract(document,'$.LambdaRuntimeId')=?1 AND json_extract(document,'$.SessionSourceArn')=?2", params![token,owner])?;
        tx.commit()?;
        return Ok(json!({}));
    }
    let arn = required(input, "RoleArn")?;
    let role_id = required(input, "RoleId")?;
    if role_name(ctx.partition(), arn)?.0 != ctx.account {
        return Err(denied("Execution role must belong to the function account"));
    }
    let force_remote = match input.get("RemoteRole") {
        None => false,
        Some(value) => value
            .as_bool()
            .ok_or_else(|| invalid("RemoteRole must be boolean"))?,
    };
    let remote = {
        let db = store.lock()?;
        receipt(&db, owner, token, Some(input))?;
        force_remote
            || remote_role(&db, arn)?
            || !db.query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='iam_resources')",
                [],
                |r| r.get::<_, bool>(0),
            )?
    };
    let snapshot: Option<Value> = if remote {
        #[cfg(not(feature = "discovery"))]
        return Err(Error::new(
            "ServiceDisabled",
            "Execution role requires IAM service discovery",
        ));
        #[cfg(feature = "discovery")]
        {
            Some(
                discovered::role(
                    services.ok_or_else(|| {
                        Error::new(
                            "ServiceDisabled",
                            "Execution role requires IAM service discovery",
                        )
                    })?,
                    ctx,
                    arn,
                )
                .await?,
            )
        }
    } else {
        None
    };
    // Release and issuance serialize in this final transaction, after remote I/O.
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let key = receipt(&tx, owner, token, Some(input))?;
    let role = match snapshot {
        Some(value) => value,
        None => super::role(&tx, ctx.partition(), arn)?,
    };
    if role["RoleId"] != role_id {
        return Err(denied("The execution role was replaced"));
    }
    let service = if ctx.partition() == "aws-cn" {
        "lambda.amazonaws.com.cn"
    } else {
        "lambda.amazonaws.com"
    };
    let mut session = service_session(ctx, &role, service, owner, name)?;
    let saved: Option<String> = tx
        .query_row(
            "SELECT document FROM local_credentials WHERE id=?1",
            [key],
            |r| r.get(0),
        )
        .optional()?;
    let saved: Option<Value> = saved.map(|v| serde_json::from_str(&v)).transpose()?;
    let credentials = if let Some(saved) = saved.filter(|v| {
        v["Status"] == "Active"
            && v["Expiration"]
                .as_i64()
                .is_some_and(|t| t > chrono::Utc::now().timestamp() + 300)
    }) {
        json!({"AccessKeyId":saved["AccessKeyId"],"SecretAccessKey":saved["SecretAccessKey"],"SessionToken":saved["SessionToken"],"Expiration":chrono::DateTime::from_timestamp(saved["Expiration"].as_i64().expect("expiration"),0).ok_or_else(||Error::internal("Invalid credential expiration"))?.to_rfc3339_opts(chrono::SecondsFormat::Secs,true)})
    } else {
        session["LambdaRuntimeId"] = json!(token);
        let value = issue(&tx, &mut session, 21600)?;
        tx.execute("INSERT INTO sts_lambda_credentials(token,function,request,key,released) VALUES(?1,?2,?3,?4,0) ON CONFLICT(token) DO UPDATE SET key=excluded.key", params![token,owner,input.to_string(),required(&value,"AccessKeyId")?])?;
        value
    };
    if remote {
        tx.execute(
            "INSERT OR IGNORE INTO sts_remote_roles(arn) VALUES(?1)",
            [arn],
        )?;
    }
    tx.commit()?;
    Ok(
        json!({"FunctionArn":owner,"RuntimeId":token,"RoleArn":arn,"RoleId":role_id,"Credentials":credentials}),
    )
}

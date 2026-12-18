use super::*;
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    match action {
        "CreateTrail" => create(db, ctx, input),
        "UpdateTrail" => {
            let (id, mut trail) = get(db, ctx, input["Name"].as_str().unwrap_or_default())?;
            settings(ctx, &mut trail, input)?;
            db.execute(
                "UPDATE cloudtrail_trails SET document=?2 WHERE id=?1",
                params![id, trail.to_string()],
            )?;
            logging::bind(db, &id, &trail)?;
            Ok(trail)
        }
        "GetTrail" => {
            Ok(json!({"Trail":get(db,ctx,input["Name"].as_str().unwrap_or_default())?.1}))
        }
        "DeleteTrail" => {
            let (id, _) = get(db, ctx, input["Name"].as_str().unwrap_or_default())?;
            db.execute("DELETE FROM cloudtrail_trails WHERE id=?1", [id])?;
            Ok(json!({}))
        }
        "ListTrails" => list(db, ctx, input),
        "DescribeTrails" => {
            let mut stmt =
                db.prepare("SELECT document FROM cloudtrail_trails WHERE account=?1 ORDER BY arn")?;
            let mut trails = Vec::new();
            let names = input
                .get("trailNameList")
                .map(|v| string_list(v, 100))
                .transpose()?;
            let shadows = boolean(input, "includeShadowTrails", true)?;
            for raw in stmt.query_map([&ctx.account], |r| r.get::<_, String>(0))? {
                let trail: Value = serde_json::from_str(&raw?)?;
                let home = trail["HomeRegion"].as_str().expect("home region");
                if context(&ctx.account, home).partition() != ctx.partition() {
                    continue;
                }
                let selected = names.as_ref().filter(|n| !n.is_empty()).map_or_else(
                    || home == ctx.region || (shadows && trail["IsMultiRegionTrail"] == true),
                    |n| {
                        n.iter().any(|name| {
                            trail["TrailARN"] == *name
                                || (home == ctx.region && trail["Name"] == *name)
                        })
                    },
                );
                if selected {
                    trails.push(trail);
                }
            }
            Ok(json!({"trailList":trails}))
        }
        "StartLogging" | "StopLogging" | "GetTrailStatus" => {
            let (id, _) = get(db, ctx, input["Name"].as_str().unwrap_or_default())?;
            let raw: String = db.query_row(
                "SELECT status FROM cloudtrail_trails WHERE id=?1",
                [&id],
                |r| r.get(0),
            )?;
            let mut status: Value = serde_json::from_str(&raw)?;
            if action == "GetTrailStatus" {
                return Ok(status);
            }
            let start = action == "StartLogging";
            status["IsLogging"] = json!(start);
            status[if start {
                "StartLoggingTime"
            } else {
                "StopLoggingTime"
            }] = json!(now());
            db.execute(
                "UPDATE cloudtrail_trails SET status=?2 WHERE id=?1",
                params![id, status.to_string()],
            )?;
            Ok(json!({}))
        }
        "GetEventSelectors" | "PutEventSelectors" => {
            let (id, mut trail) = get(db, ctx, input["TrailName"].as_str().unwrap_or_default())?;
            let mut selected: Value = if action == "PutEventSelectors" {
                let selected = selectors::parse(input)?;
                trail["HasCustomEventSelectors"] = json!(true);
                db.execute(
                    "UPDATE cloudtrail_trails SET document=?2,selectors=?3 WHERE id=?1",
                    params![id, trail.to_string(), selected.to_string()],
                )?;
                selected
            } else {
                let raw: String = db.query_row(
                    "SELECT selectors FROM cloudtrail_trails WHERE id=?1",
                    [id],
                    |r| r.get(0),
                )?;
                serde_json::from_str(&raw)?
            };
            selected["TrailARN"] = trail["TrailARN"].clone();
            Ok(selected)
        }
        "AddTags" | "RemoveTags" => {
            let arn = input["ResourceId"].as_str().unwrap_or_default();
            let (id,raw) = tag_resource(db, ctx, arn)?;
            let mut tags: BTreeMap<String, Option<String>> = serde_json::from_str(&raw)?;
            let changes = parse_tags(
                input.get("TagsList").unwrap_or(&json!([])),
                action == "RemoveTags",
            )?;
            for (key, value) in changes {
                if action == "RemoveTags" {
                    tags.remove(&key);
                } else {
                    tags.insert(key, value);
                }
            }
            if tags.len() > 50 {
                return Err(Error::new(
                    "TagsLimitExceededException",
                    "At most 50 tags are allowed",
                ));
            }
            db.execute(
                if arn.contains(":eventdatastore/") {
                    "UPDATE cloudtrail_stores SET tags=?2 WHERE arn=?1"
                } else {
                    "UPDATE cloudtrail_trails SET tags=?2 WHERE id=?1"
                },
                params![id, serde_json::to_string(&tags)?],
            )?;
            Ok(json!({}))
        }
        "ListTags" => {
            let mut result = Vec::new();
            for arn in string_list(&input["ResourceIdList"], 20)? {
                let (_,raw) = tag_resource(db, ctx, &arn)?;
                let tags: BTreeMap<String, Option<String>> = serde_json::from_str(&raw)?;
                result.push(json!({"ResourceId":arn,"TagsList":tags.into_iter().map(|(k,v)|{ let mut tag=json!({"Key":k}); if let Some(v)=v {tag["Value"]=json!(v);} tag }).collect::<Vec<_>>()}));
            }
            Ok(json!({"ResourceTagList":result}))
        }
        _ => Err(Error::unsupported(&format!("CloudTrail {action}"))),
    }
}
fn create(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let name = input["Name"].as_str().unwrap_or_default();
    if !(3..=128).contains(&name.len())
        || !name.as_bytes()[0].is_ascii_alphanumeric()
        || !name.as_bytes()[name.len() - 1].is_ascii_alphanumeric()
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
    {
        return Err(Error::new(
            "InvalidTrailNameException",
            "Invalid trail name",
        ));
    }
    if get(db, ctx, name).is_ok() {
        return Err(Error::new(
            "TrailAlreadyExistsException",
            "The trail already exists",
        ));
    }
    if input["S3BucketName"].as_str().is_none_or(str::is_empty) {
        return Err(Error::new(
            "S3BucketDoesNotExistException",
            "S3BucketName is required",
        ));
    }
    let mut trail = json!({"Name":name,"TrailARN":format!("arn:{}:cloudtrail:{}:{}:trail/{name}",ctx.partition(),ctx.region,ctx.account),"HomeRegion":ctx.region,"IncludeGlobalServiceEvents":true,"IsMultiRegionTrail":false,"LogFileValidationEnabled":false,"IsOrganizationTrail":false,"HasCustomEventSelectors":false,"HasInsightSelectors":false});
    settings(ctx, &mut trail, input)?;
    let tags = parse_tags(input.get("TagsList").unwrap_or(&json!([])), false)?;
    let local = cfg!(feature = "s3")
        && db.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='s3_buckets')",
            [],
            |r| r.get::<_, bool>(0),
        )?;
    let id = uuid::Uuid::new_v4().to_string();
    db.execute("INSERT INTO cloudtrail_trails(id,account,region,name,arn,document,tags,selectors,status,s3_owner) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)",params![id,ctx.account,ctx.region,name,trail["TrailARN"].as_str(),trail.to_string(),serde_json::to_string(&tags)?,r#"{"EventSelectors":[]}"#,r#"{"IsLogging":false}"#,if local {"local"}else{"remote"}])?;
    logging::bind(db, &id, &trail)?;
    Ok(trail)
}
fn settings(ctx: &Context, trail: &mut Value, input: &Value) -> Result<(), Error> {
    if input.get("RecursiveLogging").is_some() {
        return Err(Error::unsupported("CloudTrail recursive logging control"));
    }
    for key in [
        "S3BucketName",
        "S3KeyPrefix",
        "KmsKeyId",
        "CloudWatchLogsLogGroupArn",
        "CloudWatchLogsRoleArn",
        "SnsTopicName",
    ] {
        if let Some(value) = input.get(key) {
            let text = value
                .as_str()
                .ok_or_else(|| invalid(format!("{key} must be a string")))?;
            if text.len() > 2048 {
                return Err(invalid(format!("{key} is too long")));
            }
            if key == "S3BucketName" && text.is_empty() {
                return Err(Error::new(
                    "S3BucketDoesNotExistException",
                    "Bucket name cannot be empty",
                ));
            }
            let field = if key == "SnsTopicName" {
                "SnsTopicARN"
            } else {
                key
            };
            if text.is_empty() {
                trail.as_object_mut().expect("trail").remove(field);
            } else {
                trail[field] = json!(if key == "SnsTopicName" && !text.starts_with("arn:") {
                    format!(
                        "arn:{}:sns:{}:{}:{text}",
                        ctx.partition(),
                        trail["HomeRegion"].as_str().expect("home"),
                        ctx.account
                    )
                } else {
                    text.to_owned()
                });
            }
        }
    }
    for (input_key, key) in [
        ("IncludeGlobalServiceEvents", "IncludeGlobalServiceEvents"),
        ("IsMultiRegionTrail", "IsMultiRegionTrail"),
        ("EnableLogFileValidation", "LogFileValidationEnabled"),
        ("IsOrganizationTrail", "IsOrganizationTrail"),
    ] {
        if input.get(input_key).is_some() {
            trail[key] = json!(boolean(input, input_key, false)?);
        }
    }
    let group = trail.get("CloudWatchLogsLogGroupArn").is_some();
    let role = trail.get("CloudWatchLogsRoleArn").is_some();
    if group != role {
        return Err(Error::new(
            if group {
                "InvalidCloudWatchLogsRoleArnException"
            } else {
                "InvalidCloudWatchLogsLogGroupArnException"
            },
            "CloudWatch Logs group and role must be configured together",
        ));
    }
    if group {
        let home = context(&ctx.account, trail["HomeRegion"].as_str().expect("home"));
        logging::group(
            &home,
            trail["CloudWatchLogsLogGroupArn"].as_str().expect("group"),
        )?;
        logging::role(
            &home,
            trail["CloudWatchLogsRoleArn"].as_str().expect("role"),
        )?;
    }
    Ok(())
}
fn boolean(input: &Value, key: &str, default: bool) -> Result<bool, Error> {
    input.get(key).map_or(Ok(default), |v| {
        v.as_bool()
            .ok_or_else(|| invalid(format!("{key} must be a boolean")))
    })
}
pub(super) fn string_list(value: &Value, max: usize) -> Result<Vec<String>, Error> {
    value
        .as_array()
        .filter(|v| v.len() <= max)
        .ok_or_else(|| invalid("Invalid string list"))?
        .iter()
        .map(|v| {
            v.as_str()
                .map(str::to_owned)
                .ok_or_else(|| invalid("Expected a string"))
        })
        .collect()
}
pub(super) fn parse_tags(value: &Value, remove: bool) -> Result<BTreeMap<String, Option<String>>, Error> {
    let invalid_tag = || Error::new("InvalidTagParameterException", "Invalid or duplicate tag");
    let values = value.as_array().ok_or_else(invalid_tag)?;
    if values.len() > 50 {
        return Err(Error::new(
            "TagsLimitExceededException",
            "At most 50 tags are allowed",
        ));
    }
    let mut tags = BTreeMap::new();
    for tag in values {
        let key = tag["Key"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(invalid_tag)?;
        let value = if remove {
            None
        } else {
            tag.get("Value")
                .filter(|v| !v.is_null())
                .map(|v| v.as_str().ok_or_else(invalid_tag))
                .transpose()?
        };
        if key.chars().count() > 128
            || value.is_some_and(|s| s.chars().count() > 256)
            || key.starts_with("aws:")
            || tags
                .insert(key.to_owned(), value.map(str::to_owned))
                .is_some()
        {
            return Err(invalid_tag());
        }
    }
    Ok(tags)
}

fn tag_resource(db: &Connection, ctx: &Context, arn: &str) -> Result<(String, String), Error> {
    if arn.contains(":eventdatastore/") {
        return db.query_row(
            "SELECT arn,tags FROM cloudtrail_stores WHERE arn=?1 AND account=?2 AND region=?3 AND deleted IS NULL",
            params![arn,ctx.account,ctx.region],|r|Ok((r.get(0)?,r.get(1)?))
        ).optional()?.ok_or_else(|| Error::new("ResourceNotFoundException", "Event data store not found"));
    }
    let parts: Vec<_> = arn.splitn(6, ':').collect();
    if parts.len() != 6
        || parts[0] != "arn"
        || parts[1].is_empty()
        || parts[2] != "cloudtrail"
        || parts[3].is_empty()
        || parts[4].len() != 12
        || !parts[4].bytes().all(|b| b.is_ascii_digit())
        || !parts[5]
            .strip_prefix("trail/")
            .is_some_and(|name| !name.is_empty() && !name.contains('/'))
    {
        return Err(Error::new(
            "CloudTrailARNInvalidException",
            "ResourceId must be a valid trail ARN",
        ));
    }
    let (id,_) = get(db, ctx, arn).map_err(|error| {
        if error.code == "TrailNotFoundException" {
            Error::new(
                "ResourceNotFoundException",
                "The trail resource does not exist",
            )
        } else {
            error
        }
    })?;
    let tags = db.query_row("SELECT tags FROM cloudtrail_trails WHERE id=?1", [&id], |r| r.get(0))?;
    Ok((id,tags))
}

fn list(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let scope = json!(["ListTrails", ctx.account, ctx.region, ctx.partition()]);
    let invalid_token = || {
        Error::new(
            "InvalidNextTokenException",
            "Token does not match this trail listing",
        )
    };
    let mut after = String::new();
    if let Some(token) = input.get("NextToken").filter(|v| !v.is_null()) {
        let bytes = URL_SAFE_NO_PAD
            .decode(token.as_str().ok_or_else(invalid_token)?)
            .map_err(|_| invalid_token())?;
        let value: Value = serde_json::from_slice(&bytes).map_err(|_| invalid_token())?;
        if value["scope"] != scope {
            return Err(invalid_token());
        }
        after = value["after"]
            .as_str()
            .filter(|v| !v.is_empty())
            .ok_or_else(invalid_token)?
            .to_owned();
    }
    let mut statement = db.prepare(
        "SELECT document FROM cloudtrail_trails WHERE account=?1 AND arn>?2 ORDER BY arn",
    )?;
    let mut trails = Vec::new();
    let mut more = false;
    for raw in statement.query_map(params![ctx.account, after], |r| r.get::<_, String>(0))? {
        let trail: Value = serde_json::from_str(&raw?)?;
        if context(&ctx.account, trail["HomeRegion"].as_str().expect("home")).partition()
            != ctx.partition()
        {
            continue;
        }
        if trails.len() == 100 {
            more = true;
            break;
        }
        trails.push(json!({"Name":trail["Name"],"TrailARN":trail["TrailARN"],"HomeRegion":trail["HomeRegion"]}));
    }
    let token = if more {
        Some(URL_SAFE_NO_PAD.encode(
            json!({"scope":scope,"after":trails.last().expect("page")["TrailARN"]}).to_string(),
        ))
    } else {
        None
    };
    let mut result = json!({"Trails":trails});
    if let Some(token) = token {
        result["NextToken"] = json!(token);
    }
    Ok(result)
}

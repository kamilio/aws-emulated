use super::*;

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    match action {
        "CreateTrail" => create(db, ctx, input),
        "UpdateTrail" => {
            let (id, mut trail) = get(db, ctx, required(input, "Name")?)?;
            settings(ctx, &mut trail, input)?;
            db.execute(
                "UPDATE cloudtrail_trails SET document=?2 WHERE id=?1",
                params![id, trail.to_string()],
            )?;
            Ok(trail)
        }
        "GetTrail" => Ok(json!({"Trail":get(db,ctx,required(input,"Name")?)?.1})),
        "DeleteTrail" => {
            let (id, _) = get(db, ctx, required(input, "Name")?)?;
            db.execute("DELETE FROM cloudtrail_trails WHERE id=?1", [id])?;
            Ok(json!({}))
        }
        "DescribeTrails" | "ListTrails" => {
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
                    trails.push(if action=="ListTrails" {json!({"Name":trail["Name"],"TrailARN":trail["TrailARN"],"HomeRegion":trail["HomeRegion"]})} else {trail});
                }
            }
            Ok(if action == "DescribeTrails" {
                json!({"trailList":trails})
            } else {
                json!({"Trails":trails})
            })
        }
        "StartLogging" | "StopLogging" | "GetTrailStatus" => {
            let (id, _) = get(db, ctx, required(input, "Name")?)?;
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
            let (id, mut trail) = get(db, ctx, required(input, "TrailName")?)?;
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
            let arn = required(input, "ResourceId")?;
            if !arn.starts_with("arn:") {
                return Err(invalid("ResourceId must be a trail ARN"));
            }
            let (id, _) = get(db, ctx, arn)?;
            let raw: String = db.query_row(
                "SELECT tags FROM cloudtrail_trails WHERE id=?1",
                [&id],
                |r| r.get(0),
            )?;
            let mut tags: BTreeMap<String, String> = serde_json::from_str(&raw)?;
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
                "UPDATE cloudtrail_trails SET tags=?2 WHERE id=?1",
                params![id, serde_json::to_string(&tags)?],
            )?;
            Ok(json!({}))
        }
        "ListTags" => {
            let mut result = Vec::new();
            for arn in string_list(&input["ResourceIdList"], 20)? {
                if !arn.starts_with("arn:") {
                    return Err(invalid("ResourceIdList requires trail ARNs"));
                }
                let (id, _) = get(db, ctx, &arn)?;
                let raw: String = db.query_row(
                    "SELECT tags FROM cloudtrail_trails WHERE id=?1",
                    [id],
                    |r| r.get(0),
                )?;
                let tags: BTreeMap<String, String> = serde_json::from_str(&raw)?;
                result.push(json!({"ResourceId":arn,"TagsList":tags.into_iter().map(|(k,v)|json!({"Key":k,"Value":v})).collect::<Vec<_>>()}));
            }
            Ok(json!({"ResourceTagList":result}))
        }
        _ => Err(Error::unsupported(&format!("CloudTrail {action}"))),
    }
}
fn create(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let name = required(input, "Name")?;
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
fn parse_tags(value: &Value, remove: bool) -> Result<BTreeMap<String, String>, Error> {
    let values = value
        .as_array()
        .filter(|v| v.len() <= 50)
        .ok_or_else(|| invalid("TagsList must contain at most 50 tags"))?;
    let mut tags = BTreeMap::new();
    for tag in values {
        let key = required(tag, "Key")?;
        let value = if remove {
            ""
        } else {
            tag["Value"]
                .as_str()
                .ok_or_else(|| invalid("Tag Value is required"))?
        };
        if key.chars().count() > 128
            || value.chars().count() > 256
            || key.starts_with("aws:")
            || tags.insert(key.into(), value.into()).is_some()
        {
            return Err(invalid("Invalid or duplicate tag"));
        }
    }
    Ok(tags)
}
